//! Validate all query operands before reading a snapshot.
use super::{
    Collected, Cursor, Diagnostic, Guard, Order, Partition, Query, Record, Row, ScanHint, Usage,
    data,
};
use crate::{
    Error, Key, Result,
    engine::{
        Cell,
        delta::{self, Mark},
        expression::{KeyDecoder, Predicate, decode_key},
        ordered::compare_keys,
    },
    mutation::Version,
};
use std::{
    borrow::Cow,
    cmp::Ordering,
    collections::{BinaryHeap, HashMap, HashSet},
};

fn compare(row: &[Cell], identity: &[usize], bound: &[Cell]) -> Ordering {
    identity
        .iter()
        .zip(bound)
        .map(|(&i, b)| data::compare(&row[i], b))
        .find(|c| !c.is_eq())
        .unwrap_or(Ordering::Equal)
}

#[derive(Default)]
struct Winners {
    points: HashMap<Key, (Version, Option<usize>)>,
    ranges: Vec<(Row, Row, Version)>,
}

impl Winners {
    fn record(
        &mut self,
        codec: &KeyDecoder,
        key: Row,
        version: Version,
        position: usize,
        mark: Option<Mark>,
    ) -> Result<()> {
        let position = match mark {
            Some(Mark::Range(end)) => {
                match compare_keys(&key, &end) {
                    Ordering::Greater => return Err(Error::Corrupt),
                    Ordering::Less => self.ranges.push((key, end, version)),
                    Ordering::Equal => (),
                }
                return Ok(());
            }
            Some(Mark::Delete) => None,
            _ => Some(position),
        };
        let candidate = (version, position);
        let best = self.points.entry(codec.encode(&key)?).or_insert(candidate);
        if version > best.0 {
            *best = candidate;
        }
        Ok(())
    }

    fn retain(mut self, rows: &mut Vec<Row>, identity: &[usize]) {
        let mut visible = vec![false; rows.len()];
        let winners = self
            .points
            .into_values()
            .filter_map(|(v, pos)| pos.map(|pos| (v, pos)));
        if self.ranges.is_empty() {
            for (_, pos) in winners {
                visible[pos] = true;
            }
        } else {
            // Sweep only actual candidate keys. Expired lower-priority ranges
            // can stay in the heap until they reach its head.
            let mut candidates: Vec<_> = winners.collect();
            candidates.sort_unstable_by(|&(_, a), &(_, b)| {
                identity
                    .iter()
                    .map(|&i| data::compare(&rows[a][i], &rows[b][i]))
                    .find(|c| !c.is_eq())
                    .unwrap_or(Ordering::Equal)
            });
            self.ranges
                .sort_unstable_by(|a, b| compare_keys(&a.0, &b.0));
            let mut active = BinaryHeap::new();
            let mut ranges = self.ranges.iter().enumerate().peekable();
            for (version, pos) in candidates {
                let at = |bound: &[Cell]| compare(&rows[pos], identity, bound);
                while let Some((i, (_, _, v))) = ranges.next_if(|(_, range)| !at(&range.0).is_lt())
                {
                    active.push((*v, i));
                }
                while active
                    .peek()
                    .is_some_and(|&(_, i)| !at(&self.ranges[i].1).is_lt())
                {
                    active.pop();
                }
                visible[pos] = active.peek().is_none_or(|&(barrier, _)| version > barrier);
            }
        }
        let mut mask = visible.into_iter();
        rows.retain(|_| mask.next() == Some(true));
    }
}

struct Plan {
    bounds: Option<(Row, Row)>,
    predicate: Option<Predicate>,
    fields: Vec<usize>,
    reverse: bool,
    limit: usize,
}

pub(super) struct Selection {
    pub(super) rows: Vec<Row>,
    mask: Option<Vec<bool>>,
    report: String,
    fields: Vec<usize>,
}

impl Plan {
    fn bind(schema: &Record, query: &Query) -> Result<Self> {
        if matches!(query.order, Order::By(_)) {
            return Err(Error::Unsupported);
        }
        let map = data::field_indices(schema);
        let mut seen = HashSet::new();
        if query.projection.is_empty() || query.projection.iter().any(|id| !seen.insert(id)) {
            return Err(Error::ContractMismatch);
        }
        let fields = query
            .projection
            .iter()
            .map(|id| map.get(id).copied().ok_or(Error::ContractMismatch))
            .collect::<Result<_>>()?;
        let bounds = if let Some(range) = &query.range {
            let start = decode_key(schema, &range.start)?;
            let end = decode_key(schema, &range.end)?;
            if compare_keys(&start, &end).is_gt() {
                return Err(Error::ContractMismatch);
            }
            Some((start, end))
        } else {
            None
        };
        let predicate = query
            .filter
            .as_ref()
            .map(|expr| Predicate::bind(schema, expr))
            .transpose()?;
        Ok(Self {
            bounds,
            predicate,
            fields,
            reverse: matches!(query.order, Order::Descending),
            limit: query.limit.unwrap_or(usize::MAX),
        })
    }

    fn indexed(self, file: &Partition, guard: &Guard<'_>, selection: bool) -> Result<Selection> {
        let cold = guard.cache.index.get().is_none();
        let catalog = file.catalog(guard)?;
        let mut positions = match &self.bounds {
            Some((a, b)) => catalog.interval(a, b),
            None => catalog.by_sort.clone(),
        };
        if self.reverse {
            positions.reverse();
        }
        let mut reader = catalog.reader(file.schema(), file.frames(guard)?);
        if self.predicate.is_none() || self.limit == 0 {
            positions.truncate(self.limit);
        }
        let mut mask = None;
        if let Some(predicate) = &self.predicate {
            let inputs = reader.project(&positions, predicate.fields())?;
            let mut remaining = self.limit;
            let mut keep = Vec::with_capacity(inputs.len());
            for input in inputs {
                if remaining == 0 {
                    break;
                }
                let matched = predicate.matches(&input);
                remaining -= usize::from(matched);
                keep.push(matched);
            }
            positions.truncate(keep.len());
            if selection {
                mask = Some(keep);
            } else {
                let mut iter = keep.into_iter();
                positions.retain(|_| iter.next() == Some(true));
            }
        }
        let rows = reader.project(&positions, &self.fields)?;
        Ok(Selection {
            rows,
            mask,
            report: reader.report(cold),
            fields: self.fields,
        })
    }

    // Deliberately independent of the catalog, including row order and filtering.
    fn full(self, file: &Partition, guard: &Guard<'_>) -> Result<Selection> {
        let schema = file.schema();
        let map = data::field_indices(schema);
        let identity: Vec<_> = schema.key_fields.iter().map(|id| map[id]).collect();
        let revision = if let Some(id) = schema.revision_field {
            Some((map[&id], KeyDecoder::new(schema)?))
        } else {
            None
        };
        let mut frames = file.frames(guard)?;
        let mut usage = Usage::default();
        let mut rows = Vec::new();
        let mut winners = Winners::default();
        let mut operations = Vec::new();
        let mut commit = 0_u64;
        while frames.advance()? {
            commit += 1;
            operations.clear();
            let (pages, marks) = if file.header.mutations() {
                delta::decode(schema, frames.payload())?
            } else {
                let pages = crate::engine::journal::indexed_pages(
                    &file.header,
                    frames.payload(),
                    revision.as_ref().map(|_| &mut operations),
                )?;
                (pages, Vec::new())
            };
            let flat = crate::engine::grouped::flat(schema, pages)?;
            let group = data::decode(schema, &flat)?;
            usage = usage
                .extend(schema.fields.len(), group.len(), frames.payload().len())
                .map_err(|_| Error::Corrupt)?;
            if let Some((field, codec)) = &revision {
                let mut marks = marks.into_iter();
                for (offset, row) in group.iter().enumerate() {
                    let Cell::U64(value) = row[*field] else {
                        return Err(Error::Corrupt);
                    };
                    let key: Row = identity.iter().map(|&i| row[i].clone()).collect();
                    let version = Version {
                        revision: value,
                        commit_seq: commit,
                        op_index: operations
                            .get(offset)
                            .copied()
                            .unwrap_or(u32::try_from(offset).map_err(|_| Error::Corrupt)?),
                    };
                    winners.record(codec, key, version, rows.len() + offset, marks.next())?;
                }
            }
            rows.extend(group);
        }
        if usage != guard.usage {
            return Err(Error::Corrupt);
        }
        if revision.is_some() {
            winners.retain(&mut rows, &identity);
        }
        data::sort(schema, &mut rows);
        if self.reverse {
            rows.reverse();
        }
        let rows = rows
            .into_iter()
            .filter(|row| {
                let compare = |bound: &[Cell]| compare(row, &identity, bound);
                self.bounds
                    .as_ref()
                    .is_none_or(|(a, b)| !compare(a).is_lt() && compare(b).is_lt())
                    && self.predicate.as_ref().is_none_or(|p| {
                        let inputs: Row = p.fields().iter().map(|&i| row[i].clone()).collect();
                        p.matches(&inputs)
                    })
            })
            .take(self.limit)
            .map(|row| self.fields.iter().map(|&i| row[i].clone()).collect())
            .collect();
        Ok(Selection {
            rows,
            mask: None,
            report: format!(
                "full scan groups={} columns_decoded={}",
                guard.prefix.generation,
                schema.fields.len()
            ),
            fields: self.fields,
        })
    }
}

impl Partition {
    pub(in crate::engine) fn validate_query(&self, guard: &Guard<'_>, query: &Query) -> Result<()> {
        self.check_guard(guard)?;
        Plan::bind(self.schema(), query).map(drop)
    }

    pub(super) fn select(
        &self,
        guard: &Guard<'_>,
        query: &Query,
        selection: bool,
    ) -> Result<Selection> {
        let plan = Plan::bind(self.schema(), query)?;
        if query.index.as_deref() == Some("full") {
            plan.full(self, guard)
        } else {
            plan.indexed(self, guard, selection)
        }
    }

    pub(super) fn select_cursor<'a>(
        &'a self,
        guard: &Guard<'_>,
        query: &Query,
        hints: &[ScanHint],
    ) -> Result<Cursor<'a>> {
        let selection = hints.iter().any(|h| matches!(h, ScanHint::SelectionVector));
        let result = self.select(guard, query, selection)?;
        let mut projected = self.schema().clone();
        projected.fields = result
            .fields
            .iter()
            .map(|&i| self.schema().fields[i].clone())
            .collect();
        let mut diagnostics = vec![Diagnostic {
            component: "scan".into(),
            message: result.report,
        }];
        for hint in hints {
            if matches!(hint, ScanHint::SelectionVector) && result.mask.is_some()
                || matches!(hint, ScanHint::PageOffsetIndex)
                    && query.index.as_deref() != Some("full")
            {
                continue;
            }
            diagnostics.push(Diagnostic {
                component: "scan".into(),
                message: format!("ignored {hint:?}"),
            });
        }
        if let Some(name) = &query.index
            && !matches!(name.as_str(), "full" | "pages")
        {
            diagnostics.push(Diagnostic {
                component: "scan".into(),
                message: format!("ignored index {name:?}"),
            });
        }
        Ok(Cursor {
            schema: Cow::Owned(projected),
            data: Collected::General(result.rows.into_iter()),
            buffer: None,
            diagnostics,
            selection: result.mask.map(Vec::into_iter),
            selected: Vec::new(),
        })
    }
}
