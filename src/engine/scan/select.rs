//! Validate all query operands before reading a snapshot.
use super::{
    Collected, Cursor, Diagnostic, Guard, Order, Partition, Query, Record, Row, ScanHint, Usage,
    data,
};
use crate::{
    Error, Result,
    engine::{
        Cell,
        expression::{Predicate, decode_key},
    },
};
use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
};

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
            if start
                .iter()
                .zip(&end)
                .map(|(a, b)| data::compare(a, b))
                .find(|x| !x.is_eq())
                .is_some_and(std::cmp::Ordering::is_gt)
            {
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
        let revision = schema.revision_field.map(|id| map[&id]);
        let mut frames = file.frames(guard)?;
        let mut usage = Usage::default();
        let mut rows = Vec::new();
        let mut winners = HashMap::new();
        let mut operations = Vec::new();
        let mut commit = 0_u64;
        while frames.advance()? {
            commit += 1;
            operations.clear();
            let pages = crate::engine::journal::indexed_pages(
                &file.header,
                frames.payload(),
                revision.map(|_| &mut operations),
            )?;
            let flat = crate::engine::grouped::flat(schema, pages)?;
            let group = data::decode(schema, &flat)?;
            usage = usage
                .extend(schema.fields.len(), group.len(), frames.payload().len())
                .map_err(|_| Error::Corrupt)?;
            if let Some(field) = revision {
                for (offset, row) in group.iter().enumerate() {
                    let Cell::U64(value) = row[field] else {
                        return Err(Error::Corrupt);
                    };
                    let key: Row = identity.iter().map(|&i| row[i].clone()).collect();
                    let op = operations.get(offset).map_or(offset, |&i| i as usize);
                    let candidate = ((value, commit, op), rows.len() + offset);
                    let best = winners.entry(file.encode_key(&key)?).or_insert(candidate);
                    if candidate.0 > best.0 {
                        *best = candidate;
                    }
                }
            }
            rows.extend(group);
        }
        if usage != guard.usage {
            return Err(Error::Corrupt);
        }
        if revision.is_some() {
            let mut visible = vec![false; rows.len()];
            for (_, position) in winners.into_values() {
                visible[position] = true;
            }
            let mut mask = visible.into_iter();
            rows.retain(|_| mask.next() == Some(true));
        }
        data::sort(schema, &mut rows);
        if self.reverse {
            rows.reverse();
        }
        let rows = rows
            .into_iter()
            .filter(|row| {
                let compare = |bound: &Row| {
                    identity
                        .iter()
                        .zip(bound)
                        .map(|(&i, b)| data::compare(&row[i], b))
                        .find(|c| !c.is_eq())
                        .unwrap_or(std::cmp::Ordering::Equal)
                };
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
