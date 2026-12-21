//! Independent reference scan. Resolve visibility using decoded rows and tokens.
use super::{Guard, Partition, Plan, Row, Selection, Used};
use crate::{
    Error, Key, Result,
    engine::{
        Cell, Usage, checkpoint, data, delta::Mark, expression::KeyDecoder, ordered::compare_keys,
    },
    mutation::Version,
};
use std::{
    cmp::Ordering,
    collections::{BinaryHeap, HashMap},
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

    fn retain(mut self, rows: &mut Vec<Row>, identity: &[usize], origins: &mut Vec<(u64, u32)>) {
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
        let mut keep = visible.iter();
        origins.retain(|_| keep.next() == Some(&true));
        let mut mask = visible.into_iter();
        rows.retain(|_| mask.next() == Some(true));
    }
}

impl Plan {
    fn matches(&self, row: &Row, identity: &[usize]) -> bool {
        let cmp = |bound: &[Cell]| compare(row, identity, bound);
        self.bounds
            .as_ref()
            .is_none_or(|(a, b)| !cmp(a).is_lt() && cmp(b).is_lt())
            && self.predicate.as_ref().is_none_or(|p| {
                let inputs: Row = p.fields().iter().map(|&i| row[i].clone()).collect();
                p.matches(&inputs)
            })
    }

    // Deliberately independent of the catalog, including row order and filtering.
    pub(super) fn full(self, file: &Partition, guard: &Guard<'_>) -> Result<Selection> {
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
        let mut tokens = Vec::new();
        let mut stream = checkpoint::Stream::new(&frames);
        while frames.advance()? {
            operations.clear();
            let (pages, marks, origins) = stream.next(
                &file.header,
                frames.payload(),
                (revision.is_some() || self.order.is_some()).then_some(&mut operations),
            )?;
            if pages.is_empty() {
                usage.bytes = usage
                    .bytes
                    .checked_add(frames.payload().len())
                    .ok_or(Error::Corrupt)?;
                continue;
            }
            let flat = crate::engine::grouped::flat(schema, pages)?;
            let group = data::decode(schema, &flat)?;
            usage = usage
                .extend(schema.fields.len(), group.len(), frames.payload().len())
                .map_err(|_| Error::Corrupt)?;
            let origin = |offset: usize| -> Result<_> {
                Ok(origins.get(offset).copied().unwrap_or((
                    stream.commit,
                    operations
                        .get(offset)
                        .copied()
                        .unwrap_or(u32::try_from(offset).map_err(|_| Error::Corrupt)?),
                )))
            };
            if self.order.is_some() {
                for offset in 0..group.len() {
                    tokens.push(origin(offset)?);
                }
            }
            if let Some((field, codec)) = &revision {
                let mut marks = marks.into_iter();
                for (offset, row) in group.iter().enumerate() {
                    let Cell::U64(value) = row[*field] else {
                        return Err(Error::Corrupt);
                    };
                    let key: Row = identity.iter().map(|&i| row[i].clone()).collect();
                    let (commit_seq, op_index) = origin(offset)?;
                    let version = Version {
                        revision: value,
                        commit_seq,
                        op_index,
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
            winners.retain(&mut rows, &identity, &mut tokens);
        }
        if let Some(order) = &self.order {
            let mut ranked: Vec<_> = rows.into_iter().zip(tokens).collect();
            order.sort_rows(&mut ranked);
            rows = ranked.into_iter().map(|(row, _)| row).collect();
        } else {
            data::sort(schema, &mut rows);
            if self.reverse {
                rows.reverse();
            }
        }
        let rows = rows
            .into_iter()
            .filter(|row| self.matches(row, &identity))
            .take(self.limit)
            .map(|row| self.fields.iter().map(|&i| row[i].clone()).collect())
            .collect();
        Ok(Selection {
            rows,
            mask: None,
            used: Used::default(),
            report: format!(
                "full scan groups={} columns_decoded={}",
                stream.groups,
                schema.fields.len()
            ),
            fields: self.fields,
        })
    }
}
