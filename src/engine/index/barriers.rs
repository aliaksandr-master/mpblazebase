//! Deletion floors for both current and as-yet absent identity keys.
use super::{Catalog, Cell, Error, Ordering, Result, Row, Version};
use crate::engine::{delta::Mark, ordered::compare_keys};
use std::collections::BTreeSet;

pub(super) struct Deletion {
    row: usize,
    end: Option<Row>,
}

pub(super) fn collect(deletions: &mut Vec<Deletion>, base: usize, marks: Vec<Mark>) {
    for (offset, mark) in marks.into_iter().enumerate() {
        let end = match mark {
            Mark::Delete => None,
            Mark::Range(end) => Some(end),
            Mark::Put | Mark::Patch(_) => continue,
        };
        deletions.push(Deletion {
            row: base + offset,
            end,
        });
    }
}

pub(super) fn points(count: usize, deletions: &[Deletion]) -> Vec<usize> {
    if deletions.is_empty() {
        return (0..count).collect();
    }
    let mut result = Vec::with_capacity(count - deletions.len());
    let mut first = 0;
    for deletion in deletions {
        result.extend(first..deletion.row);
        first = deletion.row + 1;
    }
    result.extend(first..count);
    result
}

enum Event {
    Start(Version),
    End(Version),
    Point(Version),
}

// At an endpoint the floor also includes point deletes. Between endpoints
// only the strongest active range matters, even across a gap in the data.
pub(super) struct Boundary {
    key: Row,
    at: Option<Version>,
    after: Option<Version>,
}

impl Catalog {
    // Keep every physical deletion, including empty ranges and markers
    // superseded by later writes. Restore physical order for stable sort ties.
    pub(in crate::engine) fn rewrite_rows(&self) -> Vec<usize> {
        if self.revision.is_none() {
            return (0..self.by_key.len()).collect();
        }
        let mut rows: Vec<_> = self
            .by_key
            .iter()
            .chain(&self.tombstones)
            .copied()
            .collect();
        rows.sort_unstable();
        rows
    }

    pub(super) fn apply_deletions(&mut self, deletions: Vec<Deletion>) -> Result<()> {
        let mut events = Vec::new();
        for Deletion { row, end } in deletions {
            self.tombstones.push(row);
            let key: Row = self
                .identity
                .iter()
                .map(|&i| self.columns[i][row].clone())
                .collect();
            let version = self.version(row)?;
            if let Some(end) = end {
                match compare_keys(&key, &end) {
                    Ordering::Greater => return Err(Error::Corrupt),
                    Ordering::Equal => (),
                    Ordering::Less => {
                        events.push((key, Event::Start(version)));
                        events.push((end, Event::End(version)));
                    }
                }
            } else {
                events.push((key, Event::Point(version)));
            }
        }
        events.sort_unstable_by(|a, b| compare_keys(&a.0, &b.0));
        let mut active = BTreeSet::new();
        for group in events.chunk_by_mut(|a, b| a.0 == b.0) {
            let mut point = None;
            for (_, event) in group.iter() {
                match *event {
                    Event::Start(v) => {
                        active.insert(v);
                    }
                    Event::End(v) => {
                        active.remove(&v);
                    }
                    Event::Point(v) => point = point.max(Some(v)),
                }
            }
            let key = std::mem::take(&mut group[0].0);
            let after = active.last().copied();
            self.barriers.push(Boundary {
                key,
                at: point.max(after),
                after,
            });
        }
        let mut visible = 0;
        for i in 0..self.by_key.len() {
            let row = self.by_key[i];
            let floor = self.floor_by(|key| self.compare_key(row, key));
            if let Some(barrier) = floor
                && self.version(row)? <= barrier
            {
                continue;
            }
            self.by_key[visible] = row;
            visible += 1;
        }
        self.by_key.truncate(visible);
        Ok(())
    }

    fn floor_by(&self, compare: impl Fn(&Row) -> Ordering) -> Option<Version> {
        let upper = self.barriers.partition_point(|b| !compare(&b.key).is_lt());
        let boundary = self.barriers[..upper].last()?;
        if compare(&boundary.key).is_eq() {
            boundary.at
        } else {
            boundary.after
        }
    }

    pub(in crate::engine) fn floor(&self, key: &[Cell]) -> Option<Version> {
        self.floor_by(|bound| compare_keys(key, bound))
    }
}
