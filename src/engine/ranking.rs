//! Total ordering for explicit queries, shared by full rows and projected keys.
use super::{Cell, Guard, Partition, Row, data, expression::ordered_kind};
use crate::{
    Error, Result,
    schema::{Direction, Record, SortKey},
};
use std::cmp::Ordering;

#[cfg(test)]
#[path = "ranking.tests.rs"]
mod tests;

type Origin = (u64, u32);

pub(super) struct Rank {
    pub(super) position: usize,
    pub(super) values: Row,
    pub(super) origin: Origin,
}

pub(super) struct OrderKey {
    indices: Vec<usize>,
    directions: Vec<Direction>,
}

impl OrderKey {
    pub(super) fn bind(schema: &Record, order: &[SortKey]) -> Result<Self> {
        if order.is_empty() {
            return Err(Error::Unsupported);
        }
        let mut available = data::field_indices(schema);
        let mut indices = Vec::new();
        let mut directions = Vec::new();
        for key in order {
            let index = available
                .remove(&key.field)
                .ok_or(Error::ContractMismatch)?;
            ordered_kind(&schema.fields[index])?;
            indices.push(index);
            directions.push(key.direction.clone());
        }
        // Schema validation guarantees ordered identity fields. Those already
        // requested cannot distinguish ties and keep their requested direction.
        for id in &schema.key_fields {
            if let Some(index) = available.remove(id) {
                indices.push(index);
                directions.push(Direction::Ascending);
            }
        }
        Ok(Self {
            indices,
            directions,
        })
    }

    pub(super) fn indices(&self) -> &[usize] {
        &self.indices
    }

    fn compare_values<'a>(
        &self,
        pairs: impl Iterator<Item = (&'a Cell, &'a Cell)>,
        left: Origin,
        right: Origin,
    ) -> Ordering {
        for ((a, b), direction) in pairs.zip(&self.directions) {
            let cmp = data::compare(a, b);
            if !cmp.is_eq() {
                return match direction {
                    Direction::Ascending => cmp,
                    Direction::Descending => cmp.reverse(),
                };
            }
        }
        left.cmp(&right)
    }

    pub(super) fn sort_rows(&self, rows: &mut [(Row, Origin)]) {
        rows.sort_unstable_by(|(a, left), (b, right)| {
            self.compare_values(self.indices.iter().map(|&i| (&a[i], &b[i])), *left, *right)
        });
    }

    pub(super) fn compare(&self, a: &Rank, b: &Rank) -> Ordering {
        self.compare_values(a.values.iter().zip(&b.values), a.origin, b.origin)
    }

    pub(super) fn ranked(
        &self,
        file: &Partition,
        guard: &Guard<'_>,
        positions: &[usize],
    ) -> Result<Vec<Rank>> {
        let catalog = file.catalog(guard)?;
        if positions.iter().any(|&i| i >= guard.usage.rows) {
            return Err(Error::Corrupt);
        }
        let mut reader = catalog.reader(file.schema(), file.frames(guard)?);
        let rows = reader.project(positions, self.indices())?;
        positions
            .iter()
            .zip(rows)
            .map(|(&position, values)| {
                let version = catalog.version(position)?;
                Ok(Rank {
                    position,
                    values,
                    origin: (version.commit_seq, version.op_index),
                })
            })
            .collect()
    }
}
