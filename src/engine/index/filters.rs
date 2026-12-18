//! Optional, budgeted summaries built only from decoded authoritative pages.
use super::{Cell, Frames, PageOffset, Record, Result, data, gather, page_bytes};
use crate::engine::expression::{Operator, Predicate, hash_literal};

use std::sync::OnceLock;

const WORDS: usize = 32;
const MAX_STRING: usize = 64;
const SLOT: usize = size_of::<Summary>() + 2 * MAX_STRING;
type Bloom = [u64; WORDS];

#[derive(Clone)]
struct Summary {
    min: Cell,
    max: Cell,
    bloom: Bloom,
}

fn positions(cell: &Cell) -> [u16; 3] {
    let mut hash = blake3::Hasher::new();
    hash_literal(&mut hash, cell);
    let digest = hash.finalize();
    let words = digest.as_bytes().as_chunks::<2>().0;
    [words[0], words[1], words[2]].map(u16::from_le_bytes)
}

fn bits(seeds: [u16; 3]) -> [(usize, u64); 3] {
    seeds.map(|word| {
        let bit = usize::from(word) % (64 * WORDS);
        (bit / 64, 1 << (bit % 64))
    })
}

fn heap(cell: &Cell) -> usize {
    match cell {
        Cell::Binary(bytes) => bytes.len(),
        Cell::Utf8(text) => text.len(),
        _ => 0,
    }
}

impl Summary {
    fn new(cells: &[Cell]) -> Self {
        let mut min = &Cell::Null;
        let mut max = &Cell::Null;
        let mut bloom = [0; WORDS];
        for cell in cells.iter().filter(|v| !matches!(v, Cell::Null)) {
            if matches!(min, Cell::Null) || data::compare(cell, min).is_lt() {
                min = cell;
            }
            if data::compare(cell, max).is_gt() {
                max = cell;
            }
            for (index, bit) in bits(positions(cell)) {
                bloom[index] |= bit;
            }
        }
        // A missing lower bound with a present upper bound is ambiguous,
        // so discard both bounds together for long strings.
        if heap(min).max(heap(max)) > MAX_STRING {
            min = &Cell::Null;
            max = &Cell::Null;
        }
        Self {
            min: min.clone(),
            max: max.clone(),
            bloom,
        }
    }

    fn possible(&self, op: Operator, value: &Cell, seeds: &OnceLock<[u16; 3]>) -> bool {
        if matches!(self.min, Cell::Null) {
            // No non-null cells, or bounds too large to retain.
            if self.bloom == [0; WORDS] {
                return false;
            }
            if !matches!(op, Operator::Eq) {
                return true;
            }
        } else {
            let min = data::compare(&self.min, value);
            let max = data::compare(&self.max, value);
            match op {
                Operator::Lt => return min.is_lt(),
                Operator::Le => return min.is_le(),
                Operator::Gt => return max.is_gt(),
                Operator::Ge => return max.is_ge(),
                Operator::Ne => return min.is_ne() || max.is_ne(),
                Operator::Eq if min.is_gt() || max.is_lt() => return false,
                Operator::Eq => (),
            }
        }
        bits(*seeds.get_or_init(|| positions(value)))
            .iter()
            .all(|&(i, bit)| self.bloom[i] & bit != 0)
    }
}

#[derive(Clone)]
pub(in crate::engine) struct Filters {
    pages: Vec<Summary>,
    limit: usize,
    heap_bytes: usize,
    stamp: Option<(i64, i64, u64)>,
}

impl Filters {
    pub(super) fn new(budget: usize) -> Self {
        Self {
            pages: Vec::new(),
            limit: budget / SLOT,
            heap_bytes: 0,
            stamp: None,
        }
    }

    pub(super) fn start(&mut self, frames: &Frames) {
        if self.limit > 0 {
            self.stamp = frames.change_stamp().ok();
        }
    }

    pub(super) fn bytes(&self) -> usize {
        self.pages.capacity() * size_of::<Summary>() + self.heap_bytes
    }

    pub(super) fn bloom_bytes(&self) -> usize {
        self.pages.len() * size_of::<Bloom>()
    }

    pub(super) fn add_group(
        &mut self,
        schema: &Record,
        group: &[PageOffset],
        columns: &[Vec<Cell>],
        positions: &[usize],
        payload: &[u8],
        offset: u64,
    ) -> Result<()> {
        for (i, page) in group.iter().enumerate().take(self.limit - self.pages.len()) {
            if self.pages.len() == self.pages.capacity() {
                let more = self.pages.len().max(8).min(self.limit - self.pages.len());
                self.pages.reserve_exact(more);
            }
            let column = &columns[i];
            let summary = if column.is_empty() {
                let bytes = page_bytes(payload, offset, page)?;
                Summary::new(&gather(&schema.fields[i], page, bytes, positions)?)
            } else {
                Summary::new(&column[column.len() - positions.len()..])
            };
            self.heap_bytes += heap(&summary.min) + heap(&summary.max);
            self.pages.push(summary);
        }
        Ok(())
    }

    pub(in crate::engine) fn current(&self, frames: &Frames) -> bool {
        self.stamp
            .is_some_and(|t| frames.change_stamp().ok() == Some(t))
    }

    pub(in crate::engine) fn probe(&self, base: usize, predicate: &Predicate) -> Probe {
        let terms = predicate.terms();
        let single = terms.len() == 1;
        for (field, op, value, seeds) in terms {
            if let Some(summary) = self.pages.get(base + field) {
                if !summary.possible(op, value, seeds) {
                    return Probe::Skip;
                }
                if single && matches!(op, Operator::Eq) {
                    return Probe::Bloom;
                }
            }
        }
        Probe::Read
    }
}

pub(in crate::engine) enum Probe {
    Read,
    Bloom,
    Skip,
}

#[cfg(test)]
#[path = "filters.tests.rs"]
mod tests;
