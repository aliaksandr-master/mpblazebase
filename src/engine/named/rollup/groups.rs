//! Batch-local reductions and ordered output for a single bound aggregate view.
use crate::{
    Error, Result,
    aggregate::{Aggregate, Finalize, State},
    engine::{
        Cell, Row,
        named::syntax,
        reduction::{Measure, Metric, Sample},
    },
    views::{Expr, Plan},
};
use std::collections::{BTreeMap, btree_map::Entry};

mod saved;

const MAX_GROUPS: usize = 65_536;
const MAX_STATE_BYTES: usize = 64 * 1024 * 1024;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Key {
    Signed(i64),
    Unsigned(u64),
}

struct Dimension {
    column: usize,
    interval: Option<i64>,
    unsigned: bool,
}

struct Reduction {
    // COUNT(*) has no input column.
    column: Option<usize>,
    measure: Measure,
}

fn column(projection: &[u32], id: u32) -> Result<usize> {
    projection
        .iter()
        .position(|&field| field == id)
        .ok_or(Error::ContractMismatch)
}

impl Dimension {
    fn bind(expr: &Expr, projection: &[u32], interval: u64) -> Result<Self> {
        let (id, interval, unsigned) = match expr {
            Expr::Field { id, data_type } if interval == 0 => (*id, None, data_type.name == "u64"),
            Expr::Call { function, args, .. } if function == "time_bucket" && interval > 0 => {
                let Some(Expr::Field { id, .. }) = args.first() else {
                    return Err(Error::ContractMismatch);
                };
                (
                    *id,
                    Some(i64::try_from(interval).map_err(|_| Error::ContractMismatch)?),
                    false,
                )
            }
            _ => return Err(Error::ContractMismatch),
        };
        Ok(Self {
            column: column(projection, id)?,
            interval,
            unsigned,
        })
    }

    fn key(&self, row: &[Cell]) -> Result<Key> {
        match (row.get(self.column), self.interval) {
            (Some(Cell::I64(n)), None) => Ok(Key::Signed(*n)),
            (Some(Cell::U64(n)), None) => Ok(Key::Unsigned(*n)),
            (Some(Cell::I64(time)), Some(width)) => time
                .div_euclid(width)
                .checked_mul(width)
                .map(Key::Signed)
                .ok_or(Error::OutOfSpace),
            _ => Err(Error::ContractMismatch),
        }
    }
}

impl Reduction {
    fn bind(expr: &Expr, projection: &[u32]) -> Result<Self> {
        let Expr::Call { function, args, .. } = expr else {
            return Err(Error::ContractMismatch);
        };
        let metric = match function.as_str() {
            "count" => Metric::Count,
            "sum" => Metric::Sum,
            "mean" => Metric::Mean,
            "min" | "low" => Metric::Min,
            "max" | "high" => Metric::Max,
            "open" => Metric::Open,
            "close" => Metric::Close,
            _ => return Err(Error::Unsupported),
        };
        // The ordered scan has already used the timestamp and tie breakers
        // to assign one global ordinal per visible row.
        let (column, scale) = match args.first() {
            Some(Expr::Field { id, data_type }) => {
                (Some(column(projection, *id)?), syntax::scale(data_type)?)
            }
            None if metric == Metric::Count => (None, 0),
            _ => return Err(Error::ContractMismatch),
        };
        Ok(Self {
            column,
            measure: Measure::new(metric, scale)?,
        })
    }

    fn sample(&self, row: &[Cell], ordinal: u64) -> Result<Sample> {
        let value = match self.column {
            None => Some(1),
            Some(index) => match row.get(index) {
                Some(Cell::Null) => None,
                Some(Cell::I64(n)) => Some(i128::from(*n)),
                Some(Cell::U64(n)) => Some(i128::from(*n)),
                Some(Cell::I128(n)) => Some(*n),
                _ => return Err(Error::ContractMismatch),
            },
        };
        Ok(Sample { value, ordinal })
    }
}

type States = BTreeMap<Vec<Key>, Vec<State>>;

pub(in crate::engine::named) struct Groups {
    dimensions: Vec<Dimension>,
    reductions: Vec<Reduction>,
    key: Vec<Key>,
    pending: States,
    totals: States,
    // Only track() allocates ledger entries. Ordinary reads use push().
    ids: BTreeMap<Vec<Key>, u32>,
    limit: usize,
    bytes_per_group: usize,
    peak: usize,
    merges: usize,
}

fn initial(reductions: &[Reduction]) -> Vec<State> {
    reductions.iter().map(|r| r.measure.initial()).collect()
}

impl Groups {
    pub(super) fn constrain(&mut self, bytes: usize) -> Result<()> {
        // Include final rows during materialization, key and state vectors
        // and space for partially full B-tree nodes in both maps.
        let entry = self.bytes_per_group
            + self.dimensions.len() * size_of::<Key>()
            + self.reductions.len() * size_of::<State>()
            + (self.dimensions.len() + self.reductions.len()) * size_of::<Cell>()
            + size_of::<Row>()
            + 4 * size_of::<(Vec<Key>, Vec<State>)>();
        self.limit = self.limit.min(bytes / entry);
        if self.limit == 0 {
            return Err(Error::Backpressure);
        }
        Ok(())
    }

    pub(in crate::engine::named) fn new(
        plan: &Plan,
        projection: &[u32],
        intervals: &[u64],
    ) -> Result<Self> {
        if plan.group_by.len() != intervals.len() {
            return Err(Error::ContractMismatch);
        }
        let dimensions = plan
            .group_by
            .iter()
            .zip(intervals)
            .map(|(expr, &width)| Dimension::bind(expr, projection, width))
            .collect::<Result<_>>()?;
        let reductions = plan
            .definition
            .expressions
            .iter()
            .map(|expr| Reduction::bind(expr, projection))
            .collect::<Result<Vec<_>>>()?;
        // Measure states are fixed-width throughout accumulation and merge.
        let bytes_per_group = initial(&reductions).iter().map(|s| s.bytes.len()).sum();
        let limit = MAX_GROUPS.min(
            MAX_STATE_BYTES
                .checked_div(bytes_per_group)
                .ok_or(Error::ContractMismatch)?,
        );
        Ok(Self {
            dimensions,
            reductions,
            key: Vec::with_capacity(intervals.len()),
            pending: States::new(),
            totals: States::new(),
            ids: BTreeMap::new(),
            limit,
            bytes_per_group,
            peak: 0,
            merges: 0,
        })
    }

    pub(in crate::engine::named) fn push(&mut self, row: &[Cell], ordinal: u64) -> Result<()> {
        self.key.clear();
        for dimension in &self.dimensions {
            self.key.push(dimension.key(row)?);
        }
        let states = if let Some(states) = self.pending.get_mut(&self.key) {
            states
        } else {
            // Reclaim duplicate groups before admitting a new partial. At
            // capacity an existing group can still grow directly in totals.
            if self.pending.len() + self.totals.len() == self.limit && !self.pending.is_empty() {
                self.flush()?;
            }
            if self.totals.len() == self.limit {
                self.totals.get_mut(&self.key).ok_or(Error::Backpressure)?
            } else {
                self.pending
                    .entry(self.key.clone())
                    .or_insert_with(|| initial(&self.reductions))
            }
        };
        for (reduction, state) in self.reductions.iter().zip(states) {
            reduction
                .measure
                .accumulate(state, &reduction.sample(row, ordinal)?)?;
        }
        Ok(())
    }

    pub(super) fn flush(&mut self) -> Result<()> {
        // Retained states only grow between flushes. Moving a disjoint
        // group into totals preserves the live count, merging lowers it.
        let live = self.totals.len() + self.pending.len();
        self.peak = self.peak.max(live * self.bytes_per_group);
        for (key, states) in std::mem::take(&mut self.pending) {
            match self.totals.entry(key) {
                Entry::Vacant(slot) => {
                    slot.insert(states);
                }
                Entry::Occupied(mut slot) => {
                    for ((reduction, target), source) in
                        self.reductions.iter().zip(slot.get_mut()).zip(&states)
                    {
                        reduction.measure.merge(target, source)?;
                    }
                    self.merges = self
                        .merges
                        .checked_add(states.len())
                        .ok_or(Error::OutOfSpace)?;
                }
            }
        }
        Ok(())
    }

    pub(in crate::engine::named) fn finish(mut self) -> Result<(Vec<Row>, usize, usize)> {
        if self.dimensions.is_empty() && self.pending.is_empty() && self.totals.is_empty() {
            self.pending.insert(Vec::new(), initial(&self.reductions));
        }
        self.flush()?;
        let mut rows = Vec::with_capacity(self.totals.len());
        for (key, states) in self.totals {
            let mut row = Row::with_capacity(key.len() + states.len());
            row.extend(key.into_iter().map(|part| match part {
                Key::Signed(value) => Cell::I64(value),
                Key::Unsigned(value) => Cell::U64(value),
            }));
            for (reduction, state) in self.reductions.iter().zip(&states) {
                row.push(reduction.measure.finalize(state)?);
            }
            rows.push(row);
        }
        Ok((rows, self.merges, self.peak))
    }
}

#[cfg(test)]
#[path = "groups.tests.rs"]
mod tests;
