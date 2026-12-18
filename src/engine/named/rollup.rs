//! Accumulate ordered, visible input and retain only group states across batches.
use super::{ViewBinding, binding};
use crate::{
    Error, Result, Value,
    accelerators::{BatchCursor, ScanHint},
    engine::{Cell, Row, data},
    query::Reader,
    views::{Expr, Plan},
};
use std::num::NonZeroUsize;

mod groups;

pub(super) use groups::Groups;

/// Work performed for one snapshot and one set of parameters.
#[derive(Debug, Default, Clone, Copy)]
#[non_exhaustive]
pub struct AggregateStats {
    /// Matching visible rows, including rows with null inputs.
    pub input_rows: u64,
    /// Number of result groups, including the global group on empty input.
    pub groups: usize,
    /// Input batches delivered by a scan.
    pub batches: usize,
    /// Actual worker count. Zero indicates a serial path or a metadata count.
    pub workers: usize,
    /// Partial aggregate states combined with other states.
    pub merges: usize,
    /// Peak bytes in retained encoded states, excluding maps and scan buffers.
    pub peak_state_bytes: usize,
    /// A complete verified directory provided the unfiltered visible row count.
    pub exact_count: bool,
}

/// Rows contain grouping keys first, then aggregate results in projection order.
#[derive(Debug)]
#[non_exhaustive]
pub struct AggregateReport {
    pub rows: Vec<Row>,
    pub stats: AggregateStats,
}

fn count_only(plan: &Plan) -> bool {
    plan.filter.is_none()
        && plan.group_by.is_empty()
        && matches!(
            plan.definition.expressions.as_slice(),
            [Expr::Call{function,args,..}] if function=="count" && args.is_empty()
        )
}

impl ViewBinding<'_> {
    /// Read visible rows with at most `workers` readers and combine partial states.
    ///
    /// The coordinator assigns a single ordinal in final query order before
    /// splitting the aggregate into partial states. This resolves equal times
    /// consistently across reader counts and batch boundaries.
    ///
    /// # Errors
    /// Rejects row views, malformed arguments, arithmetic overflow, I/O errors
    /// and working sets above the state limits.
    pub fn aggregate(
        &self,
        parameters: &[Value],
        workers: NonZeroUsize,
    ) -> Result<AggregateReport> {
        self.reduce(parameters, Some(workers), None)
    }

    /// Use the full scalar scan and a single reduction for comparison.
    ///
    /// # Errors
    /// Returns binding, read, arithmetic or state budget errors.
    pub fn aggregate_reference(&self, parameters: &[Value]) -> Result<AggregateReport> {
        self.reduce(parameters, None, None)
    }

    pub(in crate::engine) fn reduce(
        &self,
        parameters: &[Value],
        workers: Option<NonZeroUsize>,
        group_bytes: Option<usize>,
    ) -> Result<AggregateReport> {
        if !self.plan.definition.aggregate {
            return Err(Error::Unsupported);
        }
        let (mut query, intervals) = binding::input(self.file.schema(), &self.plan, parameters)?;
        let mut stats = AggregateStats::default();
        if workers.is_some() && count_only(&self.plan) {
            // Physical row counts include obsolete versions. The guard's
            // verified permutation has already resolved all deletion barriers.
            let count = self.file.catalog(self.guard)?.by_sort.len() as u64;
            stats.input_rows = count;
            stats.exact_count = true;
            stats.groups = 1;
            return Ok(AggregateReport {
                rows: vec![vec![Cell::U64(count)]],
                stats,
            });
        }
        let mut groups = Groups::new(&self.plan, &query.projection, &intervals)?;
        if let Some(bytes) = group_bytes {
            groups.constrain(bytes)?;
        }
        if let Some(max_workers) = workers {
            let hints = [
                ScanHint::Parallel { max_workers },
                ScanHint::CompressedExecution,
            ];
            let mut cursor = self.file.cursor(self.guard, &query, &hints)?;
            stats.workers = cursor.metrics().map_or(0, |m| m.workers);
            let mut row = Row::with_capacity(query.projection.len());
            while let Some(batch) = cursor.next_batch()? {
                stats.batches += 1;
                // This cursor requests dense batches. Refuse an unexpected mask
                // instead of including positions excluded by a predicate.
                if batch.selection.is_some() {
                    return Err(Error::ContractMismatch);
                }
                for i in 0..batch.data.rows {
                    row.clear();
                    for column in &batch.data.columns {
                        row.push(
                            if column.validity.is_none_or(|bits| data::present(bits, i)) {
                                data::cell(&column.values, i)?
                            } else {
                                Cell::Null
                            },
                        );
                    }
                    groups.push(&row, stats.input_rows)?;
                    stats.input_rows += 1;
                }
                groups.flush()?;
            }
        } else {
            query.index = Some("full".into());
            for row in self.file.read(self.guard, &query)? {
                groups.push(&row?, stats.input_rows)?;
                stats.input_rows += 1;
            }
            stats.batches = usize::from(stats.input_rows != 0);
        }
        let (rows, merges, peak) = groups.finish()?;
        stats.groups = rows.len();
        stats.merges = merges;
        stats.peak_state_bytes = peak;
        Ok(AggregateReport { rows, stats })
    }
}
