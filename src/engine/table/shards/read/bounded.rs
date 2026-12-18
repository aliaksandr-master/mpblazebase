//! Shared admission for fixed-width scans, external ordering and exact reductions.
use super::{
    Cell, Error, Position, Result, Row, ShardQuery, ShardReadStats, ShardRows, ShardedTable,
    Source, WORK_BYTES, data, spill::Runs,
};
use crate::engine::{MemoryBudget, execution, memory::Reservation};
use std::path::Path;

#[cfg(test)]
#[path = "bounded.tests.rs"]
mod tests;

/// Working storage for one bounded shard operation. Reuse the same budget
/// across callers. The estimate excludes open handles, fixed metadata, stacks,
/// allocator overhead and results after they leave the engine.
pub struct ShardWork<'a> {
    /// Shared admission pool. Failure to reserve never waits for another reader.
    pub budget: &'a MemoryBudget,
    /// Maximum bytes of positioned rows in one in-memory sort run.
    pub sort_bytes: usize,
    /// Trusted private local directory. None disables spilling.
    pub spill_directory: Option<&'a Path>,
    /// Maximum combined logical length of the two scratch files.
    pub max_spill_bytes: u64,
}

impl ShardWork<'_> {
    pub(super) fn reserve(
        &self,
        query: &ShardQuery,
        sources: &[Source<'_>],
        lanes: usize,
        workspace: usize,
    ) -> Result<Reservation> {
        // Only active files have frame buffers. Charge the largest lanes,
        // including framing, expansion of compressed fixed-width columns,
        // decoded cells and per-column scratch. Retained partials are separate.
        let mut costs = [0; super::FILES];
        for (cost, source) in costs.iter_mut().zip(sources) {
            *cost = source
                .guard
                .usage
                .estimate(source.file.schema().fields.len());
        }
        costs.sort_unstable_by(|a, b| b.cmp(a));
        let bytes = costs[..lanes].iter().sum::<usize>() + workspace;
        if bytes > query.max_work_bytes.min(WORK_BYTES) {
            return Err(Error::Backpressure);
        }
        self.budget.reserve(bytes)
    }
}

pub(super) enum Output<'a> {
    Page(&'a mut Vec<Row>),
    Bar(&'a mut dyn FnMut(usize, &Row) -> Result<()>),
}

impl ShardedTable {
    /// Read a globally ordered fixed-width page in one lane. Spill sorted
    /// runs when the sort buffer fills. No rows escape on a failed scan.
    ///
    /// # Errors
    /// As for [`Self::read`]. Variable-width schemas return [`Error::Unsupported`].
    /// Insufficient RAM or disabled spill returns [`Error::Backpressure`].
    /// A spill quota failure returns [`Error::OutOfSpace`]. Filesystem errors
    /// propagate, including failures when creating private scratch files.
    pub fn read_bounded(&self, query: &ShardQuery, work: &ShardWork<'_>) -> Result<ShardRows> {
        let mut rows = Vec::new();
        let stats = self.ordered(query, work, Output::Page(&mut rows))?;
        Ok(ShardRows { rows, stats })
    }

    pub(super) fn check_fixed(&self) -> Result<()> {
        if !execution::fixed(&self.slots[0].1.definition.schema) {
            return Err(Error::Unsupported);
        }
        Ok(())
    }

    pub(super) fn ordered(
        &self,
        query: &ShardQuery,
        work: &ShardWork<'_>,
        mut output: Output<'_>,
    ) -> Result<ShardReadStats> {
        self.check_fixed()?;
        let schema = &self.slots[0].1.definition.schema;
        self.with_sources(query, true, |sources, mut stats| {
            stats.workers = stats.opened.min(1);
            let take = query
                .limit
                .unwrap_or(usize::MAX)
                .min(stats.scanned.saturating_sub(query.offset));
            let cells = schema.fields.len() * size_of::<Cell>();
            let entry = size_of::<(Position, Row)>() + cells;
            let prefix = if take == 0 { 0 } else { query.offset + take };
            let capacity = (work.sort_bytes / entry).min(stats.scanned).min(prefix * 2);
            let result = match output {
                Output::Page(_) => take * (size_of::<Row>() + cells),
                Output::Bar(_) => 1024,
            };
            // Includes two merge heads, one row codec workspace and the final row.
            let mut scratch = 16 * data::minimum_payload(schema)? + 4096;
            if work.spill_directory.is_some() && capacity < stats.scanned && prefix > capacity / 2 {
                scratch += super::spill::BUFFER_BYTES;
            }
            let _reservation = work.reserve(
                query,
                sources,
                stats.workers,
                capacity * entry + result + scratch,
            )?;
            let mut runs = Runs::new(work, schema, capacity)?;
            for source in sources {
                source.visit(query, |position, row| {
                    if take != 0 {
                        runs.push(query, position, row.owned()?)?;
                    }
                    Ok(())
                })?;
            }
            stats.merge_rows = runs.len();
            if let Output::Page(rows) = &mut output {
                rows.reserve_exact(take);
            }
            runs.finish(query, |rank, row| match &mut output {
                Output::Page(rows) => {
                    rows.push(row);
                    Ok(())
                }
                Output::Bar(add) => add(rank, &row),
            })?;
            query.check()?;
            Ok(stats)
        })
    }
}
