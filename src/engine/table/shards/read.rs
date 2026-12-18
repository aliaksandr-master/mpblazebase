//! Read-only snapshots of an explicit set of UTC days. The physical order
//! within one file supplies the final tie breaker for both consumers.
use super::{
    Cell, Error, FieldId, PartitionId, Result, Row, ShardRoute, ShardedTable, data, dispatch,
};
use crate::{
    accelerators::{BatchCursor, ColumnarBatch, FileFactory},
    concurrency::Snapshots,
    engine::{
        Guard, Partition,
        table::{DAY_NS, route},
    },
    schema::Direction,
};
use std::{
    io,
    num::NonZeroUsize,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

mod bounded;
mod merge;
mod spill;
mod totals;
pub use bounded::ShardWork;
pub use merge::ShardRows;
pub use totals::ShardOhlcv;

#[cfg(test)]
#[path = "read.tests.rs"]
mod tests;

const CHECK_INTERVAL: usize = 256;
const FILES: usize = 64;
const WORKERS: usize = 8;
const WORK_BYTES: usize = 512 * 1024 * 1024;

/// A bounded selection over strict append-only daily roots. Each call takes
/// a new snapshot of each present candidate file. No global barrier is implied.
#[derive(Clone, Debug)]
pub struct ShardQuery {
    /// Distinct UTC partition IDs (YYYYMMDD). Missing files contribute no rows.
    pub days: Vec<PartitionId>,
    /// Conjunction of distinct hash field IDs and their exact unsigned values.
    pub equals: Vec<(FieldId, u64)>,
    /// Order by nanosecond time. Ties always use ascending route and row position.
    pub direction: Direction,
    /// Number of matching rows to skip across all files.
    pub offset: usize,
    /// Maximum number of rows after the global offset.
    pub limit: Option<usize>,
    /// Upper bound including the calling thread, capped at eight.
    pub workers: NonZeroUsize,
    /// Candidate file budget after pruning, at most 64 including absent paths.
    pub max_files: usize,
    /// Sum of physical rows times schema width, at most one million.
    pub max_cells: usize,
    /// Total encoded payloads admitted across all candidates, at most 64 MiB.
    pub max_bytes: usize,
    /// Estimated working storage for data, at most 512 MiB. Excludes fixed
    /// handle costs, stacks and allocator overhead. This is not an RSS limit.
    pub max_work_bytes: usize,
    /// Set to true to request cancellation. Clones share this flag. Cancellation
    /// is cooperative and reports an interrupted I/O error without partial rows.
    pub cancelled: Arc<AtomicBool>,
}

impl ShardQuery {
    /// Select all rows of these days in chronological order with default budgets.
    #[must_use]
    pub fn new(days: Vec<PartitionId>, workers: NonZeroUsize) -> Self {
        Self {
            days,
            equals: Vec::new(),
            direction: Direction::Ascending,
            offset: 0,
            limit: None,
            workers,
            max_files: FILES,
            max_cells: data::MAX_CELLS,
            max_bytes: data::MAX_BYTES,
            max_work_bytes: WORK_BYTES,
            cancelled: Arc::default(),
        }
    }

    fn check(&self) -> Result<()> {
        if self.cancelled.load(Ordering::Relaxed) {
            return Err(io::Error::from(io::ErrorKind::Interrupted).into());
        }
        Ok(())
    }

    fn admit(&self, rows: usize, width: usize, bytes: usize, bounded: bool) -> Result<()> {
        let cells = rows.saturating_mul(width);
        // Raw frames, decoded columns and variable-width copies. Allow
        // geometric growth for local sort buffers and the merged row vector.
        let working = bytes
            .saturating_mul(4)
            .saturating_add(cells.saturating_mul(2 * size_of::<Cell>()))
            .saturating_add(
                rows.saturating_mul(2 * (size_of::<(Position, Row)>() + size_of::<Row>())),
            );
        if cells > self.max_cells.min(data::MAX_CELLS)
            || bytes > self.max_bytes.min(data::MAX_BYTES)
            || (!bounded && working > self.max_work_bytes.min(WORK_BYTES))
        {
            return Err(Error::Backpressure);
        }
        Ok(())
    }
}

/// Work done before applying a global offset and limit.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ShardReadStats {
    /// Number of candidate paths after pruning.
    pub candidates: usize,
    /// Number of present, verified files.
    pub opened: usize,
    /// Input rows visited, including rejected rows.
    pub scanned: usize,
    /// Upper bound on simultaneous scan lanes for these files.
    pub workers: usize,
    /// Rows handed to the ordered merge, zero for partial reductions.
    pub merge_rows: usize,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct Position {
    time: u64,
    route: ShardRoute,
    ordinal: usize,
}

struct BatchRow<'a> {
    batch: &'a ColumnarBatch<'a>,
    index: usize,
}

impl BatchRow<'_> {
    fn cell(&self, index: usize) -> Result<Cell> {
        let column = &self.batch.columns[index];
        if column
            .validity
            .is_some_and(|bits| !data::present(bits, self.index))
        {
            return Ok(Cell::Null);
        }
        data::cell(&column.values, self.index)
    }

    fn owned(&self) -> Result<Row> {
        (0..self.batch.columns.len())
            .map(|i| self.cell(i))
            .collect()
    }
}

struct Source<'a> {
    owner: &'a ShardedTable,
    file: &'a Partition,
    guard: Guard<'a>,
    route: ShardRoute,
    day: i64,
    filters: &'a [Option<u64>],
}

impl Source<'_> {
    fn visit(
        &self,
        query: &ShardQuery,
        mut emit: impl FnMut(Position, BatchRow<'_>) -> Result<()>,
    ) -> Result<()> {
        let timestamp = self.owner.slots[self.route.shard].1.definition.index;
        let mut cursor = self.file.stream(&self.guard)?;
        let mut base = 0;
        loop {
            query.check()?;
            let Some(batch) = cursor.next_batch()? else {
                return Ok(());
            };
            for index in 0..batch.data.rows {
                if index.is_multiple_of(CHECK_INTERVAL) {
                    query.check()?;
                }
                let row = BatchRow {
                    batch: &batch.data,
                    index,
                };
                let Cell::I64(ns) = row.cell(timestamp)? else {
                    return Err(Error::Corrupt);
                };
                let mut matches = true;
                let slot = self
                    .owner
                    .slot_by(ns, |field| {
                        let Cell::U64(value) = row.cell(field)? else {
                            return Err(Error::Corrupt);
                        };
                        if self.filters[field].is_some_and(|expected| value != expected) {
                            matches = false;
                        }
                        Ok(value)
                    })
                    .map_err(|_| Error::Corrupt)?;
                if ns.div_euclid(DAY_NS) != self.day || slot != self.route.shard {
                    return Err(Error::Corrupt);
                }
                if matches {
                    let ascending = ns.cast_unsigned() ^ (1 << 63);
                    let time = match query.direction {
                        Direction::Ascending => ascending,
                        Direction::Descending => !ascending,
                    };
                    emit(
                        Position {
                            time,
                            route: self.route,
                            ordinal: base + index,
                        },
                        row,
                    )?;
                }
            }
            base += batch.data.rows;
        }
    }
}

struct Plan {
    filters: Vec<Option<u64>>,
    slots: std::ops::Range<usize>,
    days: Vec<(PartitionId, i64, String)>,
}

impl ShardedTable {
    fn plan(&self, query: &ShardQuery) -> Result<Plan> {
        query.check()?;
        let schema = &self.slots[0].1.definition.schema;
        if query.days.is_empty() || query.equals.len() > self.indices.len() {
            return Err(Error::ContractMismatch);
        }
        let mut filters = vec![None; schema.fields.len()];
        for &(id, value) in &query.equals {
            let &index = self
                .indices
                .iter()
                .find(|&&i| schema.fields[i].id == id)
                .ok_or(Error::ContractMismatch)?;
            if filters[index].replace(value).is_some() {
                return Err(Error::ContractMismatch);
            }
        }
        let slots = if !self.indices.is_empty() && query.equals.len() == self.indices.len() {
            let slot = self.slot_by(0, |i| filters[i].ok_or(Error::ContractMismatch))?;
            slot..slot + 1
        } else {
            0..self.slots.len()
        };
        if query.days.len() > query.max_files.min(FILES) / slots.len() {
            return Err(Error::Backpressure);
        }
        let mut days = Vec::with_capacity(query.days.len());
        for &id in &query.days {
            let (day, path) = route(id)?;
            days.push((id, day, path));
        }
        days.sort_unstable_by_key(|entry| entry.0);
        if days.windows(2).any(|pair| pair[0].0 == pair[1].0) {
            return Err(Error::ContractMismatch);
        }
        Ok(Plan {
            filters,
            slots,
            days,
        })
    }

    fn map_files<T: Send>(
        &self,
        query: &ShardQuery,
        f: impl Fn(&Source<'_>) -> Result<T> + Sync,
    ) -> Result<(Vec<T>, ShardReadStats)> {
        self.with_sources(query, false, |sources, stats| {
            Ok((Self::collect_files(query, sources, f)?, stats))
        })
    }

    fn with_sources<T>(
        &self,
        query: &ShardQuery,
        bounded: bool,
        consume: impl FnOnce(&[Source<'_>], ShardReadStats) -> Result<T>,
    ) -> Result<T> {
        let plan = self.plan(query)?;
        let candidates = plan.days.len() * plan.slots.len();
        let mut files = Vec::with_capacity(candidates);
        for (partition, day, path) in plan.days {
            for shard in plan.slots.clone() {
                query.check()?;
                let (table, active) = &self.slots[shard];
                let mut options = active.definition.options(partition)?;
                options.storage.read_only = true;
                let file = match table.root.open_file(Path::new(&path), &options) {
                    Err(Error::Io(e)) if e.kind() == io::ErrorKind::NotFound => continue,
                    result => result?,
                };
                // Local permits read-only journal inspection. Sharded writes
                // require strict files, so shard reads enforce the same profile.
                if file.header.journal() {
                    return Err(Error::Unsupported);
                }
                files.push((ShardRoute { partition, shard }, day, file));
            }
        }
        let mut sources = Vec::with_capacity(files.len());
        let mut scanned = 0usize;
        let mut bytes = 0usize;
        for (route, day, file) in &files {
            query.check()?;
            let guard = file.snapshot()?;
            scanned = scanned.saturating_add(guard.usage.rows);
            bytes = bytes.saturating_add(guard.usage.bytes);
            query.admit(scanned, file.schema().fields.len(), bytes, bounded)?;
            sources.push(Source {
                owner: self,
                file,
                guard,
                route: *route,
                day: *day,
                filters: &plan.filters,
            });
        }
        let stats = ShardReadStats {
            candidates,
            opened: files.len(),
            scanned,
            workers: query.workers.get().min(WORKERS).min(files.len()),
            merge_rows: 0,
        };
        consume(&sources, stats)
    }

    fn collect_files<T: Send>(
        query: &ShardQuery,
        sources: &[Source<'_>],
        f: impl Fn(&Source<'_>) -> Result<T> + Sync,
    ) -> Result<Vec<T>> {
        let workers = query
            .workers
            .min(NonZeroUsize::new(WORKERS).unwrap_or(NonZeroUsize::MIN));
        let mut results = Vec::with_capacity(sources.len());
        dispatch(sources, workers, &mut results, |source, out| {
            out.push((source.route, query.check().and_then(|()| f(source))));
        });
        query.check()?;
        // A lane can finish multiple files before the next lane. Report
        // concurrent scan failures in the same order as a single lane.
        results.sort_unstable_by_key(|entry| entry.0);
        results.into_iter().map(|(_, result)| result).collect()
    }
}
