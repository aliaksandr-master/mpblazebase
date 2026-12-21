use super::{
    Partition, Row, ScanMetrics, Usage,
    data::{self, Buffer, Fixed},
    disk::{Frames, Pin, Prefix},
    execution::Execution,
};
use crate::{
    Error, Key, Result,
    accelerators::{BatchCursor, ColumnarReader, ReadBatch, ScanHint},
    concurrency::{Snapshot, Snapshots},
    maintenance::Diagnostic,
    query::{Order, Query, Reader, Versioned},
    schema::Record,
};
use std::{
    borrow::Cow,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
};
mod select;

pub(super) const BATCH_ROWS: usize = 1024;
const _: () = assert!(BATCH_ROWS.is_multiple_of(8));

#[derive(Clone, Debug)]
enum Collected {
    Fixed(Fixed),
    General(std::vec::IntoIter<Row>),
}

impl Query {
    /// Read all fields in schema order and all rows in declared ascending order.
    #[must_use]
    pub fn all(schema: &Record) -> Self {
        Self {
            range: None,
            filter: None,
            projection: schema.fields.iter().map(|field| field.id).collect(),
            order: Order::Ascending,
            limit: None,
            index: None,
        }
    }
}

/// A committed prefix of exactly one open handle. Its pages are never overwritten.
pub struct Guard<'a> {
    owner: &'a Partition,
    pub(super) pages: Option<Arc<super::memory::Pages>>,
    pub(super) prefix: Prefix,
    pub(super) usage: Usage,
    pub(super) cache: Arc<SnapshotCache>,
}

pub(super) struct SnapshotCache {
    pin: Pin,
    pub(super) epoch: u64,
    pub(super) ordered: AtomicBool,
    pub(super) index: OnceLock<Arc<super::index::Catalog>>,
    pub(super) building: Mutex<()>,
    pub(super) conditions: Mutex<super::conditions::Cache>,
    pub(super) projection: Mutex<Option<super::projection::Verified>>,
}

impl Guard<'_> {
    pub(crate) const fn digest(&self) -> [u8; 32] {
        self.prefix.digest()
    }

    // Capture only pinned state. The worker holds its own Arc to the same owner.
    pub(super) fn for_worker(&self) -> impl FnOnce(&Partition) -> Guard<'_> + use<> {
        let pages = self.pages.clone();
        let (prefix, usage, cache) = (self.prefix, self.usage, Arc::clone(&self.cache));
        move |owner| Guard {
            owner,
            pages,
            prefix,
            usage,
            cache,
        }
    }
}

impl Snapshot for Guard<'_> {
    fn visible_through(&self) -> u64 {
        self.prefix.generation
    }
    fn generation(&self) -> u64 {
        self.cache.epoch
    }
    fn partition(&self) -> u64 {
        self.owner.header.partition
    }
}

impl Snapshots for Partition {
    type Guard<'a> = Guard<'a>;
    fn snapshot(&self) -> Result<Guard<'_>> {
        self.pin_snapshot(true)
    }
}

impl Partition {
    pub(super) fn pin_snapshot(&self, share_sealed: bool) -> Result<Guard<'_>> {
        let mut state = self.state()?;
        let cache = if share_sealed && let Some(cache) = &state.sealed_index {
            Arc::clone(cache)
        } else {
            let cache = Arc::new(SnapshotCache {
                pin: state.disk.pin(),
                epoch: state.disk.epoch(),
                index: OnceLock::new(),
                building: Mutex::new(()),
                conditions: Mutex::default(),
                projection: Mutex::default(),
                ordered: AtomicBool::new(
                    state.usage.rows == 0 || self.schema().sort_key.is_empty(),
                ),
            });
            // Finalization is irreversible. Only this file's immutable
            // generation can share its verified directory across guards.
            if share_sealed && state.disk.phase() == super::disk::Phase::Sealed {
                state.sealed_index = Some(Arc::clone(&cache));
            }
            cache
        };
        Ok(Guard {
            owner: self,
            pages: None,
            prefix: state.disk.prefix(),
            usage: state.usage,
            cache,
        })
    }
}

impl Partition {
    pub(super) fn check_guard(&self, guard: &Guard<'_>) -> Result<()> {
        if std::ptr::eq(self, guard.owner) {
            Ok(())
        } else {
            Err(Error::InvalidSnapshot)
        }
    }

    pub(super) fn check_query(&self, guard: &Guard<'_>, query: &Query) -> Result<()> {
        self.check_guard(guard)?;
        let schema = self.schema();
        if self.header.compactable()
            || schema.revision_field.is_some()
            || query.range.is_some()
            || query.filter.is_some()
            || query.limit.is_some()
            || query.index.is_some()
            || !matches!(query.order, Order::Ascending)
            || query
                .projection
                .iter()
                .copied()
                .ne(schema.fields.iter().map(|field| field.id))
        {
            return Err(Error::Unsupported);
        }
        Ok(())
    }

    pub(super) fn frames(&self, guard: &Guard<'_>) -> Result<Frames> {
        // Clone the handle under the mutex. Committed bytes are immutable.
        let mut frames = self
            .state()?
            .disk
            .pinned_frames(guard.prefix, &guard.cache.pin)?;
        frames.pages.clone_from(&guard.pages);
        Ok(frames)
    }

    fn collect(&self, guard: &Guard<'_>, query: &Query) -> Result<Collected> {
        self.check_query(guard, query)?;
        let schema = self.schema();
        let mut fixed = Fixed::new(schema, guard.usage.rows)?;
        let mut rows = Vec::new();
        let mut usage = super::Usage::default();
        let mut frames = self.frames(guard)?;
        while frames.advance()? {
            let payload = super::journal::pages(&self.header, frames.payload())?;
            let count = if let Some(buffer) = &mut fixed {
                buffer.append(schema, payload, guard.usage.rows)?
            } else {
                let flat = super::grouped::flat(schema, payload)?;
                let group = data::decode(schema, &flat)?;
                let count = group.len();
                rows.try_reserve(count).map_err(|_| Error::Backpressure)?;
                rows.extend(group);
                count
            };
            usage = usage
                .extend(schema.fields.len(), count, frames.payload().len())
                .map_err(|_| Error::Corrupt)?;
        }
        if usage != guard.usage {
            return Err(Error::Corrupt);
        }
        if let Some(mut buffer) = fixed {
            if buffer.is_sorted() {
                guard.cache.ordered.store(true, Ordering::Relaxed);
            } else {
                buffer.sort();
            }
            Ok(Collected::Fixed(buffer))
        } else {
            data::sort(schema, &mut rows);
            Ok(Collected::General(rows.into_iter()))
        }
    }

    /// Plan a scan with observable diagnostics for ignored optimizations.
    /// Worker-backed scans may return page errors while consuming batches.
    ///
    /// # Errors
    /// Rejects foreign snapshots, unsupported queries and damaged data.
    pub fn cursor<'a>(
        &'a self,
        guard: &Guard<'_>,
        query: &Query,
        hints: &[ScanHint],
    ) -> Result<Cursor<'a>> {
        self.check_guard(guard)?;
        if let Some(cursor) = self.worker_cursor(guard, query, hints)? {
            return Ok(cursor);
        }
        if self.check_query(guard, query).is_err() {
            return self.select_cursor(guard, query, hints);
        }
        Ok(Cursor {
            execution: None,
            schema: Cow::Borrowed(self.schema()),
            selection: None,
            selected: Vec::new(),
            data: self.collect(guard, query)?,
            buffer: None,
            diagnostics: hints
                .iter()
                .map(|hint| Diagnostic {
                    component: "scan".into(),
                    message: format!("ignored {hint:?}, using full scalar scan"),
                })
                .collect(),
        })
    }
}

/// An owned scan result. Dense columns materialize individual rows on demand.
#[derive(Clone, Debug)]
pub struct Rows {
    data: Collected,
    remaining: std::ops::Range<usize>,
}

impl Rows {
    // The selective reader already owns fully decoded rows. IntoIter can
    // transfer the original allocation without constructing a second list.
    pub(super) fn materialize(self) -> Result<Vec<Row>> {
        match self.data {
            Collected::General(rows) => Ok(rows.collect()),
            Collected::Fixed(_) => self.collect(),
        }
    }
}

impl Iterator for Rows {
    type Item = Result<Row>;

    fn next(&mut self) -> Option<Self::Item> {
        let index = self.remaining.next()?;
        match &mut self.data {
            Collected::Fixed(buffer) => Some(Ok(buffer.row(index))),
            Collected::General(rows) => rows.next().map(Ok),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.remaining.size_hint()
    }
}

impl DoubleEndedIterator for Rows {
    fn next_back(&mut self) -> Option<Self::Item> {
        let index = self.remaining.next_back()?;
        match &mut self.data {
            Collected::Fixed(buffer) => Some(Ok(buffer.row(index))),
            Collected::General(rows) => rows.next_back().map(Ok),
        }
    }
}

impl ExactSizeIterator for Rows {}
impl std::iter::FusedIterator for Rows {}

impl Reader for Partition {
    type Row = Row;
    type Rows<'a> = Rows;

    fn get(&self, guard: &Guard<'_>, key: &Key) -> Result<Option<Versioned<Row>>> {
        self.point(guard, key)
    }

    fn read<'a>(&'a self, guard: &'a Guard<'a>, query: &Query) -> Result<Self::Rows<'a>> {
        self.check_guard(guard)?;
        if self.check_query(guard, query).is_err() {
            let rows = self.select(guard, query, &[])?.rows;
            return Ok(Rows {
                remaining: 0..rows.len(),
                data: Collected::General(rows.into_iter()),
            });
        }
        Ok(Rows {
            data: self.collect(guard, query)?,
            remaining: 0..guard.usage.rows,
        })
    }
}

/// Lending cursor. Batches remain valid until the next call.
pub struct Cursor<'a> {
    execution: Option<Box<Execution>>,
    schema: Cow<'a, Record>,
    selection: Option<std::vec::IntoIter<bool>>,
    selected: Vec<u32>,
    data: Collected,
    buffer: Option<Buffer>,
    diagnostics: Vec<Diagnostic>,
}

impl Cursor<'_> {
    /// Stop outstanding reads and release the cursor's pins. Further calls
    /// return the end of the stream. Other guards remain usable.
    pub fn cancel(&mut self) {
        if let Some(work) = self.execution.as_mut() {
            work.cancel();
            self.diagnostics[0].message = work.report();
        }
        self.data = Collected::General(Vec::new().into_iter());
        self.buffer = None;
    }

    /// Worker and prefetch counters for an accelerated scan, including after cancellation.
    #[must_use]
    pub fn metrics(&self) -> Option<ScanMetrics> {
        self.execution.as_ref().map(|work| work.metrics())
    }

    /// Selective scan counters and any ignored execution hints.
    #[must_use]
    pub fn diagnostics(&self) -> &[Diagnostic] {
        &self.diagnostics
    }
}

impl BatchCursor for Cursor<'_> {
    fn next_batch(&mut self) -> Result<Option<ReadBatch<'_>>> {
        if let Some(work) = self.execution.as_mut() {
            self.buffer = None;
            let result = work.next(&self.schema);
            self.diagnostics[0].message = work.report();
            return Ok(result?.map(|buffer| self.buffer.insert(buffer).batch()));
        }
        let rows = match &mut self.data {
            Collected::Fixed(buffer) => return Ok(buffer.next()),
            Collected::General(rows) => rows,
        };
        let n = rows.len().min(BATCH_ROWS);
        if n == 0 {
            return Ok(None);
        }
        let buffer = Buffer::new(&self.schema, &rows.as_slice()[..n])?;
        rows.by_ref().take(n).for_each(drop);
        let mut batch = self.buffer.insert(buffer).batch();
        if let Some(mask) = &mut self.selection {
            self.selected.clear();
            self.selected.extend(
                (0_u32..)
                    .zip(mask.take(n))
                    .filter_map(|(i, keep)| keep.then_some(i)),
            );
            batch.selection = Some(&self.selected);
        }
        Ok(Some(batch))
    }
}

impl ColumnarReader for Partition {
    type Cursor<'a> = Cursor<'a>;
    fn scan_batches<'a>(
        &'a self,
        guard: &'a Guard<'a>,
        query: &Query,
        hints: &[ScanHint],
    ) -> Result<Cursor<'a>> {
        self.cursor(guard, query, hints)
    }
}
