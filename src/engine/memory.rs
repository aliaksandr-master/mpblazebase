//! Shared, nonblocking admission. No lock is held during I/O or worker joins.
use super::{Cell, Cursor, Guard, Partition, ScanMetrics, Usage};
use crate::{
    Error, Result,
    accelerators::{BatchCursor, ReadBatch, ScanHint},
    maintenance::Diagnostic,
    query::Query,
};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex, MutexGuard},
};

#[cfg(test)]
#[path = "memory.tests.rs"]
mod tests;

/// One admission domain. Pass clones to independent partitions and shard operations.
/// Charges cover estimated engine working sets and retained page storage, not RSS.
#[derive(Clone)]
pub struct MemoryBudget(Arc<Mutex<State>>);

/// Current and cumulative counters across all clones of a budget.
#[derive(Clone, Copy, Debug, Default)]
#[non_exhaustive]
pub struct MemoryStats {
    /// Sum of working reservations and resident cache charges.
    pub used: usize,
    /// Largest simultaneous charge since creation.
    pub peak: usize,
    /// Resident cache charges, including entry storage.
    pub cached: usize,
    /// Physical page requests served from the cache.
    pub hits: u64,
    /// Cache lookups that required positioned reads.
    pub misses: u64,
    /// Pages displaced by cache or working-set pressure.
    pub evictions: u64,
}

struct State {
    limit: usize,
    stats: MemoryStats,
    pages: VecDeque<Entry>,
}

pub(super) struct Reservation {
    budget: MemoryBudget,
    bytes: usize,
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.budget.lock().stats.used -= self.bytes;
    }
}

impl MemoryBudget {
    /// Construct an empty budget. A zero limit rejects nonempty reservations.
    #[must_use]
    pub fn new(limit: usize) -> Self {
        Self(Arc::new(Mutex::new(State {
            limit,
            stats: MemoryStats::default(),
            pages: VecDeque::new(),
        })))
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Return a consistent snapshot of admission and cache counters.
    #[must_use]
    pub fn stats(&self) -> MemoryStats {
        self.lock().stats
    }

    /// Return the current charge in bytes.
    #[must_use]
    pub fn used(&self) -> usize {
        self.stats().used
    }

    /// Return the high-water mark in bytes.
    #[must_use]
    pub fn peak(&self) -> usize {
        self.stats().peak
    }

    pub(super) fn reserve(&self, bytes: usize) -> Result<Reservation> {
        let mut state = self.lock();
        if !state.make_room(bytes) {
            return Err(Error::Backpressure);
        }
        state.charge(bytes);
        Ok(Reservation {
            budget: self.clone(),
            bytes,
        })
    }
}

// One namespace per pinned guard, even across reopen or physical bank reuse.
// Entries own only the identity token, never the guard or its file lease.
pub(super) struct Pages {
    budget: MemoryBudget,
    namespace: Arc<()>,
    limit: usize,
}

type Stamp = (i64, i64, u64);
struct Entry {
    namespace: Arc<()>,
    stamp: Stamp,
    offset: u64,
    data: Box<[u8]>,
}

impl Entry {
    fn bytes(&self) -> usize {
        self.data.len() + size_of::<Self>()
    }
}

impl State {
    fn charge(&mut self, bytes: usize) {
        self.stats.used += bytes;
        self.stats.peak = self.stats.peak.max(self.stats.used);
    }

    fn remove(&mut self, i: usize, pressure: bool) {
        if let Some(page) = self.pages.remove(i) {
            self.stats.used -= page.bytes();
            self.stats.cached -= page.bytes();
            self.stats.evictions = self.stats.evictions.saturating_add(u64::from(pressure));
        }
    }

    fn make_room(&mut self, bytes: usize) -> bool {
        if bytes > self.limit - (self.stats.used - self.stats.cached) {
            return false;
        }
        while bytes > self.limit - self.stats.used {
            self.remove(0, true);
        }
        true
    }
}

impl Pages {
    pub(super) fn enabled(&self) -> bool {
        self.limit != 0
    }

    pub(super) fn workers(&self, bytes: usize) -> Result<Reservation> {
        self.budget.reserve(bytes)
    }
    fn owns(&self, entry: &Entry) -> bool {
        Arc::ptr_eq(&self.namespace, &entry.namespace)
    }

    pub(super) fn lookup(&self, stamp: Stamp, offset: u64, length: u64) -> Option<Vec<u8>> {
        let mut state = self.budget.lock();
        let found = state.pages.iter().position(|page| {
            self.owns(page)
                && page.stamp == stamp
                && page.offset == offset
                && page.data.len() as u64 == length
        });
        if let Some(page) = found.and_then(|i| state.pages.remove(i)) {
            // The caller's reservation covers its independent decode buffer.
            let data = page.data.to_vec();
            state.pages.push_back(page);
            state.stats.hits = state.stats.hits.saturating_add(1);
            return Some(data);
        }
        state.stats.misses = state.stats.misses.saturating_add(1);
        None
    }

    pub(super) fn store(&self, stamp: Stamp, offset: u64, data: &[u8]) {
        let bytes = data.len() + size_of::<Entry>();
        if bytes > self.limit {
            return;
        }
        let mut state = self.budget.lock();
        // A concurrent miss may already have populated this immutable extent.
        if state
            .pages
            .iter()
            .any(|e| self.owns(e) && e.offset == offset && e.stamp == stamp)
        {
            return;
        }
        if !state.make_room(bytes) {
            return;
        }
        let mut local: usize = state
            .pages
            .iter()
            .filter(|e| self.owns(e))
            .map(Entry::bytes)
            .sum();
        while local > self.limit - bytes {
            let Some(i) = state.pages.iter().position(|e| self.owns(e)) else {
                return;
            };
            local -= state.pages[i].bytes();
            state.remove(i, true);
        }
        // Bound lookup and bookkeeping even for many very small pages.
        if state.pages.len() == 256 {
            state.remove(0, true);
        }
        state.pages.push_back(Entry {
            namespace: self.namespace.clone(),
            stamp,
            offset,
            data: data.into(),
        });
        state.stats.cached += bytes;
        state.charge(bytes);
    }
}

impl Drop for Pages {
    fn drop(&mut self) {
        let mut state = self.budget.lock();
        for i in (0..state.pages.len()).rev() {
            if self.owns(&state.pages[i]) {
                state.remove(i, false);
            }
        }
    }
}

/// A private directory and page namespace for a single pinned generation.
pub struct ManagedSnapshot<'a> {
    file: &'a Partition,
    guard: Guard<'a>,
    directory: Reservation,
}

/// A scan whose working reservation remains live until the cursor is dropped.
pub struct ManagedCursor<'a> {
    inner: Cursor<'a>,
    _work: Reservation,
}

impl Usage {
    // Admission weights: encoded data plus transient copies, cell arrays and
    // per-row positions. Fixed handle costs and allocator overhead are excluded.
    pub(super) fn estimate(self, width: usize) -> usize {
        self.bytes
            .saturating_mul(4)
            .saturating_add(
                self.rows.saturating_mul(
                    width
                        .saturating_mul(2 * size_of::<Cell>())
                        .saturating_add(128),
                ),
            )
            .saturating_add(64 * 1024)
    }
}

impl Partition {
    /// Pin a private snapshot with a shared admission budget and optional page cache.
    /// The cache is used for indexed page reads. Zero disables it. Full scans
    /// retain their normal independent verification path.
    ///
    /// # Errors
    /// Propagates snapshot errors or returns [`Error::Backpressure`] if the
    /// directory estimate cannot fit even after eviction.
    pub fn managed_snapshot(
        &self,
        budget: &MemoryBudget,
        cache_bytes: usize,
    ) -> Result<ManagedSnapshot<'_>> {
        let mut guard = self.pin_snapshot(false)?;
        let directory = budget.reserve(guard.usage.estimate(self.schema().fields.len()))?;
        guard.pages = Some(Arc::new(Pages {
            namespace: Arc::new(()),
            limit: cache_bytes,
            budget: budget.clone(),
        }));
        Ok(ManagedSnapshot {
            file: self,
            guard,
            directory,
        })
    }
}

impl ManagedSnapshot<'_> {
    /// Run a named aggregate, reserving a separate allowance for group keys,
    /// state, map entries and result rows. The metadata-only count needs no
    /// group allowance.
    ///
    /// # Errors
    /// Propagates binding and execution errors. Returns [`Error::Backpressure`]
    /// if admission fails or the distinct groups exceed the allowance.
    pub fn aggregate(
        &self,
        views: &super::ViewCatalog,
        name: &str,
        parameters: &[crate::Value],
        workers: std::num::NonZeroUsize,
        group_bytes: usize,
    ) -> Result<super::AggregateReport> {
        let _scan = self.directory.budget.reserve(self.directory.bytes)?;
        let _groups = self.directory.budget.reserve(group_bytes)?;
        views.bind(name, self.file, &self.guard)?.reduce(
            parameters,
            Some(workers),
            Some(group_bytes),
        )
    }

    /// Admit a scan against this generation. Each concurrent cursor is charged
    /// separately, including worker scratch and outstanding lookahead.
    ///
    /// # Errors
    /// Returns [`Error::Backpressure`] before execution on admission failure,
    /// or the same query and integrity errors as [`Partition::cursor`].
    pub fn cursor(&self, query: &Query, hints: &[ScanHint]) -> Result<ManagedCursor<'_>> {
        let work = self.directory.budget.reserve(self.directory.bytes)?;
        Ok(ManagedCursor {
            inner: self.file.cursor(&self.guard, query, hints)?,
            _work: work,
        })
    }
}

impl ManagedCursor<'_> {
    /// Stop outstanding reads. Drop the cursor to return the working reservation.
    pub fn cancel(&mut self) {
        self.inner.cancel();
    }

    /// Worker counters for an accelerated scan.
    #[must_use]
    pub fn metrics(&self) -> Option<ScanMetrics> {
        self.inner.metrics()
    }

    /// Execution choices and ignored preferences.
    #[must_use]
    pub fn diagnostics(&self) -> &[Diagnostic] {
        self.inner.diagnostics()
    }
}

impl BatchCursor for ManagedCursor<'_> {
    fn next_batch(&mut self) -> Result<Option<ReadBatch<'_>>> {
        self.inner.next_batch()
    }
}
