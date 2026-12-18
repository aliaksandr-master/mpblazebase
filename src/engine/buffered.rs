//! A single file owner shared by synchronous and asynchronous clients.
mod control;
mod queue;
mod reader;

use super::{MemoryBudget, Partition, Row, data, journal, memory::Reservation};
use crate::{
    Error, Result, Ticket,
    accelerators::{
        Capabilities, Capability, ColumnarBatch, ColumnarWriter, FileOptions, FileProfile,
        IngestOrder, InsertOptions, RetryPolicy,
    },
    schema::Record,
    write::{Batch, Writer},
};
pub use control::ControlSocket;
pub(super) use control::socket as local_socket;
use std::{
    path::Path,
    sync::{Arc, Mutex, atomic::AtomicBool},
    time::{Duration, Instant},
};

/// Per-owner admission and publication limits. Retry expiry is stored in the file.
#[derive(Clone, Copy, Debug)]
pub struct QueueOptions {
    /// Maximum reserved job and owned input bytes, including in-flight groups.
    pub queue_bytes: usize,
    /// Maximum rows per group, also the early drain threshold.
    pub batch_rows: usize,
    /// Maximum batching delay before attempting publication.
    pub max_delay: Duration,
    /// Require batch IDs and retain them for this duration from group encoding.
    pub retention: Option<Duration>,
    /// Stably sort each group by the schema sort key.
    pub reorder: bool,
    /// Bound outstanding completion registrations.
    pub max_waiters: usize,
}

impl Capabilities for Buffered {
    fn file_profile(&self) -> Result<FileProfile> {
        self.file.file_profile()
    }

    fn negotiate(&self, required: &[Capability]) -> Result<Vec<Capability>> {
        let mut supported = self.file.negotiate(&[])?;
        supported.retain(|c| !matches!(c, Capability::Presorted | Capability::OrderedAppend));
        if self.config.retention.is_some() {
            supported.push(Capability::RetryDeduplication);
        }
        if self.config.reorder {
            supported.push(Capability::LateRuns);
        }
        if required.iter().all(|feature| supported.contains(feature)) {
            Ok(supported)
        } else {
            Err(Error::Unsupported)
        }
    }
}

impl Default for QueueOptions {
    fn default() -> Self {
        Self {
            queue_bytes: 16 * 1024 * 1024,
            batch_rows: 16_384,
            max_delay: Duration::from_millis(5),
            retention: None,
            reorder: false,
            max_waiters: 1024,
        }
    }
}

impl QueueOptions {
    fn validate(self, options: &FileOptions) -> Result<()> {
        if self.queue_bytes == 0
            || self.batch_rows == 0
            || self.max_waiters == 0
            || self.max_delay.is_zero()
            || Instant::now().checked_add(self.max_delay).is_none()
            || self.reorder && options.schema.sort_key.is_empty()
        {
            return Err(Error::ContractMismatch);
        }
        if let Some(window) = self.retention
            && (window.is_zero()
                || window.as_nanos() + u128::from(journal::now()?) > u128::from(u64::MAX))
        {
            return Err(Error::ContractMismatch);
        }
        Ok(())
    }

    fn accepts(self, options: &InsertOptions) -> bool {
        let retention = match options.retry {
            RetryPolicy::Disabled => None,
            RetryPolicy::Deduplicate { retention } => Some(retention),
        };
        matches!(options.order, IngestOrder::General)
            && options.layout.is_empty()
            && retention == self.retention
            && match &options.reorder {
                None => !self.reorder,
                Some(window) => {
                    self.reorder
                        && window.max_rows.get() == self.batch_rows
                        && window.max_bytes.get() == self.queue_bytes
                        && window.delay_limit == self.max_delay
                }
            }
    }
}

/// Optional adaptive grouping and MPQ1 preparation limits.
#[derive(Clone, Copy, Debug)]
pub struct QueueTuning {
    /// Maximum idle gap after an admission, capped by the oldest job's deadline.
    pub idle_delay: Duration,
    /// Total owner threads including the publisher. One runs serially,
    /// two overlap preparation and I/O, three or more can split columns.
    pub workers: usize,
}

impl QueueTuning {
    fn validate(self, config: QueueOptions) -> Result<()> {
        if !(1..=64).contains(&self.workers)
            || self.idle_delay.is_zero()
            || self.idle_delay > config.max_delay
        {
            return Err(Error::ContractMismatch);
        }
        Ok(())
    }
}

/// Session counters for the buffered owner. Opening starts a fresh sample.
#[derive(Clone, Copy, Debug, Default)]
pub struct PipelineMetrics {
    /// Groups whose pages were prepared, including unpublished work.
    pub prepared: u64,
    /// Groups encoded with more than one column worker.
    pub parallel: u64,
    /// Groups that reused a previous MPG1 output allocation.
    pub reused: u64,
    /// Most reserved bytes, including preparation in the tuned mode.
    pub peak_bytes: usize,
    /// Most rows admitted and not yet acknowledged.
    pub peak_rows: usize,
}

/// A consistent sample of admission, publication and retry counters.
#[derive(Clone, Copy, Default, Debug)]
pub struct QueueMetrics {
    pub queue_bytes: usize,
    pub pending_rows: usize,
    pub last_group: usize,
    pub late_rows: u64,
    pub retry_hits: u64,
    pub conflicts: u64,
    pub barrier_lag: u64,
    pub accepted: u64,
    pub durable_through: u64,
}

pub(super) struct Submission {
    pub(super) admitted_at: u64,
    pub(super) hash: Option<[u8; 32]>,
    pub(super) ticket: Ticket,
    pub(super) retry_id: Option<[u8; 16]>,
    pub(super) rows: Vec<Row>,
}

#[derive(Clone, Copy)]
pub(super) struct Receipt {
    pub(super) ticket: Ticket,
    pub(super) commit: u64,
    pub(super) retry_id: Option<[u8; 16]>,
    pub(super) hash: [u8; 32],
    pub(super) expires: u64,
}

/// Exclusive owner of an MPQ1 partition. Share via [`Arc`]. Call
/// [`Writer::shutdown`] before dropping the owner to observe drain failures.
pub struct Buffered {
    signals: Mutex<Option<control::SignalGuard>>,
    owner: queue::Owner,
    file: Arc<Partition>,
    config: QueueOptions,
    reading: Arc<AtomicBool>,
}

impl Buffered {
    /// Create a new journal using a strict, uncompressed file descriptor.
    ///
    /// # Errors
    /// Rejects invalid limits, unsupported policies and existing files.
    pub fn create(path: &Path, options: &FileOptions, config: QueueOptions) -> Result<Self> {
        config.validate(options)?;
        Self::start(
            journal::create(path, options)?,
            config,
            Vec::new(),
            None,
            None,
        )
    }

    /// Take ownership and rebuild ticket and retry state from verified publications.
    ///
    /// # Errors
    /// Rejects invalid limits, incompatible files, conflicting owners and corruption.
    pub fn open(path: &Path, options: &FileOptions, config: QueueOptions) -> Result<Self> {
        config.validate(options)?;
        let (file, receipts) = journal::open(path, options)?;
        Self::start(file, config, receipts, None, None)
    }

    /// Create an MPQ1 owner with adaptive FIFO grouping. The byte limit
    /// includes codec reservations. A burst can wait at most `max_delay`
    /// for grouping, excluding preparation and previous publications.
    ///
    /// # Errors
    /// As for [`Self::create`]. Requires 1..=64 workers and a positive
    /// idle delay no greater than the queue's maximum delay.
    pub fn create_tuned(
        path: &Path,
        options: &FileOptions,
        config: QueueOptions,
        tuning: QueueTuning,
    ) -> Result<Self> {
        Self::tuned(path, options, config, tuning, None, true)
    }

    /// Recover any compatible MPQ1 file and enable [`Self::create_tuned`] scheduling.
    ///
    /// # Errors
    /// As for [`Self::open`] and [`Self::create_tuned`].
    pub fn open_tuned(
        path: &Path,
        options: &FileOptions,
        config: QueueOptions,
        tuning: QueueTuning,
    ) -> Result<Self> {
        Self::tuned(path, options, config, tuning, None, false)
    }

    /// Create a tuned owner and reserve its queue capacity before file creation.
    /// The publisher holds this charge until the queue is dropped.
    ///
    /// # Errors
    /// As for [`Self::create_tuned`], plus [`Error::Backpressure`] on budget exhaustion.
    pub fn create_managed(
        path: &Path,
        options: &FileOptions,
        config: QueueOptions,
        tuning: QueueTuning,
        budget: &MemoryBudget,
    ) -> Result<Self> {
        Self::tuned(path, options, config, tuning, Some(budget), true)
    }

    /// Reserve queue capacity and recover a tuned owner. The charge covers
    /// queue and codec reservations, excluding recovery and retry metadata.
    ///
    /// # Errors
    /// As for [`Self::open_tuned`], plus [`Error::Backpressure`] on budget exhaustion.
    pub fn open_managed(
        path: &Path,
        options: &FileOptions,
        config: QueueOptions,
        tuning: QueueTuning,
        budget: &MemoryBudget,
    ) -> Result<Self> {
        Self::tuned(path, options, config, tuning, Some(budget), false)
    }

    fn tuned(
        path: &Path,
        options: &FileOptions,
        config: QueueOptions,
        tuning: QueueTuning,
        budget: Option<&MemoryBudget>,
        create: bool,
    ) -> Result<Self> {
        config.validate(options)?;
        tuning.validate(config)?;
        let charge = budget
            .map(|pool| pool.reserve(config.queue_bytes))
            .transpose()?;
        let (file, receipts) = if create {
            (journal::create(path, options)?, Vec::new())
        } else {
            journal::open_tuned(path, options, config.queue_bytes / 8)?
        };
        Self::start(file, config, receipts, Some(tuning), charge)
    }

    fn start(
        file: Partition,
        config: QueueOptions,
        receipts: Vec<Receipt>,
        tuning: Option<QueueTuning>,
        charge: Option<Reservation>,
    ) -> Result<Self> {
        let file = Arc::new(file);
        Ok(Self {
            owner: queue::Owner::start(Arc::clone(&file), config, receipts, tuning, charge)?,
            file,
            config,
            signals: Mutex::default(),
            reading: Arc::default(),
        })
    }

    /// The canonical schema used for admission and reads.
    #[must_use]
    pub fn schema(&self) -> &Record {
        self.file.schema()
    }
}

impl ColumnarWriter for Buffered {
    fn insert_columns(
        &self,
        batch: Batch<ColumnarBatch<'_>>,
        options: &InsertOptions,
    ) -> Result<Ticket> {
        if !self.config.accepts(options) {
            return Err(Error::Unsupported);
        }
        let plan = data::ColumnPlan::new(self.schema(), batch.operations)?;
        if plan.rows > self.config.batch_rows || plan.size > self.config.queue_bytes {
            return Err(Error::Backpressure);
        }
        let mut operations = Vec::with_capacity(plan.rows);
        for fragment in plan.fragments {
            operations.extend(data::materialize(&fragment)?);
        }
        self.accept(Batch {
            retry_id: batch.retry_id,
            durability: batch.durability,
            ordering: batch.ordering,
            operations,
        })
    }
}
