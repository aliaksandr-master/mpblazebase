//! Single-owner storage. Strict submissions wait for both file barriers.
//! Buffered submissions expose admission separately from publication.
//! Reconcile an uncertain write by reopening before deciding whether to replay it.
//! Strict scans materialize a bounded snapshot and sort it stably in memory.
//! A separate streaming API reads ordered snapshots one frame at a time.

mod archive;
mod buffered;
mod changes;
mod checkpoint;
mod conditions;
mod coordinated;
mod coverage;
mod data;
mod delta;
mod disk;
mod execution;
mod expression;
mod host;
mod index;
mod journal;
mod maintenance;
mod memory;
mod metadata;
mod named;
mod ordered;
mod pack;
mod pipeline;
mod projection;
mod ranking;
mod reduction;
mod scan;
mod seal;
mod streaming;
mod table;
mod transfer;
mod ttl;
mod vector;
use data::pages::grouped;

pub use buffered::{
    Buffered, ControlSocket, PipelineMetrics, QueueMetrics, QueueOptions, QueueTuning,
};
pub use coordinated::{
    Epoch, LocalAuthority, OwnerStats, RemoteSnapshot, RemoteTicket, RemoteWriter,
};
pub use coverage::{MutationCoverage, MutationGroup};
pub use data::{Cell, Row};
pub use disk::{LocalFs, TableRoot};
pub use host::TradeBridge;
pub use index::IndexStats;
pub use maintenance::{CompactionOptions, CompactionReport};
pub use memory::{ManagedCursor, ManagedSnapshot, MemoryBudget, MemoryStats};
pub use named::{
    AggregateReport, AggregateStats, ProjectedCatalog, RefreshReport, SavedReport, SavedView,
    ViewArtifact, ViewBinding, ViewCatalog, ViewCompiler, ViewFunctions, ViewValue,
};
pub use pipeline::ScanMetrics;
pub use reduction::{Measure, Metric, Sample};
pub use scan::{Cursor, Guard, Rows};
pub use seal::{SealReport, SealedFile};
pub use streaming::StreamCursor;
pub use table::{
    ArchiveTable, DailyTable, DayMigration, EvolvingDay, RouteOutcome, ShardLayout, ShardLease,
    ShardOhlcv, ShardOutcome, ShardPolicy, ShardQuery, ShardReadStats, ShardRoute, ShardRows,
    ShardWork, ShardWriter, ShardedTable, TtlMaintenanceStatus,
};
pub use transfer::TransferReport;
pub use vector::PriceFilter;

use crate::{
    Error, Result, Ticket,
    accelerators::{
        Capabilities, Capability, ColumnarBatch, ColumnarWriter, FileFactory, FileOptions,
        FileProfile, IngestOrder, InsertOptions, LayoutHint, RetryPolicy, Values,
    },
    commit::Progress,
    maintenance::{Command, CommandControl, Diagnostic, Mode},
    query::OpenPartition,
    write::{Batch, Durability, Ordering, Status, Writer},
};
use disk::Disk;
use metadata::Header;
use ordered::Submission;
use std::{
    path::Path,
    sync::{Mutex, MutexGuard},
};

/// Opens one local partition by path. The file lock lives as long as the handle.
#[derive(Debug, Clone, Copy, Default)]
pub struct Local;

/// One file and one publication order, including for callers sharing the handle.
pub struct Partition {
    rewrite: Mutex<()>,
    index: Mutex<Option<index::Verified>>,
    header: Header,
    route: Option<table::Binding>,
    ttl_binding: Option<table::TtlBinding>,
    state: Mutex<State>,
}

struct State {
    disk: Disk,
    usage: Usage,
    access: Access,
    compactable: bool,
    draining: bool,
    saved_digest: Option<[u8; 32]>,
    sealed_index: Option<std::sync::Arc<scan::SnapshotCache>>,
    last_ingest: Option<IngestOrder>,
    maximum: Option<Row>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Access {
    Reader,
    Writer,
    Failed,
    Closed,
}

// Keep the entire committed prefix scannable, including the oldest pinned snapshot.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Usage {
    rows: usize,
    bytes: usize,
}

impl Usage {
    fn extend(self, width: usize, rows: usize, bytes: usize) -> Result<Self> {
        let rows = self.rows.checked_add(rows).ok_or(Error::Backpressure)?;
        let bytes = self.bytes.checked_add(bytes).ok_or(Error::Backpressure)?;
        if rows.saturating_mul(width) > 4 * data::MAX_CELLS || bytes > 4 * data::MAX_BYTES {
            return Err(Error::Backpressure);
        }
        Ok(Self { rows, bytes })
    }
}

impl FileFactory for Local {
    type File = Partition;

    fn create_file(&self, path: &Path, options: &FileOptions) -> Result<Partition> {
        create_with(options, |bytes| Disk::create(path, bytes))
    }

    fn open_file(&self, path: &Path, options: &FileOptions) -> Result<Partition> {
        open_with(options, |read_only| Disk::open(path, read_only))
    }
}

impl FileFactory for TableRoot {
    type File = Partition;

    fn create_file(&self, path: &Path, options: &FileOptions) -> Result<Partition> {
        create_with(options, |bytes| Disk::create_at(self, path, bytes))
    }

    fn open_file(&self, path: &Path, options: &FileOptions) -> Result<Partition> {
        open_with(options, |read_only| Disk::open_at(self, path, read_only))
    }
}

fn create_with(
    options: &FileOptions,
    create: impl FnOnce(&[u8]) -> Result<Disk>,
) -> Result<Partition> {
    let header = Header::requested(options)?;
    if options.storage.read_only {
        return Err(Error::Unsupported);
    }
    let disk = create(&header.encode()?)?;
    Ok(Partition::new(header, disk, Usage::default(), false))
}

fn open_with(options: &FileOptions, open: impl FnOnce(bool) -> Result<Disk>) -> Result<Partition> {
    let expected = Header::requested(options)?;
    let read_only = options.storage.read_only;
    let mut disk = open(read_only)?;
    let (header, usage) = validate_open(&disk, &expected, read_only)?;
    if !read_only && header.ttl() {
        disk.finish_ttl_switch(&header)?;
    }
    let sealed = disk.phase() == disk::Phase::Sealed;
    let file = Partition::new(header, disk, usage, read_only);
    if sealed {
        file.verify_archive()?;
    }
    Ok(file)
}

fn validate_open(
    disk: &Disk<impl disk::Backend>,
    expected: &Header,
    read_only: bool,
) -> Result<(Header, Usage)> {
    let header = Header::decode(disk.header(), read_only)?;
    if header.journal() && !read_only {
        return Err(Error::Unsupported);
    }
    if !header.matches_contract(expected) {
        return Err(Error::ContractMismatch);
    }
    let usage = inspect_usage(disk, &header)?;
    if !read_only {
        if disk.phase() != disk::Phase::Open {
            return Err(Error::Sealed);
        }
        // Confirm publication, without claiming to have checked historical pages.
        disk.confirm_recovery()?;
    }
    Ok((header, usage))
}

fn inspect_usage(disk: &Disk<impl disk::Backend>, header: &Header) -> Result<Usage> {
    let usage = disk.usage()?;
    let width = header.schema.fields.len();
    let generation = usize::try_from(disk.generation()).map_err(|_| Error::Corrupt)?;
    if usage.rows > generation.saturating_mul(data::MAX_CELLS / width) {
        return Err(Error::Corrupt);
    }
    if header.compactable() {
        maintenance::bound(usage, width, disk.checkpoint_rows()).map_err(|_| Error::Corrupt)?;
    }
    Usage::default()
        .extend(width, usage.rows, usage.bytes)
        .map_err(|_| Error::Corrupt)
}

fn verify(disk: &Disk<impl disk::Backend>, header: &Header) -> Result<(Usage, Option<Diagnostic>)> {
    if header.compactable() {
        return checkpoint::verify(disk, header);
    }
    if header.journal() {
        return journal::check(disk, header).map(|usage| (usage, None));
    }
    if header.mutations() {
        return coverage::verify_mutations(disk, header);
    }
    if metadata::grouped(&header.schema) {
        let mut stats = grouped::Stats::default();
        let usage = checked_prefix(disk, header, |payload| stats.check(&header.schema, payload))?;
        return Ok((
            usage,
            Some(Diagnostic {
                component: "pages".into(),
                message: stats.report(&header.schema),
            }),
        ));
    }
    checked_prefix(disk, header, |payload| {
        data::validate_payload(&header.schema, payload)
    })
    .map(|usage| (usage, None))
}

fn checked_prefix(
    disk: &Disk<impl disk::Backend>,
    header: &Header,
    mut validate: impl FnMut(&[u8]) -> Result<usize>,
) -> Result<Usage> {
    let expected = inspect_usage(disk, header)?;
    let mut usage = Usage::default();
    disk.visit_prefix(disk.prefix(), |previous, payload| {
        disk.check_spare(previous, usage)?;
        let rows = validate(payload)?;
        usage = usage
            .extend(header.schema.fields.len(), rows, payload.len())
            .map_err(|_| Error::Corrupt)?;
        Ok(())
    })?;
    if usage != expected {
        return Err(Error::Corrupt);
    }
    Ok(usage)
}

impl Partition {
    fn new(header: Header, disk: Disk, usage: Usage, read_only: bool) -> Self {
        let access = if read_only {
            Access::Reader
        } else {
            Access::Writer
        };
        let compactable = header.compactable();
        Self {
            rewrite: Mutex::new(()),
            index: Mutex::default(),
            header,
            route: None,
            ttl_binding: None,
            state: Mutex::new(State {
                disk,
                usage,
                access,
                compactable,
                draining: false,
                saved_digest: None,
                sealed_index: None,
                last_ingest: None,
                maximum: None,
            }),
        }
    }

    fn state(&self) -> Result<MutexGuard<'_, State>> {
        self.state.lock().map_err(|_| Error::UnknownOutcome)
    }

    fn publish(
        &self,
        rows: usize,
        size: usize,
        encode: impl FnOnce() -> Result<Vec<u8>>,
    ) -> Result<Ticket> {
        self.publish_with_order(rows, size, Submission::General, encode)
    }

    fn publish_with_order(
        &self,
        rows: usize,
        size: usize,
        submission: Submission,
        encode: impl FnOnce() -> Result<Vec<u8>>,
    ) -> Result<Ticket> {
        let width = self.schema().fields.len();
        // This check reserves nothing. Release the mutex before encoding and
        // hashing, then account against the latest root under the writer lock.
        let compress = metadata::grouped(self.schema());
        self.state()?
            .admit(width, rows, if compress { 0 } else { size })?;
        let payload = encode()?;
        debug_assert!(compress || payload.len() == size);
        let mut state = self.state()?;
        let usage = state.admit(width, rows, payload.len())?;
        let (order, maximum) = submission.check_boundary(&self.header, &mut state)?;
        state.persist(|disk| disk.append(&payload, rows))?;
        state.usage = usage;
        state.last_ingest = Some(order);
        state.maximum = maximum;
        Ok(state.disk.generation())
    }

    /// Path of the last successful publication on this handle. Row writes use
    /// [`IngestOrder::General`]. A newly opened handle starts with `None`.
    ///
    /// # Errors
    /// Returns [`Error::UnknownOutcome`] if the publication lock was poisoned.
    pub fn last_ingest_order(&self) -> Result<Option<IngestOrder>> {
        Ok(self.state()?.last_ingest)
    }

    pub(crate) const fn table_identity(&self) -> [u8; 16] {
        self.header.table_id
    }

    /// The canonical, fingerprinted schema of this partition.
    #[must_use]
    pub fn schema(&self) -> &crate::schema::Record {
        &self.header.schema
    }
}

impl State {
    fn admit(&self, width: usize, rows: usize, size: usize) -> Result<Usage> {
        self.writable()?;
        let next = self.usage.extend(width, rows, size)?;
        if self.compactable {
            maintenance::bound(next, width, self.disk.checkpoint_rows())?;
        }
        Ok(next)
    }

    fn writable(&self) -> Result<()> {
        match self.access {
            Access::Reader => Err(Error::Unsupported),
            Access::Failed => Err(Error::UnknownOutcome),
            Access::Closed => Err(Error::StaleOwner),
            Access::Writer if self.draining || self.disk.phase() != disk::Phase::Open => {
                Err(Error::Sealed)
            }
            Access::Writer if self.compactable => self.disk.check_writer(),
            Access::Writer => Ok(()),
        }
    }

    fn persist(&mut self, op: impl FnOnce(&mut Disk) -> Result<()>) -> Result<()> {
        self.writable()?;
        self.persist_owned(op)
    }

    fn persist_owned(&mut self, op: impl FnOnce(&mut Disk) -> Result<()>) -> Result<()> {
        op(&mut self.disk).inspect_err(|_| {
            self.access = Access::Failed;
            // A rewrite may have durably switched banks before the mirror
            // failed. New guards must use the counts of that active root.
            if let Ok(usage) = self.disk.usage() {
                self.usage = usage;
            }
        })
    }

    fn known(&self, ticket: Ticket) -> Result<()> {
        // A shared reader can see a complete root still in the OS cache.
        if self.access == Access::Reader {
            return Err(Error::Unsupported);
        }
        if ticket == 0 || ticket > self.disk.generation() {
            return Err(Error::Conflict);
        }
        Ok(())
    }

    fn progress(&self) -> Result<Progress> {
        self.writable()?;
        // Maintenance roots preserve the sequence of accepted writes.
        let generation = self.disk.generation();
        Ok(Progress {
            accepted: generation,
            durable_through: (generation != 0).then_some(generation),
            committed: generation,
            durable: generation,
        })
    }
}

fn admitted<T>(batch: &Batch<T>) -> Result<()> {
    if !matches!(batch.ordering, Ordering::Ordered)
        || !matches!(batch.durability, Durability::Durable)
        || batch.retry_id.is_some()
    {
        return Err(Error::Unsupported);
    }
    if batch.operations.is_empty() {
        return Err(Error::ContractMismatch);
    }
    Ok(())
}

impl OpenPartition for Partition {}

impl Writer for Partition {
    type Operation = Row;

    fn accept(&self, batch: Batch<Row>) -> Result<Ticket> {
        admitted(&batch)?;
        let rows = &batch.operations;
        let size = data::encoded_size(self.schema(), rows)?;
        if let Some(binding) = self.route {
            binding.check_rows(rows)?;
        }
        self.publish(rows.len(), size, || {
            if metadata::grouped(self.schema()) {
                let input = data::Buffer::new(self.schema(), rows)?;
                grouped::write(self.schema(), &[input.batch().data], rows.len(), size, &[])
            } else {
                data::encode_rows(self.schema(), rows, size)
            }
        })
    }

    fn status(&self, ticket: Ticket) -> Result<Status> {
        self.state()?.known(ticket)?;
        Ok(Status::Durable(ticket))
    }

    fn cancel(&self, ticket: Ticket) -> Result<bool> {
        self.state()?.known(ticket)?;
        Ok(false)
    }

    fn barrier(&self, through: Ticket) -> Result<Progress> {
        let state = self.state()?;
        state.known(through)?;
        state.progress()
    }

    fn force_sync(&self) -> Result<Progress> {
        // There is no buffered tail. The second sync precedes visibility under this lock.
        self.state()?.progress()
    }

    fn flush(&self) -> Result<()> {
        self.state()?.writable()
    }

    fn sync_data(&self) -> Result<()> {
        self.state()?.persist(|disk| disk.sync_data())
    }

    fn sync_all(&self) -> Result<()> {
        self.state()?.persist(|disk| disk.sync_all())
    }

    fn shutdown(&self) -> Result<()> {
        let mut state = self.state()?;
        state.writable()?;
        state.access = Access::Closed;
        Ok(())
    }
}

// Bound all borrowed variable data, including bytes at NULL positions.
// The canonical page budget is independent and counts only retained bytes.
fn preflight(fragments: &[ColumnarBatch<'_>], width: usize) -> Result<usize> {
    let max_rows = data::MAX_CELLS
        .checked_div(width)
        .ok_or(Error::InvalidSchema)?;
    let mut remaining = max_rows;
    let mut available = data::MAX_BYTES;
    for fragment in fragments {
        remaining = remaining
            .checked_sub(fragment.rows)
            .ok_or(Error::ContractMismatch)?;
        for column in &fragment.columns {
            let bytes = match column.values {
                Values::Binary { data, .. } => data.len(),
                Values::Utf8 { data, .. } => data.len(),
                _ => continue,
            };
            available = available
                .checked_sub(bytes)
                .ok_or(Error::ContractMismatch)?;
        }
    }
    Ok(max_rows - remaining)
}

impl ColumnarWriter for Partition {
    fn insert_columns(
        &self,
        batch: Batch<ColumnarBatch<'_>>,
        options: &InsertOptions,
    ) -> Result<Ticket> {
        admitted(&batch)?;
        if (self.header.mutations() || self.header.compactable())
            && options.order != IngestOrder::General
            || !matches!(options.retry, RetryPolicy::Disabled)
            || options.reorder.is_some()
            || !metadata::grouped(self.schema())
                && options
                    .layout
                    .iter()
                    .any(|hint| !matches!(hint, LayoutHint::PageOffsetIndex))
        {
            return Err(Error::Unsupported);
        }
        let plan = data::ColumnPlan::new(self.schema(), batch.operations)?;
        if let Some(binding) = self.route {
            binding.check_columns(&plan)?;
        }
        let submission = Submission::validate(self.schema(), &plan, options.order)?;
        self.publish_with_order(plan.rows, plan.size, submission, || {
            if metadata::grouped(self.schema()) {
                grouped::write(
                    self.schema(),
                    &plan.fragments,
                    plan.rows,
                    plan.size,
                    &options.layout,
                )
            } else {
                plan.encode()
            }
        })
    }
}

impl Capabilities for Partition {
    fn file_profile(&self) -> Result<FileProfile> {
        Ok(self.header.profile.clone())
    }

    fn negotiate(&self, required: &[Capability]) -> Result<Vec<Capability>> {
        let mut supported = vec![
            if self.schema().revision_field.is_some() {
                Capability::Versioned
            } else {
                Capability::AppendOnly
            },
            Capability::BatchScan,
            Capability::Uncompressed,
            Capability::PageOffsetIndex,
            Capability::SelectionVector,
            Capability::ConditionCache,
            Capability::TopN,
        ];
        if execution::fixed(self.schema()) {
            supported.extend([Capability::ParallelScan, Capability::Prefetch]);
            if self
                .schema()
                .fields
                .iter()
                .any(|field| field.codecs.iter().any(|codec| codec == "dictionary"))
            {
                supported.push(Capability::CompressedExecution);
            }
        }
        if !self.schema().key_fields.is_empty() {
            supported.extend([Capability::PointGet, Capability::MultiGet]);
        }
        let state = self.state()?;
        if self.header.compactable() && state.disk.phase() == disk::Phase::Open {
            supported.push(Capability::LightweightProjection);
        }
        if state.disk.phase() == disk::Phase::Sealed {
            supported.push(Capability::Sealed);
        }
        if state.access == Access::Writer
            && !state.draining
            && state.disk.phase() == disk::Phase::Open
        {
            supported.extend([Capability::ColumnarInsert, Capability::ForceSync]);
            if metadata::grouped(self.schema()) {
                supported.extend([Capability::AdaptiveCodec, Capability::AdaptiveGranularity]);
                if self
                    .schema()
                    .fields
                    .iter()
                    .any(|f| f.codecs.iter().any(|c| c == "sparse"))
                {
                    supported.push(Capability::SparseSerialization);
                }
            }
            if self.header.compactable() {
                if !self.header.ttl() {
                    supported.push(Capability::VerticalCompaction);
                }
                supported.push(Capability::WriteAmplificationLimit);
            }
            if self.header.mutations() {
                supported.extend([Capability::ConditionalMutations, Capability::RangeDelete]);
            } else if !self.header.compactable() && !self.schema().sort_key.is_empty() {
                supported.extend([Capability::Presorted, Capability::OrderedAppend]);
            }
        }
        if required.iter().all(|feature| supported.contains(feature)) {
            Ok(supported)
        } else {
            Err(Error::Unsupported)
        }
    }
}

/// Read-only access for tools that do not know the application descriptor.
pub struct Inspector {
    disk: Disk,
    header: Header,
}

impl Inspector {
    /// Open an existing file without accepting writes.
    ///
    /// # Errors
    /// Reports conflicting owners, malformed roots and unsupported reader features.
    pub fn open(path: &Path) -> Result<Self> {
        let disk = Disk::open(path, true)?;
        let header = Header::decode(disk.header(), true)?;
        Ok(Self { disk, header })
    }
}

impl CommandControl for Inspector {
    fn execute(&self, command: Command, mode: Mode, _dry_run: bool) -> Result<Vec<Diagnostic>> {
        if matches!(mode, Mode::ReadOnly) && matches!(command, Command::Analyze) {
            return self.analyze();
        }
        let sealed = self.disk.phase() == disk::Phase::Sealed;
        let command = match command {
            Command::Verify if sealed => Command::Check,
            other => other,
        };
        if !matches!(mode, Mode::ReadOnly) || !matches!(command, Command::Inspect | Command::Check)
        {
            return Err(Error::Unsupported);
        }
        let (usage, stats) = if matches!(command, Command::Check) {
            verify(&self.disk, &self.header)?
        } else {
            (inspect_usage(&self.disk, &self.header)?, None)
        };
        let mut report = self.header.diagnostics(
            self.disk.generation(),
            usage.rows,
            seal::phase_name(self.disk.phase()),
        );
        if sealed {
            report.push(self.archive_report(usage, matches!(command, Command::Check))?);
        }
        report.extend(self.disk.root_diagnostics());
        if matches!(command, Command::Check)
            && (self.header.compactable() || self.header.schema.revision_field.is_some())
        {
            use crate::concurrency::Snapshots;
            let file = Partition::new(
                Header::decode(self.disk.header(), true)?,
                self.disk.read_view(),
                usage,
                true,
            );
            let guard = file.snapshot()?;
            let catalog = file.catalog(&guard)?;
            report.push(Diagnostic {
                component: "visibility".into(),
                message: format!(
                    "physical_rows={} visible_keys={}",
                    usage.rows,
                    catalog.by_sort.len()
                ),
            });
            if self.header.compactable()
                && let Ok(Some(record)) = self.disk.saved()
            {
                report.push(Diagnostic {
                    component: "materialization".into(),
                    message: format!(
                        "status=checksummed through={} payload_bytes={} seal={} coverage=unchecked",
                        record.through,
                        record.payload.len(),
                        record.seal
                    ),
                });
            } else if self.header.compactable()
                && self.disk.phase() == disk::Phase::Open
                && let Some(message) = projection::diagnostic(&file, &guard)
            {
                report.push(Diagnostic {
                    component: "projection".into(),
                    message,
                });
            }
        }
        report.extend(stats);
        Ok(report)
    }
}

#[cfg(test)]
#[path = "engine.tests.rs"]
mod tests;
