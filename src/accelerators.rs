//! Synchronous single-file access and additive extensions for the 1.x core.
//! Unavailable operations return [`crate::Error::Unsupported`].
//! Optimizers may ignore hints only if the logical result, ordering, limits,
//! visibility, integrity checks and durability guarantees remain unchanged.

use super::{
    CommitSeq, Key, PartitionId, Result, Ticket,
    commit::SyncPolicy,
    compaction,
    layout::Block,
    mutation::Range,
    query::{OpenPartition, Query, Reader, Versioned},
    schema::{FieldId, Record, SortKey},
    storage::Profile,
    write::{Batch, Writer},
};
use std::{
    num::{NonZeroU32, NonZeroUsize},
    path::Path,
    time::Duration,
};

/// Support is scoped to the current file, schema, mode and storage profile.
#[non_exhaustive]
#[derive(PartialEq, Eq, Debug)]
pub enum Capability {
    AppendOnly,
    Versioned,
    Sealed,
    ConditionalMutations,
    ColumnarInsert,
    BatchScan,
    ForceSync,
    Uncompressed,
    Presorted,
    OrderedAppend,
    LateRuns,
    RetryDeduplication,
    AdaptiveGranularity,
    SparseSerialization,
    AdaptiveCodec,
    WriteAmplificationLimit,
    RangeDelete,
    SelectionVector,
    PageOffsetIndex,
    LightweightProjection,
    PointGet,
    MultiGet,
    ConditionCache,
    TopN,
    ParallelScan,
    CompressedExecution,
    Prefetch,
    VerticalCompaction,
}

/// Persistent feature identifiers are independent of Rust enum discriminants.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FeatureRequirement {
    pub id: u32,
    pub version: u16,
}

/// Required decoding and mutation features travel with every published root.
/// Unknown optional fields are skippable on read and must survive a rewrite.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileProfile {
    pub format_major: u16,
    pub format_minor: u16,
    pub required_readers: Vec<FeatureRequirement>,
    pub required_writers: Vec<FeatureRequirement>,
    pub optional: Vec<FeatureRequirement>,
}

/// Discovery does not grant permission to skip validation at use time.
pub trait Capabilities {
    /// # Errors
    /// Rejects inconsistent or unsupported required format metadata.
    fn file_profile(&self) -> Result<FileProfile>;

    /// Return all supported capabilities, including available optimizations.
    ///
    /// # Errors
    /// Rejects any missing required capability before admitting work.
    fn negotiate(&self, required: &[Capability]) -> Result<Vec<Capability>>;
}

/// Append-only scans retain duplicates. Point reads require `PointGet`
/// and report a conflict when the key is ambiguous.
pub enum FileMode {
    /// Keep every submitted row, including repeated keys.
    AppendOnly,
    /// Keep the greatest (revision, commit sequence, operation index) per key.
    /// Requires a nonempty identity and a separate non-null u64 revision field.
    Versioned,
}

/// An explicit raw profile forbids compression even when hints are supplied.
pub enum Compression {
    Uncompressed,
    SchemaCodecs,
}

/// File identity and required policy, checked on both creation and reopen.
pub struct FileOptions {
    pub table_id: [u8; 16],
    pub partition: PartitionId,
    pub schema: Record,
    pub mode: FileMode,
    pub storage: Profile,
    pub sync: SyncPolicy,
    pub compression: Compression,
    /// A pinned compatibility floor. Reopen preserves the stored profile.
    pub profile: FileProfile,
}

/// Access one writable partition by exact path without a router or table root.
/// The returned file inherits [`Writer::force_sync`] for all accepted batches.
pub trait FileFactory {
    type File: OpenPartition + ColumnarReader + ColumnarWriter + Capabilities;

    /// # Errors
    /// Rejects existing paths, unsupported settings and failed initialization.
    fn create_file(&self, path: &Path, options: &FileOptions) -> Result<Self::File>;

    /// # Errors
    /// Rejects missing files, incompatible identities or contracts, failed
    /// recovery, sealed files and conflicting ownership.
    fn open_file(&self, path: &Path, options: &FileOptions) -> Result<Self::File>;
}

/// Native physical arrays. The field descriptor supplies the logical type,
/// including decimal scale and timestamp unit. Offsets start at zero, never
/// decrease and end at the data length. UTF-8 boundaries must be valid.
#[non_exhaustive]
pub enum Values<'a> {
    Bool(&'a [bool]),
    I8(&'a [i8]),
    I16(&'a [i16]),
    I32(&'a [i32]),
    I64(&'a [i64]),
    I128(&'a [i128]),
    U8(&'a [u8]),
    U16(&'a [u16]),
    U32(&'a [u32]),
    U64(&'a [u64]),
    U128(&'a [u128]),
    F32(&'a [f32]),
    F64(&'a [f64]),
    Binary { offsets: &'a [u64], data: &'a [u8] },
    Utf8 { offsets: &'a [u64], data: &'a str },
}

/// One physical value per row. A missing bitmap means all rows are valid.
pub struct Column<'a> {
    pub field: FieldId,
    pub values: Values<'a>,
    /// One low-bit-first validity bit per row. Zero denotes NULL.
    pub validity: Option<&'a [u8]>,
}

/// Unique field IDs, equal array lengths and exactly rows + 1 variable offsets.
pub struct ColumnarBatch<'a> {
    pub rows: usize,
    pub columns: Vec<Column<'a>>,
}

/// Checked against the physical sort key across all fragments in the batch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IngestOrder {
    General,
    Presorted,
    /// Also validate the boundary against the preceding admitted tail.
    OrderedAppend,
}

/// Bound physical reordering. Overflow goes to late runs without dropping
/// rows or changing logical versions, ticket barriers or operation indices.
pub struct ReorderWindow {
    pub max_rows: NonZeroUsize,
    pub max_bytes: NonZeroUsize,
    pub delay_limit: Duration,
}

/// An identified batch must persist identity and payload fingerprint atomically.
pub enum RetryPolicy {
    /// Reject supplied retry IDs.
    Disabled,
    /// Require a retry ID and reject a different payload under the same ID.
    Deduplicate { retention: Duration },
}

/// Encoding preferences. Every chosen decoder becomes required for that page.
#[non_exhaustive]
pub enum LayoutHint {
    AdaptiveGranularity {
        max_rows: NonZeroUsize,
        target_bytes: NonZeroUsize,
    },
    SparseSerialization {
        field: FieldId,
    },
    AdaptiveCodec {
        field: FieldId,
        candidates: Vec<String>,
    },
    PageOffsetIndex,
    LightweightProjection {
        name: String,
        order: Vec<SortKey>,
    },
}

/// Only general input may use the bounded reorder window.
pub struct InsertOptions {
    pub order: IngestOrder,
    pub reorder: Option<ReorderWindow>,
    pub retry: RetryPolicy,
    pub layout: Vec<LayoutHint>,
}

/// Column fragments form one partition batch in flattened input order.
pub trait ColumnarWriter: Writer {
    /// Copy or otherwise secure all borrowed buffers before returning a ticket.
    /// The schema identifies keys and revisions in the input columns.
    ///
    /// # Errors
    /// Rejects invalid arrays, unsupported policies, retry conflicts, order
    /// violations (`ContractMismatch`) and ordinary admission failures.
    fn insert_columns(
        &self,
        batch: Batch<ColumnarBatch<'_>>,
        options: &InsertOptions,
    ) -> Result<Ticket>;
}

/// A half-open tombstone competes with each covered key by the full
/// [`crate::mutation::Version`], including its original operation index.
pub struct RangeDelete {
    pub range: Range,
    pub revision: u64,
}

/// Versioned partitions only. Barriers and ticket status are shared with PUT.
pub trait RangeWriter: Writer {
    /// # Errors
    /// Rejects invalid or cross-partition ranges and failed admission.
    fn delete_ranges(&self, batch: Batch<RangeDelete>, retry: &RetryPolicy) -> Result<Ticket>;
}

/// Every row reference is local to this exact verified snapshot.
pub struct IndexScope {
    pub table_id: [u8; 16],
    pub partition: PartitionId,
    pub generation: u64,
    pub visible_through: CommitSeq,
    pub contract_hash: Vec<u8>,
    pub schema_hash: Vec<u8>,
}

/// Page location in a single run, validated before pruning or seeking.
#[derive(Clone)]
pub struct PageOffset {
    pub run: u64,
    pub field: FieldId,
    pub first_row: u64,
    pub rows: NonZeroU32,
    pub block: Block,
}

/// Alternate sort keys map to base (run, row) references in the same generation.
pub struct LightweightProjection {
    pub name: String,
    pub order: Vec<SortKey>,
    pub row_references: Block,
}

/// Optional access paths. Unverified or stale entries cannot exclude rows.
pub struct ScanIndexes {
    pub scope: IndexScope,
    pub pages: Vec<PageOffset>,
    pub projections: Vec<LightweightProjection>,
}

/// Optional planning metadata for a pinned snapshot.
pub trait IndexedReader: Reader {
    /// # Errors
    /// Reports invalid snapshots or unreadable required metadata.
    fn indexes(&self, snapshot: &Self::Guard<'_>) -> Result<ScanIndexes>;
}

/// Execution preferences for the existing query, including its order and limit.
#[non_exhaustive]
#[derive(Debug)]
pub enum ScanHint {
    SelectionVector,
    PageOffsetIndex,
    LightweightProjection {
        name: String,
    },
    /// Bind normalized predicate, parameters and dependencies to the index
    /// scope. Any generation change invalidates reuse on the new snapshot.
    ConditionCache {
        max_bytes: NonZeroUsize,
    },
    /// Optimize an ordered query with a limit after winner resolution.
    TopN,
    Parallel {
        max_workers: NonZeroUsize,
    },
    CompressedExecution,
    Prefetch {
        max_bytes: NonZeroUsize,
    },
}

/// Borrowed output in logical query order. Without a selection all rows match.
pub struct ReadBatch<'a> {
    pub data: ColumnarBatch<'a>,
    /// Distinct zero-based physical row indices strictly below data.rows.
    pub selection: Option<&'a [u32]>,
}

/// Synchronous lending cursor. Output borrows the cursor until the next call.
pub trait BatchCursor {
    /// # Errors
    /// Reports read, integrity or decoding failures. Only EOF yields `Ok(None)`.
    fn next_batch(&mut self) -> Result<Option<ReadBatch<'_>>>;
}

/// Keep the reader and guard borrowed throughout the scan.
pub trait ColumnarReader: Reader {
    type Cursor<'a>: BatchCursor + 'a
    where
        Self: 'a;

    /// # Errors
    /// Rejects foreign snapshots, invalid queries and unsupported required types.
    fn scan_batches<'a>(
        &'a self,
        snapshot: &'a Self::Guard<'_>,
        query: &Query,
        hints: &[ScanHint],
    ) -> Result<Self::Cursor<'a>>;
}

/// Missing keys yield `Ok(None)`. Ambiguous append-only keys yield `Err(Conflict)`.
pub type LookupResult<T> = Result<Option<Versioned<T>>>;

/// One result per input key, retaining duplicates, order and missing entries.
pub trait MultiGet: Reader {
    /// # Errors
    /// Rejects foreign snapshots or unsupported lookups. Individual key
    /// failures occupy their own result slots.
    fn multi_get(
        &self,
        snapshot: &Self::Guard<'_>,
        keys: &[Key],
    ) -> Result<Vec<LookupResult<Self::Row>>>;
}

/// Hard limits on a rewrite job. Amplification is physical output bytes per
/// live logical input byte in thousandths, with a separate absolute byte cap.
pub struct RewriteBudget {
    pub max_output_bytes: NonZeroUsize,
    pub max_amplification_milli: NonZeroU32,
}

/// Vertical passes reuse one winner permutation across all column groups.
#[derive(Clone, Copy)]
pub enum CompactionStrategy {
    Automatic,
    Vertical { fields_per_pass: NonZeroUsize },
}

/// All passes publish atomically after revalidating the pinned inputs.
pub trait CompactionControl: compaction::Control {
    /// # Errors
    /// Rejects unsupported strategies, exceeded budgets, stale inputs and
    /// failed publication without partially replacing the source runs.
    fn compact_with(
        &self,
        id: PartitionId,
        strategy: CompactionStrategy,
        budget: &RewriteBudget,
    ) -> Result<()>;
}
