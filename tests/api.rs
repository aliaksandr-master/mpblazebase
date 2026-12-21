//! Compile-only witnesses for public contracts.
use mpblaze_base::{
    Key, PartitionId, Result, Ticket,
    accelerators::{
        BatchCursor, Capabilities, Capability, ColumnarBatch, ColumnarReader, ColumnarWriter,
        CompactionControl, CompactionStrategy, FileFactory, FileOptions, IndexedReader,
        InsertOptions, LookupResult, MultiGet, RangeDelete, RangeWriter, ReadBatch, RetryPolicy,
        RewriteBudget, ScanHint, ScanIndexes,
    },
    concurrency::Snapshots,
    query::{Query, Reader},
    write::{Batch, Writer},
};
use std::path::Path;

/// Type checks TTL recovery operations.
pub fn ttl_recovery_contract<T: mpblaze_base::compaction::ttl::recovery::RecoveryControl>(
    control: &T,
    id: PartitionId,
    operation: mpblaze_base::compaction::ttl::recovery::OperationId,
    limit: std::num::NonZeroUsize,
) {
    use mpblaze_base::compaction::ttl::recovery::{DeletionEvent, RestoreReport, RestoreTarget};
    let _: Result<Vec<DeletionEvent>> = control.history(id, Some(operation), limit);
    let _: Result<RestoreReport> = control.restore(id, RestoreTarget::Operation(operation));
    let _: Result<()> = control.release_protection(id, operation);
    let _: Result<()> = control.purge_expired(id);
}

/// Type checks table TTL rule binding.
pub fn ttl_binding_contract<T: mpblaze_base::compaction::ttl::TableRules>(
    binder: &T,
    settings: &mpblaze_base::config::Settings,
    schema: &mpblaze_base::schema::Record,
) {
    let _: Result<Option<Vec<mpblaze_base::compaction::ttl::Rule>>> =
        binder.bind_ttl(settings, schema);
}

/// Type checks snapshot-bound reads.
pub fn reader_contract<'a, T: Reader>(
    reader: &'a T,
    snapshot: &'a T::Guard<'a>,
    query: &mpblaze_base::query::Query,
) {
    let _ = reader.read(snapshot, query);
}
/// Type checks typed batch acceptance.
pub fn writer_contract<T: Writer>(writer: &T, batch: mpblaze_base::write::Batch<T::Operation>) {
    let _ = writer.accept(batch);
}

/// Check key routing and versioned lookups on a newly created partition.
pub fn partition_contract<T: mpblaze_base::query::Table>(table: &T, key: &mpblaze_base::Key) {
    if let Ok(partition) = table.create_partition(key)
        && let Ok(snapshot) = partition.snapshot()
    {
        let _ = partition.get(&snapshot, key);
        let _ = partition.force_sync();
    }
}

/// Check the async barrier without selecting an executor.
pub fn sync_contract<T: mpblaze_base::write::AsyncWriter>(writer: &T) -> T::Barrier<'_> {
    writer.force_sync()
}

/// Check direct file access, synchronous admission, durability and a lending scan.
pub fn file_contract<F: FileFactory>(
    factory: &F,
    path: &Path,
    options: &FileOptions,
    input: Batch<ColumnarBatch<'_>>,
    insert: &InsertOptions,
    query: &Query,
) {
    let _: Result<F::File> = factory.create_file(path, options);
    if let Ok(file) = factory.open_file(path, options) {
        let _ = file.negotiate(&[
            Capability::ColumnarInsert,
            Capability::BatchScan,
            Capability::ForceSync,
            Capability::Uncompressed,
        ]);
        let _: Result<Ticket> = file.insert_columns(input, insert);
        let _ = file.force_sync();
        if let Ok(guard) = file.snapshot()
            && let Ok(mut cursor) = file.scan_batches(&guard, query, &[])
        {
            let _: Result<Option<ReadBatch<'_>>> = cursor.next_batch();
        }
    }
}

/// Check optional snapshot-bound access paths and per-key failures.
pub fn indexed_contract<T: IndexedReader + MultiGet + ColumnarReader>(
    reader: &T,
    guard: &T::Guard<'_>,
    keys: &[Key],
    query: &Query,
    hints: &[ScanHint],
) {
    let _: Result<ScanIndexes> = reader.indexes(guard);
    let _: Result<Vec<LookupResult<T::Row>>> = reader.multi_get(guard, keys);
    let _ = reader.scan_batches(guard, query, hints);
}

/// Check a range tombstone batch uses the writer's ordinary ticket barrier.
pub fn delete_contract<T: RangeWriter>(
    writer: &T,
    deletes: Batch<RangeDelete>,
    retry: &RetryPolicy,
) {
    if let Ok(ticket) = writer.delete_ranges(deletes, retry) {
        let _ = writer.barrier(ticket);
    }
}

/// Check bounded rewrites inherit the compaction control surface.
pub fn rewrite_contract<T: CompactionControl>(
    control: &T,
    id: PartitionId,
    strategy: CompactionStrategy,
    budget: &RewriteBudget,
) {
    let _: Result<()> = control.compact_with(id, strategy, budget);
}
