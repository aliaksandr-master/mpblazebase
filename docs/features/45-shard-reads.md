# Shard pruning and merge

[Roadmap](../../README.md) · [1.21.0 · Parallel shard queries](../stages/1.21.0.md) · [Underlying contract](39-parallel.md)

## Implemented behavior

**Experimental in 1.21.0**

The [planner and reader](../../src/engine/table/shards/read.rs) accept a nonempty list of distinct UTC dates and exact equality on any subset of the hash fields. A complete tuple uses the same slot computation as [sharded writes](44-shard-writes.md), irrespective of predicate order. A partial tuple searches every slot on each day. The reader always checks each predicate. This is necessary even after pruning because different keys can hash to the same slot.

Open existing candidates through the pinned roots in read-only mode. An absent path contributes no rows. No file inventory is persisted, so the owner must check for lost files separately. The reader verifies identity, page integrity and day and hash placement for each visited row, including rows outside the requested page. Direct writes through other APIs are unsupported. No check on selected routes can discover a misplaced row in a pruned file.

Each file supplies a pinned committed prefix. A global commit point is not implied. The workers read physical batches, keep at most the offset-plus-limit prefix after local selection and sort it by timestamp, ascending route and physical ordinal. Only the time direction reverses. The [heap merge](../../src/engine/table/shards/read/merge.rs) moves rows into the requested page. A zero limit still verifies all selected files. No output escapes before success.

## Limits and cancellation

One call admits up to 64 candidate paths, one million input cells and 64 MiB of encoded payloads across all files. `max_files` includes absent candidates. Each active file also needs directory and file descriptors. File descriptors used by the roots themselves are separate. At most eight lanes, including the caller, share the files without nested scan pools. The query can lower these caps.

The admission estimate charges four times the encoded input, two cell slots per input cell and twice the combined size of a positioned row and a result row per input row. `max_work_bytes` caps this estimate at 512 MiB by default. Local selection can hold all matches before trimming. Fixed metadata, thread stacks and allocator overhead are outside the estimate. Budget failures return `Backpressure`.

Set `query.cancelled.store(true, Ordering::Relaxed)` from another thread using a clone. Cancellation is checked between files, batches, groups of 256 rows and at completion. It cannot interrupt a blocking OS call or an in-progress local sort. The caller gets `Error::Io` with kind `Interrupted` after workers finish. Pins release even on failure. Start a fresh query for the next operation.

## Example

Filter a day by a complete exchange and symbol pair, then repeat with just the exchange and a limit.

## Acceptance checks

Compare against a full serial merge with ties, empty shards, skew and pagination. Cancel during merge and verify all pins release. Account for nested scan workers under one CPU, memory and open-file budget.

Verified: local Rust tests | Assumptions: compatible local profile | Check before sharing: implementation status.

## Bounded shard pages

**Experimental in Rust [1.22.0](../stages/managed-reads.md)**

`ShardedTable::read_bounded` is an opt-in [fixed-width reader](../../src/engine/table/shards/read/bounded.rs). Supply a [shared budget](56-managed-reads.md), sort capacity in bytes, optional private local directory and temporary byte quota in `ShardWork`. One lane visits all selected files. Their snapshots remain pinned. File, input and cell caps still apply. The requested page is reserved before sorting and belongs to the caller on return. A full returned vector still needs memory for all matches.

When the buffer fits twice the requested prefix, periodic selection discards rows that cannot enter that prefix. Otherwise a full run requires [external sorting](../../src/engine/table/shards/read/spill.rs). No directory means `Backpressure`. The two-file merge checks the combined logical disk quota before each flush. Quota exhaustion returns `OutOfSpace`. OS failures propagate as I/O errors. Each record carries its complete ordered position and a checksum bound to its slot. Pairwise merges use two input windows and one output window of 32 KiB each. Temporary files are opened exclusively and unlinked before any row is written. Closing the descriptors reclaims them on success, error, cancellation or process exit. A crash or failed unlink during creation can leave an empty file. No scratch data participates in recovery.

See [page comparisons](../../src/engine/table/shards/read/bounded.tests.rs) and [failure injection](../../src/engine/table/shards/read/spill.tests.rs). These cover both directions, ties, global offsets, memory denial, cancellation, corrupted records and an injected disk-full error during a real file merge.
