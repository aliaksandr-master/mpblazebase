# 1.22.0 · Managed reads and local file performance

**Experimental** · [Roadmap](../../README.md#release-stages) · [Previous 1.21.0](1.21.0.md) · [Comparison protocol](../performance-plan.md#comparison-protocol) · [Compatibility](../compatibility.md)

Version 1.22.0 adds opt-in Rust methods. [Use a single pool](../user-guide.md#share-a-memory-budget) for managed cursors, named aggregate views, tuned queues and shard work. See the [experiment](../performance-plan.md#local-comparison) and [independent process example](../../tests/published.rs). No new file revision or client operation is required.

## Batch acceptance

| Path | Acceptance condition |
| --- | --- |
| [Shared admission](../features/56-managed-reads.md) | Concurrent cursors and shard queries share a fail-fast byte limit. Report peak charges separately from RSS. |
| [Page cache](../features/56-managed-reads.md) | Evict under pressure and isolate file generations. Verify integrity on use. |
| [Sort](../features/45-shard-reads.md#bounded-shard-pages) and [OHLCV](../features/46-shard-aggregates.md#bounded-candles) | Bound working storage and preserve global pagination, ties and nulls. |
| [External runs](../features/45-shard-reads.md#bounded-shard-pages) | Bound temporary space and descriptors. Clean up after cancellation, corruption and failed writes. |
| [Independent readers](../features/07-concurrency.md#publish-an-independent-snapshot) | A second process can open a consistent published snapshot while the original writer remains active. |
| [Read ahead](../features/41-prefetch.md#scattered-reads) | Measure sequential runs and scattered access with and without lookahead. |
| [Comparison](../performance-plan.md#local-comparison) | Check identical input and results on the published core, candidate and SQLite. Separate acknowledgement, open, first and repeated reads, sort and candles. |

## Compatibility and limits

The pool limits estimated reservations within one process. It cannot cap RSS. Bounded ordering and candles require fixed-width shards. [Publishing a snapshot](../user-guide.md#publish-a-file-for-another-process) copies a single strict append-only file and pauses the writer during the copy.

[Sealed files](../features/03-storage.md) still use checked positioned reads. Explicit `Mmap` requests return `Unsupported`. [Client transport](../features/55-local-transport.md) still uses pipes. Shared memory remains deferred.
