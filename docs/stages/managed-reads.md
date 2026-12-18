# Managed reads and local file performance

[Roadmap](../../README.md#release-stages) · [Comparison protocol](../performance-plan.md#comparison-protocol) · [Compatibility](../compatibility.md)

This development batch adds opt-in Rust methods. [Use a single pool](../user-guide.md#share-a-memory-budget) for managed cursors, named aggregate views, tuned queues and shard work. See the [experiment](../performance-plan.md#local-comparison) and [independent process example](../../tests/published.rs). No new file revision or client operation is required.

## Batch acceptance

| Path | Acceptance condition |
| --- | --- |
| [Shared admission](../features/56-managed-reads.md) | Concurrent cursors and shard queries share a fail-fast byte limit. Report peak charges separately from RSS. |
| [Page cache](../features/56-managed-reads.md) | Evict under pressure and isolate file generations. Verify integrity on use. |
| [Sort and OHLCV](../features/45-shard-reads.md) | Bound working storage and preserve global pagination, ties and nulls. |
| [External runs](../features/46-shard-aggregates.md) | Bound temporary space and descriptors. Clean up after cancellation, corruption and failed writes. |
| [Independent readers](../features/07-concurrency.md) | A second process can open a consistent published snapshot while the original writer remains active. |
| [Sealed mappings](../features/03-storage.md) | Require safe ownership and truncation exclusion before enabling mappings. Keep positioned reads available. |
| [Read ahead](../features/41-prefetch.md) | Measure sequential runs and scattered access with and without lookahead. |
| [Comparison](../performance-plan.md) | Check identical input and results on the published core, candidate and SQLite. Separate acknowledgement, open, first and repeated reads, sort and candles. |

The [client transport decision](../features/55-local-transport.md) is independent of the file access mode.
