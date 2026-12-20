# Parallel partial aggregates

[Roadmap](../../README.md) · [1.21.0 · Shard aggregates](../stages/1.21.0.md#shard-ohlcv) · [Underlying contract](16-aggregates.md)

## Implemented behavior

**Experimental in 1.21.0**

The [Rust reduction](../../src/engine/table/shards/read/totals.rs) returns one candle over the [selected files](45-shard-reads.md). It accepts integer and decimal field IDs. Unknown IDs return `InvalidSchema` and unsupported types return `Unsupported` even on empty input. Each output uses the corresponding input scale. Values must fit i128.

Rows and non-null prices are counted independently. Null prices contribute no extrema or endpoints. A non-null volume contributes even if price is null. All-null inputs yield absent values and zero non-null price count. Each worker tracks the smallest and largest complete position for open and close, including the direction, route and ordinal. High and low use price alone. The [exact sum](../../src/engine/reduction.rs) merges positive and negative magnitudes separately. Overflow of either u128 magnitude or of the final signed result returns `OutOfSpace`.

Without pagination, each present candidate contributes one partial, including empty matches. No result rows cross the merge. `partial_bytes` counts the inline states, including their order keys and vector headers, and their used sum payloads. It excludes spare capacity and allocator overhead. With any limit or a nonzero offset, first execute the ordered read, then fold exactly that page. `ordered_fallback` identifies this case. No partials are transferred on that path.

The [append-only layout](44-shard-writes.md) excludes corrections and tombstones. A different file profile fails validation. Mutable single-file queries retain the [existing visibility rules](16-aggregates.md).

## Example

Compute volume and OHLC for a symbol over multiple days with equal timestamps in two routes.

## Acceptance checks

Compare with serial aggregation under worker permutations, nulls, skew, ties and cancellation. Require profile rejection for versioned data. Measure rows and partial-state bytes crossing the merge.

Verified: local Rust tests | Assumptions: compatible local profile | Check before sharing: implementation status.

## Bounded candles

**Experimental in Rust [1.22.0](../stages/managed-reads.md)**

For fixed-width files, `ShardedTable::ohlcv_bounded` accepts the same [work limits](45-shard-reads.md#bounded-shard-pages) as `read_bounded`. Without pagination the [reducer](../../src/engine/table/shards/read/totals.rs) admits the largest active file estimates and all partials before dispatch. With pagination it folds the globally ordered page directly, including when runs spill. A cancelled operation returns no candle. The [comparison tests](../../src/engine/table/shards/read/bounded.tests.rs) include negative times, nulls and repeated positions across days.
