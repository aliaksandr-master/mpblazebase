# Borrowed and owned columns

[Roadmap](../../README.md) · [Development stage](../stages/1.21.0.md) · [Performance plan](../performance-plan.md#experimental-paths-in-1210) · [Column inserts](22-columnar-insert.md)

## Implemented behavior

Experimental in the 1.21.0 development tree for [ordered append-only Trade cursors](49-stream-pages.md). Read only IDs and nullable prices with [Python](../../clients/python/README.md#ordered-streaming-on-the-development-worker) `db.column_batches(1024, timestamps=False)` or [Node.js](../../clients/nodejs/README.md#ordered-streaming-on-the-development-worker) `db.columnBatches(1024, false)`. The default includes signed nanosecond timestamps. No NumPy or Arrow dependency is required.

The [Rust reader](../../src/engine/data/stream.rs) lends aligned native values and converts incompatible layouts in frame-local storage. The [bridge](../../src/engine/host/columns.rs) stages the selected columns in bounded arrays, normalizes null prices and rebases the validity bits. It writes one owned reply using native slice bytes on little-endian hosts. Projection reduces reply size. Storage verification still covers the full frame.

## Wire layout

A page begins with a 24-byte little-endian header. Offsets below start at the beginning of the response payload, excluding the MPR2 envelope. The header contains a u64 continuation token, u32 count `n`, u32 row width `w` and u64 worker processing time in nanoseconds. Width is 24 without timestamps and 32 with them. A zero token ends the stream. Empty results produce no client batches.

| Offset | Column | Representation |
| --- | --- | --- |
| 24 | IDs | n unsigned 64-bit integers |
| 24 + 8n | Price coefficients | n signed 128-bit integers at scale 4 |
| 24 + 24n | Timestamps, when requested | n signed 64-bit integers |
| 24 + wn | Validity | ceil(n / 8) bytes, low bit first, one for a present price |

The [Python codec](../../clients/python/mpblaze/_wire.py) returns read-only memoryviews. The [Node.js codec](../../clients/nodejs/src/codec.mjs) returns BigUint64Array, BigInt64Array and Buffer views. Aligned little-endian arrays point directly into the reply. The conversion fallback owns a bounded native array. Raw coefficients always use little-endian order. Call `price(i)` to decode one value. A null has a clear bit and zero coefficient. Zero with a set bit is a numeric zero.

Every view retains its storage across advances, GC and shutdown. Treat Node views as read-only. Mutating a reply changes its aliases. No reply shares writable storage with another page. The continuation token is private to the iterator. This profile has no per-row mutation tokens. Mutable point lookups continue to return complete revision tokens through the [existing API](43-client-multiget.md).

## Acceptance checks

[Python tests](../../clients/python/test_client.py), [Node codec checks](../../clients/nodejs/codec.test.mjs) and [Node integration tests](../../clients/nodejs/index.test.mjs) cover unsigned and signed boundaries, nulls, repeated IDs, bitmap tails, invalid lengths, malformed continuations, unaligned reads, Python strides and post-close ownership. [Measurements](55-local-transport.md) include retained bytes, copy accounting and throughput.

Verified: append-only Trade adapters and worker | Assumptions: fixed-width columns | Check before sharing: release qualification and native big-endian coverage.
