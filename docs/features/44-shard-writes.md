# Local hash shards

[Roadmap](../../README.md) · [1.20.0 · Sharded writes](../stages/1.20.0.md) · [Underlying contract](02-partition.md)

## Implemented behavior

**Experimental in 1.20.0**

The [Rust implementation](../../src/engine/table/shards.rs) supports one to 64 pinned daily roots. Only non-null u64 key fields participate in hashing. The day comes from a signed nanosecond timestamp key. Shard v1 takes the first eight bytes of BLAKE3 over the ordered little-endian u64 values, interprets them as a little-endian u64 and reduces modulo root count.

The first 16 digest bytes of the following BLAKE3 input identify each daily table. Concatenate ASCII `MPB2/shards/v1`, the 16 logical table ID bytes, timestamp field ID, hash field count, ordered hash field IDs, root count and zero-based slot. Each number is a little-endian u32. The daily configuration binds the schema. Restore the same layout on reopen. A different field order or number of roots requires data migration.

Only strict ordered append batches are accepted. A batch spans at most one million cells and 64 MiB of encoded jobs admitted for dispatch, subject to daily limits. The caller supplies a positive worker cap. The calling thread participates. A failed thread start runs the lane synchronously. Each shard processes its days serially. A hot shard can limit scaling.

See the [working example](../../clients/rust/examples/shards.rs), [placement vectors and filesystem tests](../../src/engine/table/shards.tests.rs) and [ownership limits](../user-guide.md#shard-a-utc-day).

Route a day by immutable key attributes and publish independent files in parallel. Keep the same file and row order within each route. Validate the whole request and detectable identity collisions before publication. Report each file and ticket separately, including partial failure. Never replay a successful route.

## Example

Split one UTC day by the hash of exchange_id and symbol_id. Submit the same mixed rows with one and four workers.

## Acceptance checks

Compare serial and parallel strict writes on identical roots with equal sync counts. Reopen, check each file, cross midnight and change worker counts. Reject swapped roots and detect skew.

Verified: targeted local tests | Assumptions: compatible local profile | Check before sharing: implementation status.
