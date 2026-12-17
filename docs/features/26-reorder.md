# Out-of-order buffering

[Rust contract](../../src/accelerators.rs) | [Roadmap](../../README.md)

## Design and usage

Only `IngestOrder::General` allows a `ReorderWindow`. The writer preserves operation order within each batch and tracks original positions while sorting rows. Only independent requests admitted for unordered processing can change their relative publication order. A byte limit, a row limit or a deadline triggers a flush.

Suppose an ascending time run ends at 12 and a batch arrives with times `[14, 9, 13]`. A flush can emit `[9, 13, 14]` into an overlapping run. An ordered scan then merges the late row with the earlier run. The writer never edits the previous run in place.

On overflow, write late runs or apply backpressure. A [forced sync](06-write.md) captures outstanding tickets and drains the covered prefix even if the buffer is below its normal flush threshold. A cancelled wait leaves accepted rows under writer ownership.

## Acceptance checks

- Compare merged output with a stable reference sort across several flushes.
- Hold one early ticket pending and verify that a later completion cannot satisfy the captured barrier.

## Implemented behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.4.0](../stages/1.4.0.md) | Experimental | Collect late rows in a bounded buffer and flush sorted runs into the partition. |

Enable `QueueOptions::reorder` on a schema with a sort key. The publisher stably sorts each bounded group and records original operation positions. Column submissions must request the same window. `late_rows` counts rows below the running high key in publication order before each group's sort.

Rust `mpblaze-base` 1.4.0 on the experimental local profile. See the [example](../../clients/rust/examples/ingestion.rs), [tests](../../tests/ingestion/mod.rs) and [operating limits](../user-guide.md#share-a-buffered-owner).

Verified: local Rust tests | Assumptions: cooperative local access | Check before sharing: device qualification.
