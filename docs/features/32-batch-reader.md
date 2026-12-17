# Columnar batch reader

[Rust contract](../../src/accelerators.rs) | [Roadmap](../../README.md)

## Design and usage

`ColumnarReader::scan_batches` uses a pinned [snapshot](09-scan.md). The cursor exposes one row count shared by every field. Projection can omit fields from the output while retaining dependencies needed for filtering.

For example, five rows scanned with a two-row cap can produce batches of sizes `[2, 2, 1]`. With projection enabled, requesting only `volume` for `price > 100` still requires evaluating price. Each returned volume must come from the corresponding qualifying row.

`BatchCursor::next_batch` lends data until the next call. Only end of input yields `Ok(None)`. A truncated page produces an error.

## Acceptance checks

- Concatenate the batches and compare with a row scan of the same snapshot.
- Verify empty input, a partial last batch and a concurrent append invisible to the pinned reader.

## Implemented behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.0.0](../stages/1.0.0.md) | Experimental | Iterate over full typed column batches from a synchronous snapshot scan. |
| [1.2.0](../stages/1.2.0.md) | Experimental | Select output columns by field ID and apply a query filter. |

The [default cursor](../../src/engine/scan.rs) lends up to 1,024 rows from a verified, materialized snapshot. Full fixed-width scans keep typed arrays and validity bitmaps, including nullable columns and multiple sort keys. Only inversions require a permutation. Original positions break ties. `Partition::cursor` also reports ignored optimization hints.

For the [streaming cursor](../../src/engine/streaming.rs), call `Partition::prepare_ordered` once per guard. It verifies physical order across batches and frames with NULL first and ties allowed. An inversion returns `ContractMismatch`. Use the default scan to sort such data. A strict fixed-width scan can establish the same proof before sorting. Empty snapshots and schemas with no sort key require no pass. A new guard does not inherit proof from an older one.

`Partition::stream_batches` rejects missing proof with `Unsupported`. The first call to `next_batch` reads a frame with bounded read-ahead. Batches do not cross frames. The cursor borrows aligned little-endian arrays and variable payloads. Misaligned arrays and endian conversions use frame-local storage. Variable offsets are rebased per batch. A read or verification failure terminates the cursor. Subsequent calls return `Corrupt`. Only successful EOF verifies the entire pinned scan. Early exit leaves unread frames unchecked. Use the default cursor when partial results cannot be accepted.

Rust `mpblaze-base` 1.0.0 on the [experimental local profile](../stages/1.0.0.md). See the [running example](../../clients/rust/examples/durable.rs) and [round-trip tests](../../tests/durable.rs).

On the same Rust profile, `mpblaze-base` 1.2.0 supports [selective queries](09-scan.md#implemented-behavior) through `scan_batches` and `cursor`. Both materialize the requested fields in projection order. A filtered query normally returns compacted matches. With [selection vectors](33-selection.md), apply the returned indices to every projected column. `stream_batches` remains limited to full ascending queries. See the [price projection](../../clients/rust/examples/selective.rs) and [batch tests](../../tests/selective/mod.rs).

Verified: Rust cursor and projection paths | Assumptions: cooperative local access | Check before sharing: device and release qualification.
