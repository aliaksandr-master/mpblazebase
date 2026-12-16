# Columnar batch reader

[Rust contract](../../src/accelerators.rs) | [Roadmap](../../README.md)

## Planned behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.0.0](../stages/1.0.0.md) | Planned | Iterate over full typed column batches from a synchronous snapshot scan. |
| [1.2.0](../stages/1.2.0.md) | Planned | Select output columns by field ID and apply a query filter. |

`ColumnarReader::scan_batches` uses a pinned [snapshot](09-scan.md). The cursor reads aligned column slices and exposes one row count shared by every field. The initial reader returns the complete schema and preserves repeated identities. Later projection can omit fields from the output while retaining dependencies needed for filtering.

For example, five rows scanned with a two-row cap can produce batches of sizes `[2, 2, 1]`. With projection enabled, requesting only `volume` for `price > 100` still requires evaluating price. Each returned volume must come from the corresponding qualifying row.

`BatchCursor::next_batch` lends data until the next call. Only end of input yields `Ok(None)`. A truncated page produces an error.

## Acceptance checks

- Concatenate the batches and compare with a row scan of the same snapshot.
- Verify empty input, a partial last batch and a concurrent append invisible to the pinned reader.

## Implemented behavior

None yet.

Verified: design scope only | Assumptions: proposed behavior | Check before sharing: implementation status.
