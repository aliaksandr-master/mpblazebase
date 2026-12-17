# Selection vectors

[Rust contract](../../src/accelerators.rs) | [Roadmap](../../README.md)

## Design and usage

The reader evaluates a predicate on the required columns of a [batch](32-batch-reader.md). `ReadBatch::selection` exposes distinct zero-based indices in query order. `None` selects every row. Apply the same indices to each projected column.

For prices `[90, 120, NULL, 110]`, `price > 100` selects zero-based positions `[1, 3]`. Given volumes `[5, 6, 7, 8]`, projecting volume returns `[6, 8]`. A second condition `volume < 8` leaves only position 1.

Positions belong to one batch and snapshot. A reordered or compacted batch requires an explicit mapping before reuse. In replacing mode, mutable predicates must operate on resolved values. An unavailable optimized kernel falls back to scalar evaluation.

## Acceptance checks

- Compare bitmap and offset paths for empty, full, alternating and null-heavy selections.
- Carry a selection across multiple projected columns and verify row alignment after a second filter.

## Implemented behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.2.0](../stages/1.2.0.md) | Experimental | Carry qualifying row positions from an indexed filter into a projected batch. |

Pass `ScanHint::SelectionVector` to `Partition::cursor` or `scan_batches` with a filter. The [indexed path](../../src/engine/scan/select.rs) retains candidate rows in the projected columns up to the query limit on matches. `batch.data.rows` counts candidates. `Some(&[])` means this batch contains no matches. Keep reading until `next_batch()` returns `Ok(None)`. The [cursor](../../src/engine/scan.rs) restarts positions at zero in every batch.

Without this hint the reader compacts matching positions before fetching output columns. The full reference path and queries without predicates return `selection = None` and report an ignored selection hint.

Rust `mpblaze-base` 1.2.0, experimental local profile. Compare the [compacted price example](../../clients/rust/examples/selective.rs) with the [nullable multi-batch selection test](../../tests/selective/mod.rs).

Rust [1.10.0](../stages/1.10.0.md) is experimental. Selection vectors and the condition cache keep the serial path. The parallel cursor returns dense output batches. See the [example](../../clients/rust/examples/parallel.rs) and [file tests](../../tests/parallel/mod.rs).

The [1.12.0 aggregate path](../stages/1.12.0.md) consumes dense batches after filtering. It rejects an unexpected selection mask. See the [example](../../clients/rust/examples/aggregates.rs) and [tests](../../tests/aggregates/mod.rs).

Verified: Rust selection and cursor paths | Assumptions: consume each borrowed batch before advancing | Check before sharing: release qualification.
