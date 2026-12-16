# Selection vectors

[Rust contract](../../src/accelerators.rs) | [Roadmap](../../README.md)

## Planned behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.2.0](../stages/1.2.0.md) | Planned | Carry qualifying row positions from predicate evaluation to payload decoding. |

The reader evaluates a predicate on the required columns of a [batch](32-batch-reader.md). Internally it can use a bitmap. `ReadBatch::selection` exposes distinct zero-based indices in query order. `None` selects every row. Further predicates intersect that selection using the same row numbering. Payload decoding gathers only the surviving values where the encoding permits it.

For prices `[90, 120, NULL, 110]`, `price > 100` selects zero-based positions `[1, 3]`. Given volumes `[5, 6, 7, 8]`, projecting volume returns `[6, 8]`. A second condition `volume < 8` leaves only position 1.

Positions belong to one batch and snapshot. A reordered or compacted batch requires an explicit mapping before reuse. In replacing mode, mutable predicates must operate on resolved values. An unavailable optimized kernel falls back to scalar evaluation.

## Acceptance checks

- Compare bitmap and offset paths for empty, full, alternating and null-heavy selections.
- Carry a selection across multiple projected columns and verify row alignment after a second filter.

## Implemented behavior

None yet.

Verified: design scope only | Assumptions: proposed behavior | Check before sharing: implementation status.
