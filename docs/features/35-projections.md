# Lightweight projections

[Rust contract](../../src/accelerators.rs) | [Roadmap](../../README.md)

## Workflow

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.9.0](../stages/1.9.0.md) | Experimental | Use an alternate sort order to locate matching rows in the base columns. |

A named projection stores alternate sort keys and references to base rows inside the same partition file. Each reference identifies a run and row in a particular generation. The [scan planner](09-scan.md) checks the source snapshot, contract, column types and coverage before using those references.

For example, base rows ordered by time carry venues `[B, A, B]`. A venue projection can locate the two B rows through references to positions 0 and 2. A descending time query must return position 2 first, even when the projection lists position 0 first.

The planner resolves mutations and restores the requested order before applying a limit. A missing, incomplete or stale projection falls back to the base scan. A rewrite must rebuild affected references or retire them with their original generation.

## Acceptance checks

- Compare projected and ordinary scans for repeated keys, ties and a partial final page.
- Pin a snapshot, compact the partition and verify that new readers never follow obsolete row references.

## Implemented behavior

Call `Partition::build_projection` on a current strict MPC1 writer to publish one optional MPP1 record. Select it by name with an identical `Order::By`. An explicit index name takes precedence over a hint. Verification checks the exact physical epoch, chain, visible permutation, complete ordering and projected values. Stored keys alone never establish correctness. See the [format](../stages/1.9.0.md#projection-format), [implementation](../../src/engine/projection.rs) and [failure tests](../../src/engine/projection/failures.tests.rs).

Rust 1.9.0 experimental. See the [example](../../clients/rust/examples/paths.rs), [usage](../user-guide.md#rank-rows-and-reuse-a-filter) and [tests](../../tests/paths/mod.rs).

Verified: local Rust tests | Assumptions: cooperative local access | Check before sharing: other backends.
