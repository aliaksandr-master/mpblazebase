# Parallel scans

[Rust contract](../../src/accelerators.rs) | [Roadmap](../../README.md)

For the local sharded profile see [1.21.0 · route pruning and ordered merge](45-shard-reads.md).

## Design and usage

A coordinator pins one snapshot and assigns disjoint output ranges to workers. Every worker reads all contributors needed for its range, including overlapping runs. Append-only scans return each original row exactly once even when several rows share a key. In replacing mode, if a key has versions in multiple tasks, a common resolution step must establish its winner before filtering mutable fields. A serial plan remains available when safe boundaries are unavailable.

Suppose one worker produces times `[2, 8]` and another produces `[1, 7]`. An ascending query with limit three returns `[1, 2, 7]`, independent of completion order. The coordinator uses the full comparator and applies the global limit after merging.

The worker cap bounds concurrency. Bounded result queues prevent a slow consumer from accumulating unlimited batches. A worker failure terminates the scan with an error. Cancellation releases outstanding work and [snapshot guards](07-concurrency.md) once active reads finish.

## Acceptance checks

- Split two distinct append-only records with the same key between workers. Both must survive once.
- Vary worker counts and completion order and compare output with the serial plan.
- Exercise overlapping replacements, a worker error and early cursor destruction under queue pressure.

## Implemented behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.10.0](../stages/1.10.0.md) | Experimental | Divide a pinned scan among bounded workers and merge results in query order. |

Rust [1.10.0](../stages/1.10.0.md) is experimental. The coordinator resolves visibility and order before dividing the pinned candidate list. Up to eight threads process fixed-width data. Each has one outstanding job. Results arrive in query order under one limit. Cancel or drop joins the readers and releases their pins. See the [example](../../clients/rust/examples/parallel.rs) and [file tests](../../tests/parallel/mod.rs).

Verified: local Rust tests | Assumptions: cooperative local access | Check before sharing: target hardware.
