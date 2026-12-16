# Lightweight projections

[Rust contract](../../src/accelerators.rs) | [Roadmap](../../README.md)

## Planned behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.9.0](../stages/1.9.0.md) | Planned | Use an alternate sort order to locate matching rows in the base columns. |

A named projection stores alternate sort keys and references to base rows inside the same partition file. Each reference identifies a run and row in a particular generation. The [scan planner](09-scan.md) checks the source snapshot, contract, column types and coverage before using those references.

For example, base rows ordered by time carry venues `[B, A, B]`. A venue projection can locate the two B rows through references to positions 0 and 2. A descending time query must return position 2 first, even when the projection lists position 0 first.

The planner resolves mutations and restores the requested order before applying a limit. A missing, incomplete or stale projection falls back to the base scan. A rewrite must rebuild affected references or retire them with their original generation.

## Acceptance checks

- Compare projected and ordinary scans for repeated keys, ties and a partial final page.
- Pin a snapshot, compact the partition and verify that new readers never follow obsolete row references.

## Implemented behavior

None yet.

Verified: design scope only | Assumptions: proposed behavior | Check before sharing: implementation status.
