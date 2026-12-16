# Query condition cache

[Rust contract](../../src/accelerators.rs) | [Roadmap](../../README.md)

## Planned behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.9.0](../stages/1.9.0.md) | Planned | Reuse evaluated filter results within an exact snapshot and memory budget. |

A reader can cache a selection or a proven empty result for a fully evaluated range. The cache key includes partition identity, snapshot generation, visible commit boundary, schema and contract hashes, row coverage, the normalized predicate, typed arguments and all dependencies that affect evaluation.

For example, `price > 100` on `[95, 98]` produces an empty selection. A subsequent request for the same range with `price > 96` must evaluate again and select 98. Appending 110 creates a new generation where the old empty result is unusable even for the original predicate.

Cache entries remain in memory. Evict entries to enforce the byte budget and bypass caching for an oversized result. Skip partial, failed or non-deterministic evaluations. Apply [visibility rules](09-scan.md) before caching mutable predicates.

## Acceptance checks

- Repeat a query with different output columns and verify dependency checks before reuse.
- Compare cached and uncached results after eviction, append, update, delete and physical rewrite.

## Implemented behavior

None yet.

Verified: design scope only | Assumptions: proposed behavior | Check before sharing: implementation status.
