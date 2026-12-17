# Query condition cache

[Rust contract](../../src/accelerators.rs) | [Roadmap](../../README.md)

## Workflow

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.9.0](../stages/1.9.0.md) | Experimental | Reuse evaluated filter results within an exact snapshot and memory budget. |

A reader can cache a selection or a proven empty result for a fully evaluated range. The cache key includes partition identity, snapshot generation, visible commit boundary, schema and contract hashes, row coverage, the normalized predicate, typed arguments and all dependencies that affect evaluation.

For example, `price > 100` on `[95, 98]` produces an empty selection. A subsequent request for the same range with `price > 96` must evaluate again and select 98. Appending 110 creates a new generation where the old empty result is unusable even for the original predicate.

Cache entries remain in memory. Evict entries to enforce the byte budget and bypass caching for an oversized result. Skip partial, failed or non-deterministic evaluations. Apply [visibility rules](09-scan.md) before caching mutable predicates.

## Acceptance checks

- Repeat a query with different output columns and verify dependency checks before reuse.
- Compare cached and uncached results after eviction, append, update, delete and physical rewrite.

## Implemented behavior

`ScanHint::ConditionCache` retains one complete predicate result on the pinned snapshot. Its BLAKE3 key covers the bound expression and exact ordered candidate positions. Changing the output list or limit does not affect the selection. The entry uses its fixed Rust size plus one byte per candidate for a nonempty result. A negative stores no mask. The smallest requested budget wins. A complete evaluation takes precedence over early termination. See the [implementation](../../src/engine/conditions.rs) and [tests](../../src/engine/conditions.tests.rs).

Rust 1.9.0 experimental. See the [example](../../clients/rust/examples/paths.rs), [usage](../user-guide.md#rank-rows-and-reuse-a-filter) and [tests](../../tests/paths/mod.rs).

Verified: local Rust tests | Assumptions: cooperative local access | Check before sharing: other backends.
