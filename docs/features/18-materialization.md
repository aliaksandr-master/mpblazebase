# Materialized results

[Rust contract](../../src/materialization.rs) | [Roadmap](../../README.md)

## Design and usage

### Decide when to materialize

Views may target `none`, `on_seal` or `on_compaction`. Incremental materialization is deferred. Materialized data stores mergeable aggregate states and records the source snapshot, contract and coverage watermark.

Choose `OnCompaction` for a per-minute [aggregate](16-aggregates.md). Let the first minute sum to 7 and the next to 11 through commit 20. Use `progress` to inspect the recorded boundary. At commit 21, append volume 3 to the first minute. A snapshot through 20 still returns `(7, 11)`. A current query must return `(10, 11)` even before another refresh.

### Validate each contribution

A result is usable only when its coverage and freshness satisfy the query. A later append or mutation invalidates affected ranges, even if they were previously compacted. The planner falls back to source data or combines proven valid states with remaining rows. It must not silently return a stale result as current.

Reuse the second minute only if it is independently covered. Recompute the first from visible rows when an exact disjoint merge cannot be proven. A failed `refresh(view, through)` must leave the previous coverage intact. A progress value alone cannot establish that every group is fresh.

A later incremental mode requires a contribution ledger or sufficient before-images and a reversible aggregate. Replace the old contribution before applying a corrected row. If either contribution is unavailable, invalidate and recompute. Bind stored states to the grouping expression, parameter values, function version and source ranges. A state built for one parameter set cannot answer another without a proof of equivalence.

The `Incremental` policy is reserved. Until supported, an explicit request returns `Unsupported`.

## Acceptance checks

- Compare disabled, on-seal and on-compaction results with full scans at the same snapshot.
- Repeat the example after replacing a trade and deleting the minimum. Verify that neither an old contribution nor a duplicate survives.
- Change a bucket interval or function version. Reject the old state and verify that a failed refresh cannot advance progress.

## Implemented behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.14.0](../stages/1.14.0.md) | Experimental | Refresh aggregate states on seal or compaction and verify coverage at query time. |

The [saved view](../../src/engine/named/saved.rs) publishes a checked [record](../../src/engine/disk/saved.rs) for a single grouped plan. A [contribution ledger](../../src/engine/named/ledger.rs) binds original tokens to [group states](../../src/engine/named/rollup/groups/saved.rs). Missing members invalidate their entire group. Reading a newer snapshot adds only new members and the surviving inputs of invalidated groups. After reopening, an older saved boundary cannot prove all prior memberships, so execution uses a source scan.

See [slot tests](../../src/engine/disk/saved.tests.rs), [membership tests](../../src/engine/named/ledger.tests.rs) and [state tests](../../src/engine/named/rollup/groups/saved.tests.rs).

Use the [materialization guide](../user-guide.md#reuse-saved-aggregates), [venue example](../../clients/rust/examples/materialized.rs) and [snapshot tests](../../tests/materialized/mod.rs) for the explicit refresh workflow.

Verified: local Rust tests | Assumptions: cooperative local access | Check before sharing: storage qualification.
