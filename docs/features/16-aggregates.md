# Aggregate views

[Rust contract](../../src/aggregate.rs) | [Roadmap](../../README.md)

For the local sharded profile see [1.21.0 · partial OHLCV](46-shard-aggregates.md).

## Design and usage

### Group and finalize

Choose the [OHLCV view](15-views.md), bind a one-minute interval and read one venue. For trades in time order `(price, volume) = (100, 2), (103, 1), (99, 4)` within the same minute, return open 100, high 103, low 99, close 99 and volume 7. A trade at the next minute boundary starts a new group.

Resolve visibility and apply the filter before accumulation. Count every matching append-only row and only visible replacements in replacing mode.

The function registry defines typed scalar functions and aggregates. Aggregate states support update, merge and finalize. Retract is required where incremental maintenance needs removal of a prior contribution. Store mergeable states such as sum and count rather than an average alone.

OHLCV requires an explicit timestamp ordering and deterministic tie breaker. Sum uses an appropriately widened state with defined overflow behavior. Partial states from separate groups can be merged only under compatible contracts. Append or mutation invalidates affected results even after compaction.

### Combine partial results

For a mean, merge `(sum=20, count=2)` with `(sum=9, count=1)` and finalize to `29/3` under the declared result type and rounding rule. Averaging the two partial means would give the wrong weight to the second group.

An unfiltered row count may use metadata only when every selected range has exact live counts at the requested snapshot. Otherwise resolve affected groups. COUNT(field) excludes nulls. Empty COUNT yields zero. Empty SUM, MIN and MAX return null under this proposed contract. Use checked widened integer and decimal accumulation, reject overflow and specify reduction order for reproducible floating point.

Support extensions through versioned signatures, state encoding and capability flags. A non-retractable minimum invalidated by a delete requires recomputation of the affected group.

## Acceptance checks

- Split the minute across tasks and merge in several orders. Compare OHLCV with the ordered scalar scan, including tied timestamps.
- Compare empty, all-null and mixed inputs for COUNT, SUM, MIN and MAX. Reject an overflowing accumulator or incompatible state version.
- Retract the contribution 9 from the merged mean state and expect 10. For an unsupported retraction, verify recomputation of the affected [materialization](18-materialization.md).

## Implemented behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.12.0](../stages/1.12.0.md) | Experimental | Aggregate visible rows by typed group and finalize compatible partial states. |
| [1.13.0](../stages/1.13.0.md) | Experimental | Generate aggregate plans with equivalent numeric behavior. |
| [1.14.0](../stages/1.14.0.md) | Experimental | Reuse valid stored states for the requested snapshot. |

Rust supports checked integer and fixed-scale decimal measures. Floating-point inputs remain unsupported. The [guide](../user-guide.md#aggregate-visible-trades) and [example](../../clients/rust/examples/aggregates.rs) compare old and new snapshots. See [measure tests](../../src/engine/reduction.tests.rs), [group tests](../../src/engine/named/rollup/groups.tests.rs) and [partition tests](../../tests/aggregates/mod.rs).

See the [generated consumer](../../clients/rust/examples/compiled/execute.rs), [operating guide](../user-guide.md#compile-selected-views) and [CLI tests](../../tests/cli.rs). Use `mpblaze codegen FILE VIEWS NAME...` to emit selected Rust modules and `explain-view` for dependencies.

Use the [materialization guide](../user-guide.md#reuse-saved-aggregates), [venue example](../../clients/rust/examples/materialized.rs) and [snapshot tests](../../tests/materialized/mod.rs) for the explicit refresh workflow.

Verified: Rust on local APFS | Assumptions: disjoint partial inputs | Check before sharing: target hardware.
