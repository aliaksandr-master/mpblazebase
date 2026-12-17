# Dynamic Top-N pruning

[Rust contract](../../src/accelerators.rs) | [Roadmap](../../README.md)

## Workflow

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.9.0](../stages/1.9.0.md) | Experimental | Use the current result boundary to skip groups that cannot enter an ordered limit. |

An ordered query with limit N maintains its best N qualifying rows under the full query comparator. A group can be skipped only after N rows qualify and a verified bound proves that every remaining candidate in that group ranks behind the current last row.

For descending time with a limit of two, visible times `[109, 105]` establish a cutoff of 105. A group whose maximum time is 104 can be skipped. A maximum of 105 requires checking tie breakers. A candidate at 108 changes the boundary to 108.

Resolve all relevant versions and predicates before admitting a candidate. Unknown bounds, stale metadata or unresolved changes force ordinary evaluation. A zero limit needs no rows. The [reference scan](09-scan.md) defines ordering, including null placement and equal-key behavior.

## Acceptance checks

- Compare ascending and descending results with a full sort followed by truncation.
- Delete a leading candidate and verify that an older bound cannot hide the next qualifying row.

## Implemented behavior

`ScanHint::TopN` uses the total order of resolved candidates. Without a persisted order, an unfiltered explicit Top-N partitions the ranks and sorts only the selected prefix. A filtered query probes at least 64 positions when available, or N if larger. Once N matches exist the suffix cannot improve the answer, even at a tie. Otherwise the remaining predicate pages are read in one pass. This bounds rereads for sparse matches. A complete condition-cache fill evaluates all positions. See the [planner](../../src/engine/scan/select.rs) and [comparisons](../../tests/paths/mod.rs).

Rust 1.9.0 experimental. See the [example](../../clients/rust/examples/paths.rs), [usage](../user-guide.md#rank-rows-and-reuse-a-filter) and [tests](../../tests/paths/mod.rs).

Verified: local Rust tests | Assumptions: cooperative local access | Check before sharing: other backends.
