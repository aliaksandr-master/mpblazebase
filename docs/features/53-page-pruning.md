# Page bounds and Bloom filters

[Roadmap](../../README.md) · [Development batch](../stages/1.21.0.md) · [Condition cache](37-condition-cache.md)

## Implemented behavior

Rust `mpblaze-base` 1.21.0 development, experimental. Pass a nonzero byte budget to [indexed_snapshot](48-index-reuse.md) to build [page summaries](../../src/engine/index/filters.rs) from verified, decoded columns. The limit is 8 MiB per directory. The reader reserves a fixed allowance per summary for two bounds and a 2,048-bit Bloom filter with three BLAKE3 probes. Pages beyond the budget use normal reads. The reported `filter_bytes` includes the allocated summary vector and retained string or binary bytes. `bloom_bytes` counts used bit arrays within that total.

All six comparisons use the existing typed comparator. NULL never matches. A non-null constant excludes a different equality and excludes inequality to itself. For endpoints over 64 bytes only membership evidence is retained. An all-null page cannot match any supported comparison. A conjunction needs only one impossible term to reject a group. Only negative Bloom probes can reject a candidate. Filters never select rows, resolve versions or override ordering and limits.

## Example

In the [selective example](../../clients/rust/examples/selective.rs), use `let (guard, stats) = file.indexed_snapshot(1024 * 1024, None)?;` before querying a narrow time window. The [serial projector](../../src/engine/index.rs) and [parallel workers](../../src/engine/execution.rs) skip impossible predicate reads after finding visible positions. Selection vectors still return projected values for their unselected positions. The default and forced full scans retain their original paths.

Observe `predicate_pages_pruned` for avoided predicate page reads, including separate worker or probe windows. `bloom_false_positives` counts positive probes disproved by a single equality covering the entire physical page. Partial probes cannot prove a false positive. Condition cache hits bypass the predicate scan. Directory preparation and its full frame verification are separate costs. A detected file change disables pruning for an existing directory. Retain the cooperative local access and immutable prefix contract. Use a fresh indexed snapshot or a full check for new integrity evidence.

## Acceptance checks

[Filter tests](../../src/engine/index/filters.tests.rs) compare all operators with full scans, exercise NULL, integer endpoints, long values, grouped UTF-8 data, partial budgets, selection vectors, cache hits and actual Bloom collisions. [Mutation tests](../../src/engine/index.mutations.tests.rs) verify deletion and replacement before pruning. [Corruption tests](../../src/engine/index/reuse.tests.rs) cover rejected hints and authoritative damage.

Verified: targeted Rust tests | Assumptions: immutable pinned pages | Check before sharing: release hardware and skew.
