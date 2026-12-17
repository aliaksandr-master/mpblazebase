# Indexed scans and filtering

[Rust contract](../../src/query.rs) | [Roadmap](../../README.md)

## Design and usage

### Select visible rows

In replacing mode, resolve winners before evaluating mutable values. For the [append-only fixture](#implemented-behavior), if 90 wins over 120 for key 42, `get` returns 90 and the filtered scan returns only `(43, 110)`.

### Separate requested order from index choice

From 1.9.0, use `Order::By` for an explicit, nonempty list of typed sort fields and directions. Reject unknown or unordered fields. Use schema null placement and break ties with the identity fields and original commit position. `Query.index` is an advisory access path. A missing index changes the cost of the query, never its output order. Resolve visibility, filter and sort before taking the requested limit. Earlier profiles reject explicit alternate ordering with `Unsupported`.

### Validate before skipping data

Reject foreign guards and incompatible predicates before scanning. A request outside the supported query profile returns `Unsupported`. A basic single-file snapshot scan remains available without indexes.

Translate a lookup into a key seek, and a range into half-open bounds in declared order. Intersect partition pruning, sparse marks, group zone maps and optional membership filters. Merge candidate runs in order, then read payload columns only for surviving rows. Check both ordering and identity if their indexes differ. Apply LIMIT after visibility and ordering. Reverse scans require equivalent tie handling.

A fully covered range may skip merging only through watermark H and only when the snapshot proves that no overlapping data or mutations after H affect the read. A later update to the same key must not disappear. See [layout](04-layout.md) and [compaction](10-compaction.md).

A projected column can skip unrelated patches only if key membership, filters, order and all dependencies are unaffected. A negative pruning decision must hold for every visible contributor to the range.

Cache keys must distinguish the query, bound values, contract and snapshot dependencies. Any generation change invalidates cached selections for the new snapshot. Parallel tasks may finish out of order. Combine their selections in the declared total order before returning a limited result.

## Acceptance checks

- Repeat the fixture in both modes with no indexes and with each supported index. Compare every row with a scalar reference.
- Reverse the order and set limit 1. Expect `(43, 110)` in both modes. Keep key 45 excluded at the upper bound.
- Patch or delete a winning row and rerun on both an old and a new guard. Stale coverage or cache entries must not hide a change.

## Implemented behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.2.0](../stages/1.2.0.md) | Experimental | Seek append-only keys, scan half-open identity ranges and apply typed predicates. |
| [1.5.0](../stages/1.5.0.md) | Experimental | Resolve replacing winners before testing mutable values. |
| [1.6.0](../stages/1.6.0.md) | Experimental | Include patches and deletion barriers in visibility decisions. |
| [1.9.0](../stages/1.9.0.md) | Experimental | Use alternate projections, Top-N and cached results when valid. |
| [1.10.0](../stages/1.10.0.md) | Experimental | Parallelize independent work while preserving requested order. |

The [explicit order](../../src/engine/ranking.rs) uses NULL first in ascending order and last in descending order. Final ties use ascending identity and original commit position, including after sealing. Compare [accelerated scans](../../src/engine/scan/select.rs) with the [independent full decode](../../src/engine/scan/full.rs). The two paths share the field comparator. See the [example](../../clients/rust/examples/paths.rs) and [tests](../../tests/paths/mod.rs).

Versioned scans resolve one winner per key before evaluating mutable values. A filter cannot revive a previous row. The indexed and full paths preserve the same logical order. Physical ordered streaming returns `Unsupported` in versioned mode.

Rust `mpblaze-base` 1.5.0 on the experimental local profile. See the [example](../../clients/rust/examples/replacement.rs), [reference tests](../../tests/replacement/mod.rs) and [usage guide](../user-guide.md#replace-rows-by-revision).

Pin a snapshot and pass it to `Reader::read` with a `Query`. Use ascending integer keys, range `[42, 45)`, price predicate `> 100` and the ID and price fields. Given `(41, 150), (42, 120), (42, 90), (43, 110), (45, 180)`, an append-only scan returns `(42, 120), (43, 110)`. Without the predicate both copies of 42 survive.

`Reader::get` returns `None` for an absent key and the row with its token for a unique match. Multiple append-only matches return `Conflict`. Use a range scan to retrieve all copies.

Use `Partition::encode_key` for `Reader::get` and both `Query.range` endpoints. Supply non-null cells in identity field order. The [index](../../src/engine/index.rs) compares decoded values. Equal endpoints select no rows. Reversed bounds return `ContractMismatch`. A missing identity schema makes key lookups and ranges `Unsupported`.

The [planner](../../src/engine/scan/select.rs) returns rows in schema sort order, retaining physical order among ties. Descending order reverses the complete sequence, including ties. Project a nonempty list of distinct field IDs in output order. Unknown or repeated IDs return `ContractMismatch`. The limit counts matching rows.

The [predicate binder](../../src/engine/expression.rs) accepts Boolean calls to `eq`, `ne`, `lt`, `le`, `gt` and `ge` with a field followed by a literal of the same declared type. Combine two or more conditions with `and`. NULL fails every comparison, including `ne`. Encode fixed-width literals in little-endian form and Boolean values as one byte. UTF-8 and binary literals contain raw bytes. Float comparisons return `Unsupported`. Explicit ordering requires 1.9.0 or later.

Set `Query.index` to `"pages"` for the [snapshot directory](34-page-index.md) or `"full"` for a full decode and sort. A selective query defaults to the directory. An unmodified `Query::all` scans the full append-only prefix. Versioned reads default to the directory, even for `Query::all`. A cursor reports ignored index names and hints.

Rust `mpblaze-base` 1.2.0, experimental local profile. See the [example](../../clients/rust/examples/selective.rs), [reference comparisons](../../tests/selective/mod.rs) and [expression tests](../../src/engine/expression.tests.rs).

The indexed path stores the maximum deletion token at and between endpoints. The full path independently sweeps keys and overlapping intervals. Both resolve visibility before filters, ordering and limits.

Rust `mpblaze-base` 1.6.0 on the experimental strict local mutation profile. See the [example](../../clients/rust/examples/mutations.rs), [tests](../../tests/mutations/mod.rs) and [operating limits](../user-guide.md#correct-and-delete-records).

Rust [1.10.0](../stages/1.10.0.md) is experimental. Fixed-width cursors can distribute ordered positions with bounded speculative reads. The full reference stays serial. See the [example](../../clients/rust/examples/parallel.rs) and [file tests](../../tests/parallel/mod.rs).

Verified: Rust query paths | Assumptions: immutable pinned prefix | Check before sharing: release qualification.
