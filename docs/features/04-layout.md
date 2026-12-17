# Columnar pages and codecs

[Rust contract](../../src/layout.rs) | [Roadmap](../../README.md)

## Design and usage

### Follow a batch into a page

Write `(id, price)` rows `(1, 120)`, `(2, NULL)`, `(3, 90)` with a nullable price. The [columnar input](../../src/accelerators.rs) supplies IDs `[1, 2, 3]`, price validity byte `0b00000101` and physical values `[120, 0, 90]`. The middle value is ignored. A sparse encoding may omit that placeholder on disk when supported. Reading price must reconstruct `[120, NULL, 90]`. A projection that omits price can skip its payload when no predicate or visibility check needs it.

Data blocks carry independently readable column data. Segment metadata identifies key ranges, schema generation and relevant statistics. The allocator coordinates append reservations and reusable regions, including space reserved for compaction output.

Choose a codec chain for a compatible field only when every intended reader can decode it. A reader with the original raw profile must reject a mandatory new codec it cannot decode. Opening an existing file must not enable such a codec implicitly.

### Encoding pipeline

Split a segment into row groups. Store a presence bitmap, dense values or checked variable-length offsets, and per-page descriptors. Candidate transforms include delta and double delta for times, XOR for floating-point streams, dictionary or run-length encoding for repeats and bit packing for narrow ranges. Follow with optional LZ4 or Zstandard compression. Record the ordered chain, versions, parameters and original length. Decode in reverse under a configured output limit. A raw page is valid when compression expands data.

Store a sparse sort index, min/max and null counts per group. Optional Bloom filters can reject absent keys. Verify index integrity before trusting a negative result. Skip unknown optional accelerators, reject an unavailable required decoder.

### Coverage after changes

Clean segments represent resolved rows over their declared ranges. Delta segments carry updates and deletes. Group and column change scopes, plus per-range watermarks, determine whether cached filters and aggregates are still valid. An append can invalidate either even after compaction. See [mutations](08-mutations.md) and [compaction](10-compaction.md).

For example, a new price of 140 following a recorded maximum of 120 prevents pruning the whole range for `price > 130` until the new contribution is accounted for.

## Acceptance checks

- Round-trip empty, all-null and mixed groups through raw and supported compressed paths. Compare values, positions and validity.
- Corrupt an offset, checksum or declared decoded length. Reject the page without exceeding the output budget.
- Disable an optional index and repeat the price query after a late append. Both scans must find 140.

## Implemented behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.0.0](../stages/1.0.0.md) | Experimental | Store raw column pages with checksums and bounded offsets. |
| [1.2.0](../stages/1.2.0.md) | Experimental | Locate and verify individual raw pages through a snapshot directory. |
| [1.3.0](../stages/1.3.0.md) | Experimental | Store independent raw, LZ4, delta with LZ4 and sparse pages in one file. |
| [1.6.0](../stages/1.6.0.md) | Experimental | Record mutation coverage and invalidate affected summaries. |

The [raw encoder](../../src/engine/data/pages.rs) writes one checksummed page per field in a bounded frame. Each page starts with its validity bitmap. See the [malformed page tests](../../src/engine/data.tests.rs).

Rust `mpblaze-base` 1.0.0 on the [experimental local profile](../stages/1.0.0.md). See the [running example](../../clients/rust/examples/durable.rs) and [round-trip tests](../../tests/durable.rs).

On the same Rust profile, `mpblaze-base` 1.2.0 builds a [page offset index](34-page-index.md) from verified MPG1 directory entries. The [decoder](../../src/engine/data/pages/index.rs) checks the selected page and reads just the requested cells. Compression, persisted indexes and per-group statistics remain outside this profile. See the [selective example](../../clients/rust/examples/selective.rs) and [page tests](../../src/engine/data/pages/index.tests.rs).

Rust `mpblaze-base` 1.3.0 adds the opt-in [grouped directory](../../src/engine/data/pages/grouped.rs). Its [example](../../clients/rust/examples/compression.rs) selects candidates for fixed-width fields. See the [integrity tests](../../src/engine/data/pages/grouped.tests.rs) and [file tests](../../tests/compression/mod.rs).

Read `Partition::mutation_coverage` on a pinned interval to obtain exact physical contributors by commit, affected field IDs and the latest intersecting sequence. The mandatory marker stream reconstructs the summary on demand. No stale summary is used for pruning.

Rust `mpblaze-base` 1.6.0 on the experimental strict local mutation profile. See the [example](../../clients/rust/examples/mutations.rs), [tests](../../tests/mutations/mod.rs) and [operating limits](../user-guide.md#correct-and-delete-records).

The [1.8.0 finalizer](../stages/1.8.0.md) uses sorted raw pages and a separate manifest. See the [archive example](../../clients/rust/examples/sealing.rs) and [format tests](../../src/engine/archive.tests.rs).

Rust [1.10.0](../stages/1.10.0.md) is experimental. The optional [MPD1 dictionary profile](../stages/1.10.0.md#dictionary-format) adds checksummed local u64 tables to MPG2. A raw fallback page retains the file requirements. See the [example](../../clients/rust/examples/parallel.rs) and [file tests](../../tests/parallel/mod.rs).

Verified: Rust encoder and page decoder paths | Assumptions: cooperative local access | Check before sharing: device and release qualification.
