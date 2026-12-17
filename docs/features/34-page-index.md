# Page offset index

[Rust contract](../../src/accelerators.rs) | [Roadmap](../../README.md)

## Design and usage

The index maps a run, field ID and row interval to a byte offset and encoded length. The reader locates intersecting pages, reads their extents with positioned I/O and gathers requested cells in query order.

For example, pages covering `[0, 4)`, `[4, 9)` and `[9, 12)` place rows `[7, 10)` in the last two pages. A second column uses the same physical row positions and its own index entries.

Build the index from the pinned [directory](04-layout.md), checking integrity, row coverage and offset arithmetic. An invalid underlying page returns `Corrupt`.

## Acceptance checks

- Compare seeks and sequential reads across variable page sizes and exact endpoints.
- Inject an overflowing extent and verify that no out-of-bounds read is issued.

## Implemented behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.2.0](../stages/1.2.0.md) | Experimental | Seek directly to pages of projected columns using a directory cached on one guard. |
| [1.3.0](../stages/1.3.0.md) | Experimental | Locate independent encoded groups within a submission. |

The [catalog](../../src/engine/index.rs) verifies all committed frames on first use and retains identity and sort values, row permutations and page locations until the guard is dropped. Existing MPG1 frames have one page per field per run. No persistent secondary index is required. `IndexedReader::indexes` returns a copy scoped to the partition, generation and schema and contract hashes.

Each `PageOffset` identifies the one-based commit sequence and a zero-based physical row interval across the partition. Its absolute byte extent includes the validity bitmap. For MPG1 the [in-memory checksum](../../src/engine/data/pages/index.rs) holds the little-endian four-byte column count followed by the original 32-byte digest. For MPG2 it contains the 16-byte header and the 54-byte entry including its digest. The [positioned reader](../../src/engine/disk/frames.rs) bounds the extent against the pinned prefix before allocation. The decoder reconstructs the header and descriptor and verifies the whole page before gathering cells.

For an indexed cursor, `index_build=true` means the guard had no cached index when the query started. The remaining counters cover predicate and output reads only. `candidate_groups` counts distinct groups touched (one per frame for MPG1), `columns_decoded` counts distinct fields, and `pages_skipped` counts directory entries never touched by those reads. `pages_read` includes repeated reads when a field participates in both phases. These counts exclude the initial verification pass.

Rust `mpblaze-base` 1.2.0, experimental local profile. See the [example](../../clients/rust/examples/selective.rs), [offset and checksum tests](../../src/engine/data/pages/index.tests.rs) and [snapshot tests](../../tests/selective/mod.rs).

For [1.3.0 grouped files](../stages/1.3.0.md), each run can contain multiple groups. Page offsets and lengths refer to stored bytes. First rows are absolute within the snapshot. Version operation indices remain relative to the complete submission. See the [file tests](../../tests/compression/mod.rs).

Verified: Rust page directory and read paths | Assumptions: cooperative local access | Check before sharing: release qualification.
