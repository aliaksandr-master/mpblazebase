# Page offset index

[Rust contract](../../src/accelerators.rs) | [Roadmap](../../README.md)

## Planned behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.2.0](../stages/1.2.0.md) | Planned | Seek directly to column pages containing a requested interval of rows. |

An optional index in the partition file maps a segment, field ID and row interval to a byte offset and encoded length. The reader locates the first intersecting page, reads the necessary extents with positioned I/O and discards boundary rows outside the requested interval.

For example, pages covering `[0, 4)`, `[4, 9)` and `[9, 12)` place rows `[7, 10)` in the last two pages. A second column can have different page boundaries. Its lookup uses the same logical row positions and its own index entries.

Validate the index against the pinned [directory](04-layout.md), including integrity, row coverage and checked offset arithmetic. Missing or unusable optional entries require a trusted directory traversal. If the underlying page itself fails validation, report corruption.

## Acceptance checks

- Compare seeks and sequential reads across variable page sizes and exact endpoints.
- Inject an overflowing extent and verify that no out-of-bounds read is issued.

## Implemented behavior

None yet.

Verified: design scope only | Assumptions: proposed behavior | Check before sharing: implementation status.
