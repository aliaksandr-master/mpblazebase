# Adaptive granularity

[Rust contract](../../src/accelerators.rs) | [Roadmap](../../README.md)

## Planned behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.3.0](../stages/1.3.0.md) | Planned | Vary row group sizes with row width while keeping column boundaries aligned. |

With `LayoutHint::AdaptiveGranularity`, the writer estimates uncompressed bytes across each row group, including validity bits and variable-length offsets. It closes the group before the next row would exceed the target or when the row cap is reached. The [directory](04-layout.md) records the actual first row and count for every group.

For a target of 100 bytes and estimated row sizes `[30, 30, 60, 20]`, a sufficiently high row cap yields groups of two rows each. A legal row larger than the target forms a group of one. A row beyond the hard format limit fails validation.

Changing the target affects future writes. Existing groups retain their recorded boundaries. Readers locate rows from the directory even when neighboring segments used different targets or compression settings.

## Acceptance checks

- Seek both sides of each group boundary and compare every field with a sequential scan.
- Mix narrow rows, one oversized legal row and a final partial group without emitting empty groups.

## Implemented behavior

None yet.

Verified: design scope only | Assumptions: proposed behavior | Check before sharing: implementation status.
