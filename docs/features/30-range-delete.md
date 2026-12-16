# Range deletes

[Rust contract](../../src/accelerators.rs) | [Roadmap](../../README.md)

## Planned behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.6.0](../stages/1.6.0.md) | Planned | Apply a versioned deletion to a half-open identity interval in replacing mode. |

`RangeWriter::delete_ranges` records each tombstone as `[start, end)` in identity key order within one partition. The owner validates the bounds and publishes the marker with its revision, commit sequence and operation index. Each covered key compares the marker with point operations and other covering tombstones using the [winner rule](08-mutations.md).

Given keys 9 through 12 at revision 4, deleting `[10, 12)` at revision 5 leaves 9 and 12 visible. A late revision 3 for key 10 stays hidden. A complete replacement at revision 6 restores key 10. An older pinned snapshot still contains all four original rows.

Reject reversed bounds, cross-partition intervals and append-only requests. Compaction retains deletion evidence while late writes could revive covered keys, including keys absent at deletion time.

## Acceptance checks

- Compare point and range reads at both endpoints before and after compaction.
- Overlap two tombstones and verify that an equal-revision write follows commit sequence and operation index.

## Implemented behavior

None yet.

Verified: design scope only | Assumptions: proposed behavior | Check before sharing: implementation status.
