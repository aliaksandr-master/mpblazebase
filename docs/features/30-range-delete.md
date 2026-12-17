# Range deletes

[Rust contract](../../src/accelerators.rs) | [Roadmap](../../README.md)

## Design and usage

`RangeWriter::delete_ranges` records each tombstone as `[start, end)` in identity key order within one partition. The owner validates the bounds and publishes the marker with its revision, commit sequence and operation index. Each covered key compares the marker with point operations and other covering tombstones using the [winner rule](08-mutations.md).

Given keys 9 through 12 at revision 4, deleting `[10, 12)` at revision 5 leaves 9 and 12 visible. A late revision 3 for key 10 stays hidden. A complete replacement at revision 6 restores key 10. An older pinned snapshot still contains all four original rows.

Reject reversed bounds, cross-partition intervals and append-only requests. Compaction retains deletion evidence while late writes could revive covered keys, including keys absent at deletion time.

## Acceptance checks

- Compare point and range reads at both endpoints before and after compaction.
- Overlap two tombstones and verify that an equal-revision write follows commit sequence and operation index.

## Implemented behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.6.0](../stages/1.6.0.md) | Experimental | Apply a versioned deletion to a half-open identity interval in replacing mode. |

The writer persists one marker for each local interval. Equal bounds contribute a physical no-op marker. Reversed bounds reject the entire batch. Deletion evidence includes keys absent at publication. [MPC1 rewrites](../stages/1.7.0.md) preserve these markers.

Rust `mpblaze-base` 1.6.0 on the experimental strict local mutation profile. See the [example](../../clients/rust/examples/mutations.rs), [tests](../../tests/mutations/mod.rs) and [operating limits](../user-guide.md#correct-and-delete-records).

Verified: local Rust tests | Assumptions: cooperative local access | Check before sharing: device qualification.
