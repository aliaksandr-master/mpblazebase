# Online compaction

[Rust contract](../../src/compaction.rs) | [Roadmap](../../README.md)

## Design and usage

### Choose when to merge

Use `Policy::Automatic` for budgeted background work or select `Manual` and call `Control::compact` for a partition ID. Keep a snapshot pinned and record its row count before starting. Compare the same snapshot after completion. A smaller file is possible only when the free space reaches the tail.

Compaction reads pinned input segments and writes replacement segments within the partition file. The publisher validates input IDs, generations, schema and mutation masks against the current root before replacing them. If writes arrive during construction, publication preserves them.

Compacting A and B into C while D arrives produces C plus D, provided the inputs remain valid. Old snapshots continue to reference their original pages. Stale output is discarded safely.

### Rewrite wide rows vertically

Read identity, ordering and version columns first. Build a bounded mapping from output row positions to input rows and patch sources. Gather each remaining column in that order, preserving nulls and original tokens. Retain every append-only occurrence. In replacing mode retain winners and required deletion barriers. Publish only after every column is complete.

A clean range can bypass merging only with complete coverage through H and proof that no later overlapping data or mutations affect the snapshot. Per-range watermarks must advance only with that proof. See [scan](09-scan.md).

### Space and progress

Automatic scheduling scores overlap, obsolete bytes, delta depth and read amplification against I/O and memory budgets. Manual mode disables background scheduling. A direct API or CLI request still runs the same validator. Copy one bounded range at a time into free holes or reserved tail space. Append reservations cannot overlap compactor output. Only the short root publication step is serialized.

Reclaim retired extents after all snapshots, both recovery slots, active mappings and in-flight jobs release them. A free suffix can be truncated under exclusive size control. Internal holes reduce future allocation pressure without shrinking the file. If no spare space is available, defer the job or report capacity pressure. In-place overwrite of live input would make rollback impossible.

## Acceptance checks

- Race A+B with D and with another merge of B. Verify that each successful append remains represented exactly once and stale output cannot replace current inputs.
- Compare vertical and whole-row rewrites on wide, nullable, patched rows. Check a late change to a previously clean key.
- Hold an old reader and exhaust the reserve. Verify safe deferral or a capacity error, no live overwrite and no second partition file.

## TTL in 1.23.0

The [retention stage](../stages/ttl.md) adds opt-in [TTL rules](57-ttl.md). A rewrite that applies a logical expiry must publish that change with the new snapshot. Ordinary compaction continues to preserve logical contents.

## Implemented behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.7.0](../stages/1.7.0.md) | Experimental | Schedule automatic or manual compaction and rewrite bounded ranges inside one file. |
| [1.8.0](../stages/1.8.0.md) | Experimental | Reuse validated rewrite machinery when finalizing a partition. |
| [1.14.0](../stages/1.14.0.md) | Experimental | Publish eligible aggregate states with their coverage on compaction. |

The MPS1 finalizer reserves the spare bank, checks the complete archive against the old snapshot, then switches both roots. Closed partitions reject compaction, including rewrite previews. See the [example](../../clients/rust/examples/sealing.rs) and [tests](../../tests/sealing/mod.rs).

The Rust MPC1 profile rewrites one bounded prefix. Automatic scheduling requires an explicit request and a sufficient score. On a concurrent commit the worker abandons its candidate. Release retired guards before the next switch. See the [example](../../clients/rust/examples/compaction.rs) and [tests](../../tests/compaction/mod.rs).

Use the [materialization guide](../user-guide.md#reuse-saved-aggregates), [venue example](../../clients/rust/examples/materialized.rs) and [snapshot tests](../../tests/materialized/mod.rs) for the explicit refresh workflow.

Verified: local Rust tests | Assumptions: cooperative local access | Check before sharing: device qualification.
