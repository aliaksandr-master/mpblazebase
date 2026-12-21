# Retention at compaction

**In progress · Unassigned** · [Roadmap](../../README.md#release-stages) · [TTL rules](../features/57-ttl.md) · [Online compaction](../features/10-compaction.md)

## Workflow

Declare a [seven-year rule](../features/57-ttl.md#declare-rules-in-mpblazetoml) once in the [table configuration](../features/12-configuration.md#ttl-on-dev). Existing and new writable partitions inherit the policy. For a standalone partition, register typed Rust rules directly. Preview the deletion count at a fixed time, pin a reader and request a rewrite. A new reader should see only survivors. The pinned reader should still see the original rows.

With [per-rule recovery](../features/57-ttl.md#configure-recovery-per-rule), list the partition's deletion history and restore a recoverable operation before its window closes. Explicit deletes and newer versions must survive the restore. A repeat restore must report already consumed entries. Verify that compaction respects protection until its release.

The [Rust interface](../../src/compaction/ttl.rs) and [recovery contract](../../src/compaction/ttl/recovery.rs) declare these operations. The [local Rust engine](../../src/engine/ttl.rs) executes deletion, recovery and column resets. The [daily table worker](../../src/engine/table/ttl.rs) starts when a managed table opens. See [usage and limits](../user-guide.md#expire-and-restore-rows). Rollups, codec changes and relocation remain planned. The [existing compaction profile](1.7.0.md#compatibility-and-limits) keeps its original semantics.

## Release checks

- Run the [acceptance cases](../features/57-ttl.md#acceptance-checks) on each supported profile. Compare equivalent Rust and TOML policies. Reject unsupported rules before installing any part of the policy.
- Compare preview and publication at the same cutoff and generation. Measure the [retention workloads](../performance-plan.md#backlog) with pinned readers and a concurrent writer.
- Exercise restore, release and purge across restarts. Measure retained bytes, publication cost and space reuse with recovery enabled and disabled.
- Apply the [compatibility checks](../compatibility.md#release-checks) before assigning a release status. Include an executable example, recovery fixtures and per-action support limits.

Verified: local development tests | Assumptions: one partition per publication | Check before sharing: release evidence.
