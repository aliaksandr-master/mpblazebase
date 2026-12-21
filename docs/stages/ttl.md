# Retention at compaction

**Experimental · 1.23.0** · [Roadmap](../../README.md#release-stages) · [TTL rules](../features/57-ttl.md) · [Online compaction](../features/10-compaction.md)

## Workflow

Declare a [seven-year rule](../features/57-ttl.md#declare-rules-in-mpblazetoml) once in the [table configuration](../features/12-configuration.md#ttl-in-1230). Existing and new writable partitions inherit the policy. For a standalone partition, register typed Rust rules directly. Preview the deletion count at a fixed time, pin a reader and request a rewrite. A new reader should see only survivors. The pinned reader should still see the original rows.

With [per-rule recovery](../features/57-ttl.md#configure-recovery-per-rule), list the partition's deletion history and restore a recoverable operation before its window closes. Explicit deletes and newer versions must survive the restore. A repeat restore must report already consumed entries. Verify that compaction respects protection until its release.

The [Rust interface](../../src/compaction/ttl.rs) and [recovery contract](../../src/compaction/ttl/recovery.rs) declare these operations. The [local Rust engine](../../src/engine/ttl.rs) executes deletion, recovery and column resets. The [daily table worker](../../src/engine/table/ttl.rs) starts when a managed table opens. See [usage and limits](../user-guide.md#expire-and-restore-rows). Rollups, codec changes and relocation remain planned. The [existing compaction profile](1.7.0.md#compatibility-and-limits) keeps its original semantics.

## Verification

Run the [Rust example](../../clients/rust/examples/ttl.rs) with `cargo run --locked --offline --profile dist --example ttl`. It loads [two rules](../../clients/rust/examples/ttl.toml) into a fresh daily table. An explicit sweep expires all 4,096 rows from 1970. A single restore recovers 2,048 trades and skips 2,048 irreversible debug rows. The next sweep leaves the restored trades protected.

Five local runs of the optimized example after warm-up had median expiry and restore times of 14.84 ms and 11.28 ms. Each event retained 57,344 bytes of row payload. The timers cover the two synchronous calls separately, excluding inserts, history reads and the worker interval. This is a single-partition smoke measurement. Concurrent writers, tail latency, filesystem space reclamation and other workloads require separate measurements.

Run `make test-unit FILTER=engine::ttl` for [expiry and restore](../../src/engine/ttl.tests.rs), [expression boundaries](../../src/engine/ttl/policy.tests.rs) and [journal corruption](../../src/engine/ttl/codec.tests.rs). Run `make test-integration FILTER=routing::ttl` for [background sweeps, reload and reopen](../../tests/routing/ttl.rs). See [profile compatibility](../compatibility.md#retention-profiles-in-1230) before enabling TTL. Existing files retain their original contract.

## Further checks

- Run the [acceptance cases](../features/57-ttl.md#acceptance-checks) on each supported profile. Compare equivalent Rust and TOML policies. Reject unsupported rules before installing any part of the policy.
- Compare preview and publication at the same cutoff and generation. Measure the [retention workloads](../performance-plan.md#backlog) with pinned readers and a concurrent writer.
- Exercise restore, release and purge across restarts. Measure retained bytes, publication cost and space reuse with recovery enabled and disabled.
- Apply the [compatibility checks](../compatibility.md#release-checks) before extending support to other profiles. Include an executable example, recovery fixtures and per-action support limits.

Verified: local Rust tests and a synchronous daily example | Assumptions: one partition per publication | Check before sharing: workload-specific retention costs.
