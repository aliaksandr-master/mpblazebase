---
id: TP-001
type: test-plan
title: Acceptance and failure testing
status: DRAFT
lang: en
template: test-plan@1
links: PRD-001, BS-001
approved_by:
approved_on:
---

# TP-001. Acceptance and failure testing

<!-- codeit-doc:section scope -->
## Scope

Run [`make ci`](../development.md#verification) (minimum 95% production lines). Use the [per-stage workflows](../../README.md), [compatibility matrix](../compatibility.md) and [cross-client cases](../../clients/conformance/README.md) as release checks. The [experimental Rust workflow](../stages/1.0.0.md#local-verification) records the tested profile, fixtures, benchmarks and remaining qualification limits.

<!-- codeit-doc:section strategy -->
## Strategy

Use a deterministic scalar reference model, a simulated storage backend that can interrupt each write and barrier, then independent restarts on real devices. Preserve input seeds, execution schedules and the last acknowledged durable prefix. Compare logical rows and aggregate states. Byte equality is unnecessary across valid encodings.

<!-- codeit-doc:section cases -->
## Checks

### A. Table identity

#### A499. Stable routing

- Verifies: PRD-001#A499, BS-001#A499
- Preconditions: Two schema versions and a deterministic routing template.
- Steps: Generate keys for two venues and boundary days. Try aliases, path traversal, mismatched hashes and a changed sort order.
- Expected result: The same identity always resolves to one file. Invalid routes fail before any data is written.

### B. Commit and recovery

#### B499. Durable publication

- Verifies: PRD-001#B499, BS-001#B499
- Preconditions: A known durable root and a fault-injection backend.
- Steps: Cut power at each data write, short write, barrier and root update. Inject torn metadata, missing directory sync and bad checksums.
- Expected result: Recovery exposes only complete generations. It fails explicitly on unrecoverable damage and never declares a failed barrier successful.

### C. Concurrent ingestion

#### C499. Bounded producers

- Verifies: PRD-001#C499, BS-001#C499
- Preconditions: A bounded queue with at least two outstanding tickets.
- Steps: Delay ticket 1, saturate the queue, drop the future waiting on 2 and trigger shutdown while a barrier is pending.
- Expected result: Memory stays bounded. Accepted work survives waiter cancellation. The barrier resolves exactly its prefix or returns a specific failure.

### D. Logical visibility

#### D499. Visible versions

- Verifies: PRD-001#D499, BS-001#D499
- Preconditions: A seeded table with duplicate keys and two pinned snapshots.
- Steps: Compare random operation histories with an independent ordered map at each captured snapshot. Include stale patches, ties and late inserts.
- Expected result: Lookups, reverse scans, limits, counts and sums match the reference. Stale conditional writes report conflicts.

### E. Maintenance

#### E499. Online rewrite

- Verifies: PRD-001#E499, BS-001#E499
- Preconditions: An open file with two source runs, an active writer and a small reserve.
- Steps: Race two compactors with writes, hold an old reader, exhaust the reserve and interrupt sealing before and after each durable transition.
- Expected result: No second partition file appears. No reachable extent is reused. Restart follows the last durable state and a sealed partition rejects all writes.

#### E749. Retention at compaction

- Verifies: PRD-001#E749, BS-001#E749
- Preconditions: An MPT1 profile, pinned reader, late revisions and a fixed UTC cutoff.
- Steps: Run the [TTL acceptance cases](../features/57-ttl.md#acceptance-checks) with automatic and manual compaction. Compare table TOML with typed rules across the seventh anniversary. Interrupt deletion, restore and purge, then reopen. Retry restore after a competing explicit delete and after a newer write.
- Expected result: Each snapshot agrees with its reference rows. Recovery respects per-rule windows, never resurrects an explicit deletion and never duplicates a restored occurrence.

### F. Evolution

#### F499. Compatible readers

- Verifies: PRD-001#F499, BS-001#F499
- Preconditions: Two readers using an older projection and a writer with a newer descriptor.
- Steps: Add a nullable field, reload a stale TOML, inject an unsupported required type, then change routing and interrupt a rebuild.
- Expected result: Compatible projections agree before and after rewriting. An incompatible contract never silently changes an existing file.

### G. Query execution

#### G499. Equivalent plans

- Verifies: PRD-001#G499, BS-001#G499
- Preconditions: A scalar oracle, generated views and the same function registry in all modes.
- Steps: Replay nulls, overflow, tails, duplicate timestamps, deletes and stale cached states through scalar, vectorized, generated and interpreted plans.
- Expected result: All defined results and failures match, including group order when requested. A changed function cannot reuse stale generated code.

### H. Deployment

#### H499. Qualified deployment

- Verifies: PRD-001#H499, BS-001#H499
- Preconditions: Two independent clients and a backend that can simulate loss of ownership.
- Steps: Open competing owners, lose coordination, send late writes and replay values above 2^53 plus decimals and timestamps through each adapter.
- Expected result: At most one authority publishes. An unqualified profile fails closed. Values round-trip exactly or produce an explicit conversion error.

<!-- codeit-doc:section environments -->
## Environments

| Environment | Evidence required |
| --- | --- |
| Rust on x86-64 and AArch64 | Scalar and available vector kernels, sync and async, local and worker-backed I/O. |
| Linux/ext4, macOS/APFS, Windows/NTFS | Record OS, filesystem options, controller and device, reopen after failures, verify locks and flushes. |
| Unknown filesystems and NFS | Check conservative fallback, rejection of unsupported modes and read-only immutable access. |
| Python and Node.js | Verify precision, buffer lifetime and identical visibility through native adapters. |

Benchmark single and batched writes, ordered and unordered admission, buffered and durable acknowledgement, sparse point lookups, range scans, full aggregation and concurrent compaction. Vary key skew, mutation rate, cardinality, compression and cache temperature. Report p50/p95/p99 latency, throughput, CPU, peak memory, bytes read and written per logical byte, retained space and recovery time. For a ClickHouse comparison use identical inputs, hardware, logical replacement semantics and durability boundaries. Record versions and scripts.

<!-- codeit-doc:section exit-criteria -->
## Exit criteria

For each stage, run the stage page's release checks and the acceptance cases of every linked capability within its released scope. Verify older binaries with their pinned profile after a newer writer compacts the file. Test an unsupported mandatory feature in the newest valid root and require an error, never a fallback to an obsolete generation. Mark a case implemented only with versioned executable evidence.

Require zero lost acknowledged durable batches, zero phantom rows, no reused pinned bytes and matching reference results. Publish the exact profiles tested. Compare performance only on matched workloads and report variance.

Use the [performance comparison matrix](../performance-plan.md) for all post-1.18 targets. Compare exact lookup slots with older peers, check serial and parallel file contents, and exercise skew, partial failure, cancellation, stale identities and restart.

<!-- codeit-doc:section open-questions -->
## Open questions

- OPEN: Define repeat counts and regression budgets after collecting hardware baselines.

Verified: design scope only | Assumptions: planned behavior | Check before sharing: implementation status.
