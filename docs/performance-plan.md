# Performance and local sharding

[Stage and feature tables](../README.md#release-stages) · [Acceptance plan](test-plan/TP-001-acceptance.md)

## Starting measurements

One local 1.18.0 release run on Apple M5 Max, macOS APFS, Rust 1.100.1, dist profile. The OS cache was uncontrolled. These numbers identify experiments and do not predict production speed.

| Command | Workload | Observed time |
| --- | --- | --- |
| `make bench-selective` | 256 lookups, 128 distinct keys on one warm guard | 2,759 µs individual, 582 µs batched |
| `make bench-selective` | Same 16-row price range, first use of a guard vs reuse | 835 vs 5.71 µs |
| `make bench-routing` | 8,192 rows, two UTC days, serial strict writes | 16,421 µs direct, 20,659 µs routed |
| `make bench-parallel` | Price filter on 65,536 rows, one vs four scan workers | 5,573 vs 2,391 µs |
| `make bench-python` | 8,192 rows, worker plus transfer / decode / complete scan | 432 / 5,166 / 5,604 µs |
| `make bench-node` | 8,192 rows, complete scan | 1,108 µs |
| `make bench-ingestion` | 256 single-row commits vs four buffered commits through sync | 1,812,703 vs 32,862 µs |

The last comparison changes acknowledgment and grouping. It cannot establish an improvement for strict writes. Client cost components were measured independently.

## Release batches

| Target | Question to resolve |
| --- | --- |
| [1.19.0](stages/1.19.0.md) | Client MultiGet · Can one RPC and one snapshot replace repeated point reads? |
| [1.20.0](stages/1.20.0.md) | Sharded writes · Can independent UTC files progress in parallel at equal durability? |
| [1.21.0](stages/1.21.0.md) | Parallel reads, OHLCV, routing policies, indexing, ingestion and client column streams. |
| [1.22.0](stages/managed-reads.md) | Managed reads, external sorting, bounded OHLCV and independent snapshots. |
| [1.23.0](stages/ttl.md#verification) | Automatic TTL, recovery windows and a local expiry and restore measurement. |

## Experimental paths in 1.21.0

The [1.21.0 release](stages/1.21.0.md) groups the following experiments. Each feature records its scope, constraints and acceptance checks. Apply the [release checks](compatibility.md#release-checks) before promotion.

| Workload | Measurement question |
| --- | --- |
| [Route policies and ownership](features/47-route-policies.md) | Can a hot route move between owners without moving data? |
| [Reusable indexes](features/48-index-reuse.md) | How much verified work survives a new guard or append? |
| [Streaming client pages](features/49-stream-pages.md) | How much data is read before a caller can stop? |
| [Column buffers](features/50-column-buffers.md) | How much time and memory go to object conversion? |
| [Adaptive group commit](features/51-group-commit.md) | What grouping meets the measured tail-latency budget? |
| [Pipelined encoding](features/52-encode-pipeline.md) | Can encoding overlap sync within the same CPU and byte limits? |
| [Page pruning](features/53-page-pruning.md) | Which predicates benefit on first use and under skew? |
| [Cold index startup](features/54-cold-index.md) | Does faster first lookup justify metadata write cost? |

## Local index and writer results

Development build based on `208029d` with these changes, Apple M5 Max, local APFS, Rust 1.100.1 dist. The OS cache and concurrent load were uncontrolled. The [selective fixture](../clients/rust/examples/selective/bench.rs) uses 16,384 rows in 32 frames. Each query reports the median of seven samples after a warmup.

| Query | Reference | Opt-in path |
| --- | ---: | ---: |
| New guard, same generation | 2,792 µs | 946 µs reused, 461 µs reused with filters |
| Repeated on one guard | 658 µs | 189 µs with filters |
| First query after reopening | 2,671 µs rebuild | 2,150 µs saved orders, 6,928 µs building filters |

The filters used 40,960 bytes and skipped 31 of 32 predicate pages. The saved order took 131,140 bytes beside a 457,753-byte file. Saving and syncing it took 3,873 µs. Metadata open and close took 44 µs and the full check took 607 µs. Both accelerators have an upfront cost.

One [ingestion run](../clients/rust/examples/ingestion.rs) compared fixed batching at 5 ms with a 500 µs idle window under the same maximum delay. For 100 isolated writes the observed p99 wait fell from 16,104 to 11,945 µs with one worker. For a 512-row burst, the durable barrier completed in 61,104 vs 55,982 µs with eight commits each. For 65,536 rows of width 16, fixed batching took 130,034 µs. Tuned mode took 134,025 / 114,080 / 116,107 / 112,986 µs at one, two, four and eight workers. Compare the reserved bytes as well as time before selecting a setting. The single-worker tuned run was slower on wide input. These single runs cannot establish a universal worker count.

The `/usr/bin/time -l` wrapper reported 0.23 / 0.09 seconds of user / system CPU and a maximum RSS of 17,203,200 bytes for the selective target, and 0.26 / 0.30 seconds and 84,115,456 bytes for ingestion. These are command-level measurements with incremental builds. Physical device I/O was unavailable.

See [client measurements](features/55-local-transport.md#measurement) for first-page latency, throughput and tail behavior.

## Backlog

Use the [release process](development.md#release-procedure) to group future work by user benefit. Assign a version only when selecting a batch. Column batches are available over the existing pipes. Revisit shared memory only if repeated measurements show that transfer dominates end-to-end latency and a safe bounded ownership model is available.

| Deferred experiment | Decision criterion |
| --- | --- |
| [Cross-engine execution](plan/PLAN-0001-multi-model.md#verification) | Compare a serial join with batched probes and partition-wise execution at the same visibility, selectivity and output cardinality. Separate worker scaling from physical device scaling. |
| [Optional local transport](features/55-local-transport.md) | Is pipe transfer still dominant after column delivery? |
| [Retention at compaction](stages/ttl.md) | Measure preview cost, rewrite bytes and writer p99 with no policy, sparse matches and full expiry. |
| [TTL `GROUP BY ... SET`](features/57-ttl.md#column-resets-and-planned-actions) | Verify that rollups group by a primary-key prefix and count each row once across retries and late arrivals. |
| [TTL `RECOMPRESS CODEC(...)`](features/57-ttl.md#column-resets-and-planned-actions) | Recompress a part only when every surviving row qualifies. Verify identical decoded values and compare size and rewrite cost. |
| [TTL `TO DISK`](features/57-ttl.md#column-resets-and-planned-actions) | Verify that a fully eligible part moves atomically to the named disk and remains readable after interruption. |
| [TTL `TO VOLUME`](features/57-ttl.md#column-resets-and-planned-actions) | Verify atomic placement of a fully eligible part on the named volume and reject unsupported destinations. |

## Shard scale run

Run `make bench-scale SCALE_ROWS=1000000`, then repeat with `10000000` and `100000000`. The [fixture](../clients/rust/examples/shard_queries/scale.rs) retains every partition on disk until completion. Each day contains 100,000 rows, five columns, duplicate keys and nullable integer prices and decimal volumes. Alternate 128 symbols spread over eight ranges with a single hot symbol. Append with strict durability, drop the writer, reopen the roots and query one day at a time. Every rotation checks exact OHLCV values on one, two, four and eight lanes and an ordered reference, plus an absent key. A 100 million row run comprises 1,000 bounded daily queries per variant.

One local run of the combined development build, Apple M5 Max, Darwin 27.2 arm64, APFS, Rust 1.100.1 dist. OS cache and concurrent load were uncontrolled. CPU times and maximum RSS come from `/usr/bin/time -l` around Make. The first run includes 3.44 seconds of compilation. Block counters returned zero, so physical device traffic is unknown. These measurements do not establish cold-device performance or other file profiles.

| Rows | Days | Wall seconds | User / system seconds | Maximum RSS bytes | Exact comparisons |
| --- | --- | --- | --- | --- | --- |
| 1,000,000 | 10 | 5.38 | 0.69 / 0.24 | 113,524,736 | Passed |
| 10,000,000 | 100 | 9.96 | 6.06 / 1.22 | 331,759,616 | Passed |
| 100,000,000 | 1,000 | 96.73 | 60.94 / 11.33 | 591,953,920 | Passed |

Daily latency in microseconds on the largest fixture. Writes rotate lane budgets across comparable days (125 samples per budget and distribution), excluding row generation and handoff. Reads rotate order across the same days (500 samples per variant and distribution). The ordered reference materializes rows before folding. Sample counts for tail percentiles are limited.

| Workload | 1 lane p50 | 2 lanes p50 | 4 lanes p50 | 8 lanes p50 | 8 lanes p95 | 8 lanes p99 |
| --- | --- | --- | --- | --- | --- | --- |
| Strict append, distributed | 103062 | 91699 | 78007 | 54098 | 70748 | 77870 |
| Strict append, hot key | 25263 | 25497 | 24845 | 24428 | 32162 | 39304 |
| Partial OHLCV, distributed | 8803 | 4930 | 2958 | 1976 | 6687 | 11560 |
| Partial OHLCV, hot key | 7966 | 7899 | 7875 | 7871 | 10338 | 11536 |

Ordered OHLCV at eight lanes took 6,919 µs median for distributed data and 16,125 µs for one key. A single key maps to one active file and receives little benefit from additional lanes. Compare lane counts within each distribution. A distributed day creates eight files and a hot day creates one, so their sync counts differ.

## Local placement and ownership

Start with stable logical slots and a separate pinned daily root per slot. Hash immutable key components such as exchange and symbol together. UTC day selects a file inside the slot. Worker count only changes scheduling. A hot single tuple still maps to one slot. Test this case before increasing concurrency. Keep the existing single-file and daily APIs available.

Validate the complete request before submitting groups. An outcome identifies a file and its local ticket or failure. Reconcile uncertain outcomes per owner before replay. A multi-file query observes a vector of pinned file generations. Global atomic writes, a global snapshot, replication and network failover are outside this plan.

## Comparison protocol

- Compare the same data, schema, projections, durability and hardware. Report revision, runtime, build profile, CPU, filesystem, device, worker count and cache conditions. Keep metadata-only open and full `check` separate.
- Run a small deterministic regression workload on every change. For release qualification use 1, 10 and 100 million rows split across enough files to respect engine limits. Include uniform keys, one hot key, missing keys, duplicates, narrow and wide rows, nulls and corrections where supported.
- Compare one worker and 2, 4 and 8 where supported. Separate first query after reopen, fresh guard, warm guard and verified cold device runs. Alternate comparison order. Record sample counts, median, p95 and p99 with enough samples for tails, throughput, CPU, peak RSS, physical I/O, sync count and amplification. Mark unavailable counters explicitly.
- Require reference equality, bounded memory and at least 95% coverage. Run the filesystem failure matrix and client compatibility cases for each advertised capability. A change to sync, integrity, visibility or retry semantics invalidates a speed comparison.
- Retain the reference path when gains are workload-dependent. Do not enable a new default based on a single local run. Establish regression budgets on target hardware. Reuse existing crates and measured kernels before adding a dependency, mapping files or specializing SIMD.

Verified: local 1.18.0 baseline and development scale fixture | Assumptions: cooperative local writers | Check before sharing: hardware, variance and release status.

## Local comparison

[1.22.0 managed reads](stages/managed-reads.md) · [Run instructions](development.md#compare-local-engines)

One local experiment on Apple M5 Max, arm64 Darwin 27.2.0, local APFS, Rust 1.100.1 dist, CPython 3.12.14 and SQLite 3.53.1. The candidate is the managed batch based on `95a4a63`. The reference is the published 1.21.0 archive. Both Rust consumers read and append the other's files. The [driver](../scripts/compare.py) creates 8,192 unique IDs, integer prices, timestamps shuffled within 4,096-row blocks (seed 42) and integer volumes. Input SHA-256 `d281af925f79536e60a71145d07915eb99571e81a870ee443b2f6c1da355c438`. Checks compare complete rows, ordered output and exact OHLCV. No nulls, corrections, competing writers or cache flushes. Device type, background load and physical I/O were uncontrolled.

These are application workflows. [Native Rust](../scripts/compare.rs) materializes typed values. The Python SQLite binding builds tuples. Strict raw append uses the engine's frame and root barriers. SQLite uses one immediate transaction, WAL, synchronous FULL, fullfsync and checkpoint_fullfsync enabled, automatic checkpoints disabled. Ack includes submission through durable return, excluding file and schema creation and final close or checkpoint. Open includes reader initialization and a journal-mode check for SQLite. First read uses that fresh handle, warm reuses the same guard or connection. OHLCV includes opening a single shard or another SQLite reader. No cold-device or pure engine-speed conclusion follows.

Microseconds, median / p95 / p99, 101 samples per cell in two blocks of 51 and 50 with reversed engine order. Nearest-rank tails are sensitive to individual outliers.

| Workflow | 1.21.0 | Candidate | SQLite |
| --- | ---: | ---: | ---: |
| Durable batch | 7919 / 8999 / 10362 | 7068 / 8109 / 8919 | 5990 / 6883 / 6998 |
| Reader open | 73 / 98 / 110 | 75 / 93 / 104 | 393 / 520 / 603 |
| First read | 1043 / 1127 / 1301 | 1043 / 1073 / 1174 | 1855 / 2181 / 2400 |
| Repeated read | 595 / 622 / 646 | 595 / 617 / 644 | 1820 / 2162 / 2398 |
| Timestamp sort | 1370 / 1449 / 1490 | 1360 / 1406 / 1456 | 2627 / 3405 / 3714 |
| OHLCV | 1026 / 1064 / 1125 | 1018 / 1048 / 1082 | 1322 / 1643 / 1860 |

Separate processes measured four requested workers, 512 rows per frame and a one-byte or 8 MiB speculative cap. Each repetition rotates the four variants after warmup. The sequential variant submitted seven prefetches per enabled scan. The scattered timestamp order submitted zero at either cap, on both versions. The candidate avoids idle workers on this path. This sample supports sequential lookahead, with no demonstrated advantage for scattered queries.

| Access | 1.21.0 | Candidate |
| --- | ---: | ---: |
| Sequential, off | 892 / 976 / 1092 | 895 / 992 / 1020 |
| Sequential, on | 471 / 578 / 637 | 491 / 594 / 712 |
| Scattered, off | 2572 / 2784 / 2926 | 2540 / 2701 / 2902 |
| Scattered, on | 2569 / 2693 / 2771 | 2554 / 2680 / 2787 |

A separate candidate run used a 512 MiB pool, 8 MiB cache, 256 KiB sort buffer and 256 MiB temporary quota. First managed scan 1074 / 1148 / 1273, repeated scan 593 / 627 / 677. Four hits and four misses per pair did not establish a latency win over ordinary warm reads. Accounted peak 8,820,320 bytes, cache charge 266,464 bytes, zero after drop. Bounded OHLCV took 1056 / 1093 / 1154. Single-lane external sort took 28185 / 29907 / 31704, including all temporary I/O and output. An earlier unbuffered implementation on the same input took 222660 / 346602 / 405662. Spilling trades latency for a smaller sort buffer.

| Process workload | User / system CPU seconds, both blocks | Largest RSS bytes |
| --- | ---: | ---: |
| 1.21.0 common | 0.4505 / 0.0803 | 10076160 |
| Candidate common | 0.4484 / 0.0774 | 11010048 |
| SQLite common | 1.0669 / 0.3485 | 28426240 |
| 1.21.0 prefetch | 0.6867 / 0.1127 | 8142848 |
| Candidate prefetch | 0.6870 / 0.1011 | 9060352 |
| Candidate managed | 2.6145 / 0.4975 | 11796480 |

Process counters include setup, validation and runtime. All input and output block counters from wait4 were zero. Physical bytes and sync counts remain unavailable. Prefetch counters reported 23,528,960 logical speculative bytes per version. Repeat on the target device before tuning. This regression fixture does not qualify the larger scale matrix.
