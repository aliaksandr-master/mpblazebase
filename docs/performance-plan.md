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
| [1.21.0](stages/1.21.0.md) (development) | Parallel reads, OHLCV, routing policies, indexing, ingestion and client column streams. |

## Experimental paths in 1.21.0

The [development batch](stages/1.21.0.md) groups the following experiments. Each feature records its scope, constraints and acceptance checks. Apply the [release checks](compatibility.md#release-checks) before promotion.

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
| [Optional local transport](features/55-local-transport.md) | Is pipe transfer still dominant after column delivery? |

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
