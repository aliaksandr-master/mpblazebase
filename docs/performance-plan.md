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

## Sequence

| Target | Question to resolve |
| --- | --- |
| [1.19.0](stages/1.19.0.md) | Client MultiGet · Can one RPC and one snapshot replace repeated point reads? |
| [1.20.0](stages/1.20.0.md) | Sharded writes · Can independent UTC files progress in parallel at equal durability? |
| [1.21.0](stages/1.21.0.md) | Parallel shard queries · How many file opens and page reads can complete predicates avoid? |
| [1.22.0](stages/1.22.0.md) | Shard aggregates · Can local partials reduce merge traffic without changing numeric results? |
| [1.23.0](stages/1.23.0.md) | Route policies and ownership · Can a hot route move between owners without moving data? |
| [1.24.0](stages/1.24.0.md) | Reusable indexes · How much verified work survives a new guard or append? |
| [1.25.0](stages/1.25.0.md) | Streaming client pages · How much data is read before a caller can stop? |
| [1.26.0](stages/1.26.0.md) | Column buffers · How much time and memory go to object conversion? |
| [1.27.0](stages/1.27.0.md) | Adaptive group commit · What grouping meets the measured tail-latency budget? |
| [1.28.0](stages/1.28.0.md) | Pipelined encoding · Can encoding overlap sync within the same CPU and byte limits? |
| [1.29.0](stages/1.29.0.md) | Page pruning · Which predicates benefit on first use and under skew? |
| [1.30.0](stages/1.30.0.md) | Cold index startup · Does faster first lookup justify metadata write cost? |
| [1.31.0](stages/1.31.0.md) | Optional local transport · Is pipe transfer still dominant after column delivery? |

## Local placement and ownership

Start with stable logical slots and a separate pinned daily root per slot. Hash immutable key components such as exchange and symbol together. UTC day selects a file inside the slot. Worker count only changes scheduling. A hot single tuple still maps to one slot. Test this case before increasing concurrency. Keep the existing single-file and daily APIs available.

Validate the complete request before submitting groups. An outcome identifies a file and its local ticket or failure. Reconcile uncertain outcomes per owner before replay. A multi-file query observes a vector of pinned file generations. Global atomic writes, a global snapshot, replication and network failover are outside this plan.

## Comparison protocol

- Compare the same data, schema, projections, durability and hardware. Report revision, runtime, build profile, CPU, filesystem, device, worker count and cache conditions. Keep metadata-only open and full `check` separate.
- Run a small deterministic regression workload on every change. For release qualification use 1, 10 and 100 million rows split across enough files to respect engine limits. Include uniform keys, one hot key, missing keys, duplicates, narrow and wide rows, nulls and corrections where supported.
- Compare one worker and 2, 4 and 8 where supported. Separate first query after reopen, fresh guard, warm guard and verified cold device runs. Alternate comparison order. Record sample counts, median, p95 and p99 with enough samples for tails, throughput, CPU, peak RSS, physical I/O, sync count and amplification. Mark unavailable counters explicitly.
- Require reference equality, bounded memory and at least 95% coverage. Run the filesystem failure matrix and client compatibility cases for each advertised capability. A change to sync, integrity, visibility or retry semantics invalidates a speed comparison.
- Retain the reference path when gains are workload-dependent. Do not enable a new default based on a single local run. Establish regression budgets on target hardware. Reuse existing crates and measured kernels before adding a dependency, mapping files or specializing SIMD.

Verified: local 1.18.0 baseline | Assumptions: cooperative local writers | Check before sharing: hardware, variance and release status.
