# MPBlazeBase

An embedded column store for Rust applications that keep time-series data on local disk. Append trades to a single file, partition them by UTC day or split a busy day across shards by exchange and symbol.

Created by [Aliaksandr Master](https://github.com/aliaksandr-master) · [Getting started](docs/getting-started.md) · [User guide](docs/user-guide.md) · [Development](docs/development.md) · [Apache-2.0](LICENSE)

| Where | What to use |
| --- | --- |
| [crates.io](https://crates.io/crates/mpblaze-base/1.21.0) | Add `mpblaze-base = "=1.21.0"` to [your Rust application](docs/getting-started.md#use-the-library-in-your-own-application). |
| [What's new in 1.21.0](docs/stages/1.21.0.md) | Shard policies, parallel reads and OHLCV, reusable indexes, adaptive writes, streaming columns and Apache-2.0. |
| [Performance results](docs/performance-plan.md#shard-scale-run) | Compare strict writes and candle aggregation across eight slots on 1, 10 and 100 million rows. |
| [Next batch on dev](docs/stages/managed-reads.md) | [Share memory](docs/user-guide.md#share-a-memory-budget), sort with temporary files and [publish consistent snapshots](docs/user-guide.md#publish-a-file-for-another-process). See the [SQLite comparison](docs/performance-plan.md#local-comparison). |

**Experimental.** Check [storage limits and verification](docs/stages/1.0.0.md) before relying on a deployment. Each file has its own commit point. Multi-file operations provide neither a global transaction nor a single snapshot across files.

## Six engines in the development build

Run [the six-engine example](clients/rust/examples/multimodel.rs) with `cargo run --example multimodel`. One Rust dependency provides columnar files, KV, strict documents, time series, exact vectors and full text. The [quick guide](docs/multi-model.md) covers storage choices, joins in both directions, sharding, recovery, generated execution and [local measurements](docs/multi-model.md#local-comparison). These APIs are under development in this checkout.

## Try it locally

From the repository root with the [local tools](docs/development.md#local-tools) on APFS or ext4, choose a new file in an existing directory.

```sh
make example FILE=trades.mpart
make inspect FILE=trades.mpart
make check-file FILE=trades.mpart
```

The [Rust example](clients/rust/examples/durable.rs) appends rows and columns, reopens the file and prints four rows. It refuses to overwrite an existing file. `inspect` reads metadata. `check-file` verifies the entire committed prefix. Both diagnostic commands leave the file unchanged.

## Query a sharded day

```sh
make example-shard-queries
make bench-shard-queries
```

The [example](clients/rust/examples/shard_queries.rs) compares ordered reads and candle calculations on the same data. The Rust API uses strict append-only files.

- [Read selected shards](docs/user-guide.md#read-selected-shards) with `ShardedTable::read`. A full routing key selects one slot per day. A partial key searches all slots. Both paths check the predicates and return a deterministic order.
- [Calculate OHLCV](docs/user-guide.md#calculate-shard-ohlcv) with `ShardedTable::ohlcv`. Workers merge partial states for open, high, low, close and volume. A paginated request folds the ordered page instead.

On the [32,768-row local fixture](docs/stages/1.21.0.md#measurement-conditions), adding the symbol to the venue filter reduced file opens from six to two for the same 4,096 results. The unpaginated candle used six partial states instead of merging 24,576 rows. Results depend on placement, skew and workload.

## Tune a workload

| Workload | Start here | Measurement |
| --- | --- | --- |
| A busy UTC day | [Choose a routing policy and reassign lanes](docs/features/47-route-policies.md) without moving files | `make bench-scale` |
| Repeated selective reads | [Reuse verified orders](docs/features/48-index-reuse.md), [skip pages](docs/features/53-page-pruning.md) or [save an index hint](docs/features/54-cold-index.md) | `make bench-selective` |
| Many small writes | [Close a burst on idle](docs/features/51-group-commit.md) and [prepare the next group during sync](docs/features/52-encode-pipeline.md) | `make bench-ingestion` |
| Python or Node.js scans | [Read a page at a time](docs/features/49-stream-pages.md) or [keep typed buffers](docs/features/50-column-buffers.md) | `make bench-python bench-node` |

These paths are opt-in. The [transport experiment](docs/features/55-local-transport.md) retains pipes. Measurements did not isolate copying as the main cost. Shared memory is deferred.

## Choose a workflow

| Task | Guide | Example |
| --- | --- | --- |
| Route by time or by key | [Daily partitions](docs/user-guide.md#route-rows-by-utc-day) and [local shards](docs/user-guide.md#shard-a-utc-day) | `make example-shards ROOT=venues` |
| Share a writer and wait for durability | [Buffered ingestion](docs/user-guide.md#share-a-buffered-owner) | `make example-ingestion FILE=queued.mpart` |
| Update and delete by revision | [Versioned records](docs/user-guide.md#correct-and-delete-records) | `make example-mutations FILE=corrections.mpart` |
| Read keys or project a range | [Read paths](docs/user-guide.md#choose-a-read-path) and [MultiGet](docs/user-guide.md#look-up-many-trades) | `make example-selective` |
| Reuse aggregates across commits | [Saved aggregates](docs/user-guide.md#reuse-saved-aggregates) | `make example-materialized FILE=saved.mpart VIEWS=views.toml` |
| Compact or archive a file | [Compaction](docs/user-guide.md#compact-a-partition) and [sealing](docs/user-guide.md#seal-a-partition) | `make example-sealing FILE=archive.mpart` |

Use new paths for examples. The [Python](clients/python/README.md) and [Node.js](clients/nodejs/README.md) adapters support two fixed Trade profiles through a local Rust executable. Run `make example-python` or `make example-node` with the corresponding runtime. Use `make conformance` to compare all three clients.

## Release stages

Work accumulates on `dev`. A [release](docs/development.md#release-procedure) groups related commits into one reviewed update on `main`. See [compatibility and status](docs/compatibility.md), the [feature list](#features) and the [benchmark protocol](docs/performance-plan.md#comparison-protocol).

| Stage | What the application can do | Target | Status |
| --- | --- | --- | --- |
| [Embedded multi-model queries](docs/stages/multi-model.md) | Join independent engines by key. See the [architecture](docs/architecture/ARCH-002-multi-model.md) and [implementation plan](docs/plan/PLAN-0001-multi-model.md). | Unassigned | 🔵 In progress |
| [Durable storage](docs/stages/1.0.0.md) | Create, append, sync, reopen and scan a typed partition from Rust. | 1.0.0 | 🟡 Experimental |
| [Table routing](docs/stages/1.1.0.md) | Route rows by UTC day and receive a separate append result for each file. | 1.1.0 | 🟡 Experimental |
| [Selective access](docs/stages/1.2.0.md) | Validate ordered writes, look up keys and project filtered ranges on one snapshot. | 1.2.0 | 🟡 Experimental |
| [Compression](docs/stages/1.3.0.md) | Compress independent pages and adapt their size to the data. | 1.3.0 | 🟡 Experimental |
| [Concurrent ingestion](docs/stages/1.4.0.md) | Accept buffered and asynchronous batches with bounded memory and durable retries. | 1.4.0 | 🟡 Experimental |
| [Key replacement](docs/stages/1.5.0.md) | Read one winning record per key on tables that opt into replacement. | 1.5.0 | 🟡 Experimental |
| [Conditional mutations](docs/stages/1.6.0.md) | Patch records and delete individual keys or key intervals safely. | 1.6.0 | 🟡 Experimental |
| [Online compaction](docs/stages/1.7.0.md) | Reclaim space inside the partition while readers and appenders continue. | 1.7.0 | 🟡 Experimental |
| [Sealed partitions](docs/stages/1.8.0.md) | Finalize historical data as verified read-only partitions. | 1.8.0 | 🟡 Experimental |
| [Alternative access paths](docs/stages/1.9.0.md) | Search a second sort order and skip work for repeated filters and Top-N queries. | 1.9.0 | 🟡 Experimental |
| [Vectorized scans](docs/stages/1.10.0.md) | Run parallel scans and vector kernels with bounded prefetch and scalar fallback. | 1.10.0 | 🟡 Experimental |
| [Parameterized views](docs/stages/1.11.0.md) | Bind reusable named filters and projections from TOML. | 1.11.0 | 🟡 Experimental |
| [Streaming aggregates](docs/stages/1.12.0.md) | Compute counts, totals and ordered aggregates while scanning visible rows. | 1.12.0 | 🟡 Experimental |
| [Compiled views](docs/stages/1.13.0.md) | Generate typed Rust functions for selected row and aggregate views. | 1.13.0 | 🟡 Experimental |
| [Materialized results](docs/stages/1.14.0.md) | Reuse valid aggregate states and recompute only affected groups. | 1.14.0 | 🟡 Experimental |
| [Schema evolution](docs/stages/1.15.0.md) | Add compatible fields online and rebuild incompatible tables explicitly. | 1.15.0 | 🟡 Experimental |
| [Coordinated writers](docs/stages/1.16.0.md) | Submit writes from multiple processes through one fenced partition owner. | 1.16.0 | 🟡 Experimental |
| [Python client](docs/stages/1.17.0.md) | Use the shared storage and query contracts from Python in this repository. | 1.17.0 | 🟡 Experimental |
| [Node.js client](docs/stages/1.18.0.md) | Read and write the same partition from Node.js without numeric precision loss. | 1.18.0 | 🟡 Experimental |
| [Client MultiGet](docs/stages/1.19.0.md) | Read many Trade keys through one client request and one Rust snapshot. | 1.19.0 | 🟡 Experimental |
| [Sharded writes](docs/stages/1.20.0.md) | Route a day by immutable key attributes and publish independent files in parallel. | 1.20.0 | 🟡 Experimental |
| [Local performance and sharding](docs/stages/1.21.0.md) | Schedule shards, compute candles, reuse indexes, batch writes and stream columns. | 1.21.0 | 🟡 Experimental |
| [Managed reads and file performance](docs/stages/managed-reads.md) | Bound concurrent reads and compare local storage paths. | Unassigned | 🔵 In progress |
| [Retention at compaction](docs/stages/ttl.md) | Preview expiry, apply rules on rewrite and [recover TTL deletions](docs/features/57-ttl.md#restore-deleted-rows) within each rule's window. | Unassigned | 🔵 In progress |

## Features

Each feature links to its contract, examples and [implementation evidence](docs/compatibility.md#recording-progress). Planned work stays in the [backlog](docs/performance-plan.md#backlog) until a release batch is selected.

| Feature | Description | First target | Implementation status |
| --- | --- | --- | --- |
| [Cross-engine queries and relationships](docs/features/58-multi-model.md) | Link columnar, KV, document, time-series, vector and full-text sources with explicit cardinality and placement. | Unassigned | 🔵 In progress |
| [Typed records and schemas](docs/features/01-schema.md) | Define field IDs, types, keys, version order and the schema fingerprint. | 1.0.0 | 🟡 Experimental |
| [Storage profiles](docs/features/03-storage.md) | Select buffered, mapped or direct I/O from verified filesystem capabilities. | 1.0.0 | 🟡 Experimental |
| [Columnar pages and codecs](docs/features/04-layout.md) | Store typed columns in independently encoded pages with extensible codec chains. | 1.0.0 | 🟡 Experimental |
| [Atomic commits and recovery](docs/features/05-commit.md) | Publish copy-on-write roots and recover the last durable partition snapshot. | 1.0.0 | 🟡 Experimental |
| [Buffered and batch writes](docs/features/06-write.md) | Submit ordered or unordered batches with explicit acceptance and durability guarantees. | 1.0.0 | 🟡 Experimental |
| [Administration and CLI](docs/features/19-maintenance.md) | Inspect, verify, synchronize, optimize and rebuild tables through one control surface. | 1.0.0 | 🟡 Experimental |
| [Native columnar insert](docs/features/22-columnar-insert.md) | Write typed columns directly while preserving nulls, offsets and buffer ownership. | 1.0.0 | 🟡 Experimental |
| [Columnar batch reader](docs/features/32-batch-reader.md) | Project filtered batches or stream physically ordered full snapshots. | 1.0.0 | 🟡 Experimental |
| [Partition files and routing](docs/features/02-partition.md) | Route a timestamp key to one file per UTC day under a pinned directory. | 1.1.0 | 🟡 Experimental |
| [Table configuration](docs/features/12-configuration.md) | Generate and validate the TOML contract and reload the request limit. | 1.1.0 | 🟡 Experimental |
| [Indexed scans and filtering](docs/features/09-scan.md) | Filter half-open identity ranges and return fields in projection order. | 1.2.0 | 🟡 Experimental |
| [Pre-sorted insert](docs/features/23-sorted-insert.md) | Validate column fragments and preserve the supplied row order. | 1.2.0 | 🟡 Experimental |
| [Ordered append fast path](docs/features/25-append-path.md) | Require the first new sort tuple to exceed the committed maximum. | 1.2.0 | 🟡 Experimental |
| [Selection vectors](docs/features/33-selection.md) | Read matching positions within each projected batch. | 1.2.0 | 🟡 Experimental |
| [Page offset index](docs/features/34-page-index.md) | Locate pages of projected columns from selected physical row positions. | 1.2.0 | 🟡 Experimental |
| [MultiGet](docs/features/36-multiget.md) | Resolve many keys in one snapshot and return results in caller order. | 1.2.0 | 🟡 Experimental |
| [Adaptive granularity](docs/features/24-granularity.md) | Choose row group boundaries using row counts and uncompressed byte estimates. | 1.3.0 | 🟡 Experimental |
| [Sparse serialization](docs/features/28-sparse.md) | Store exceptions to a repeated default while preserving explicit nulls. | 1.3.0 | 🟡 Experimental |
| [Adaptive codec selection](docs/features/31-adaptive-codecs.md) | Choose a permitted encoding per page using measured size and a bounded candidate list. | 1.3.0 | 🟡 Experimental |
| [Concurrent Rust access](docs/features/07-concurrency.md) | Share immutable snapshots and bound writer queues across sync and async APIs. | 1.4.0 | 🟡 Experimental |
| [Out-of-order buffering](docs/features/26-reorder.md) | Reorder bounded input and route late rows to separate runs without dropping them. | 1.4.0 | 🟡 Experimental |
| [Batch deduplication](docs/features/27-retry.md) | Recognize retries of the same durable batch within an explicit retention window. | 1.4.0 | 🟡 Experimental |
| [Versioned updates and deletes](docs/features/08-mutations.md) | Resolve replacements, conditional updates and deletions by version. | 1.5.0 | 🟡 Experimental |
| [Range deletes](docs/features/30-range-delete.md) | Hide older versions in a half-open key interval with one versioned marker. | 1.6.0 | 🟡 Experimental |
| [Online compaction](docs/features/10-compaction.md) | Merge covered ranges while preserving concurrent writes and pinned snapshots. | 1.7.0 | 🟡 Experimental |
| [Write amplification control](docs/features/29-amplification.md) | Budget maintenance traffic and report physical work per logical byte. | 1.7.0 | 🟡 Experimental |
| [Vertical compaction](docs/features/42-vertical.md) | Resolve winners once and merge wide records one column group at a time. | 1.7.0 | 🟡 Experimental |
| [Partition sealing](docs/features/11-seal.md) | Finalize immutable partitions with exact statistics and verified content hashes. | 1.8.0 | 🟡 Experimental |
| [Lightweight projections](docs/features/35-projections.md) | Search alternative sort orders through generation-bound row references. | 1.9.0 | 🟡 Experimental |
| [Query condition cache](docs/features/37-condition-cache.md) | Reuse proven negative filter results for unchanged ranges. | 1.9.0 | 🟡 Experimental |
| [Dynamic Top-N pruning](docs/features/38-top-n.md) | Skip ranges that cannot beat the current result threshold. | 1.9.0 | 🟡 Experimental |
| [SIMD kernels](docs/features/14-kernels.md) | Select vectorized kernels per CPU while preserving scalar results and file portability. | 1.10.0 | 🟡 Experimental |
| [Parallel scans](docs/features/39-parallel.md) | Split a snapshot into independent ranges and merge results in requested order. | 1.10.0 | 🟡 Experimental |
| [Compressed execution](docs/features/40-encoded.md) | Run compatible operations on encoded columns with a decoded fallback. | 1.10.0 | 🟡 Experimental |
| [Adaptive prefetch](docs/features/41-prefetch.md) | Schedule bounded reads using observed access patterns and cancellation. | 1.10.0 | 🟡 Experimental |
| [Parameterized views](docs/features/15-views.md) | Bind typed parameters and share optimized query plans across readers. | 1.11.0 | 🟡 Experimental |
| [Aggregate views](docs/features/16-aggregates.md) | Fuse filters and mergeable aggregates with exact visibility and defined numeric semantics. | 1.12.0 | 🟡 Experimental |
| [Ahead-of-time compilation](docs/features/17-codegen.md) | Generate typed Rust functions for regular and aggregate views from TOML. | 1.13.0 | 🟡 Experimental |
| [Materialized results](docs/features/18-materialization.md) | Reuse validated aggregate states and recompute only affected groups when safe. | 1.14.0 | 🟡 Experimental |
| [Schema evolution](docs/features/13-migration.md) | Keep compatible readers running across additive changes and plan explicit rebuilds. | 1.15.0 | 🟡 Experimental |
| [Multi-process coordination](docs/features/20-processes.md) | Enable coordinated writers only on explicitly qualified storage profiles. | 1.16.0 | 🟡 Experimental |
| [Language bindings](docs/features/21-bindings.md) | Expose the same Rust plans to Python and Node.js without losing numeric precision. | 1.17.0 | 🟡 Experimental |
| [Ordered client lookups](docs/features/43-client-multiget.md) | Read many Trade keys through one client request and one Rust snapshot. | 1.19.0 | 🟡 Experimental |
| [Local hash shards](docs/features/44-shard-writes.md) | Route a day by immutable key attributes and publish independent files in parallel. | 1.20.0 | 🟡 Experimental |
| [Shard pruning and merge](docs/features/45-shard-reads.md) | Prune routes and merge ordered reads under one worker budget. | 1.21.0 | 🟡 Experimental |
| [Parallel partial aggregates](docs/features/46-shard-aggregates.md) | Reduce local aggregates across selected shards with deterministic results. | 1.21.0 | 🟡 Experimental |
| [Versioned route policies](docs/features/47-route-policies.md) | Extend route policies and rebalance local work without changing data placement. | 1.21.0 | 🟡 Experimental |
| [Generation-aware indexes](docs/features/48-index-reuse.md) | Reuse verified index work across snapshots and extend safe append prefixes. | 1.21.0 | 🟡 Experimental |
| [Snapshot-bound cursors](docs/features/49-stream-pages.md) | Deliver the first client page without materializing the full result. | 1.21.0 | 🟡 Experimental |
| [Borrowed and owned columns](docs/features/50-column-buffers.md) | Expose typed column batches without allocating an object for every row. | 1.21.0 | 🟡 Experimental |
| [Bounded adaptive batching](docs/features/51-group-commit.md) | Coalesce small buffered writes within explicit latency and memory limits. | 1.21.0 | 🟡 Experimental |
| [Parallel codec preparation](docs/features/52-encode-pipeline.md) | Reuse bounded buffers and overlap column preparation with prior durable I/O. | 1.21.0 | 🟡 Experimental |
| [Page bounds and Bloom filters](docs/features/53-page-pruning.md) | Skip impossible page reads using verified bounds and optional membership filters. | 1.21.0 | 🟡 Experimental |
| [Persisted index hints](docs/features/54-cold-index.md) | Load an optional verified index on reopen and rebuild stale acceleration data. | 1.21.0 | 🟡 Experimental |
| [Negotiated buffer transport](docs/features/55-local-transport.md) | Shared memory deferred after measuring column delivery over pipes. | Unassigned | ⚪ Planned |
| [Managed memory and page cache](docs/features/56-managed-reads.md) | Share reservations across reads and evict pinned-snapshot pages. | Unassigned | 🔵 In progress |
| [Bounded ordering](docs/features/45-shard-reads.md#bounded-shard-pages) and [candles](docs/features/46-shard-aggregates.md#bounded-candles) | Limit fixed-width sort runs and stream paginated OHLCV. | Unassigned | 🔵 In progress |
| [Independent snapshots](docs/features/07-concurrency.md#publish-an-independent-snapshot) | Verify a new read-only file while retaining writer ownership. | Unassigned | 🔵 In progress |
| [TTL rules](docs/features/57-ttl.md) | Declare retention in [table TOML](docs/features/57-ttl.md#declare-rules-in-mpblazetoml) or Rust. Expire rows automatically, recover deletions or reset columns. | Unassigned | 🔵 In progress |

**Status** · ⚪ Planned · 🔵 In progress · 🟡 Experimental · 🟢 Ready · 🟣 Stable

## License

MPBlazeBase and the bundled Python and Node.js clients are licensed under the [Apache License, Version 2.0](LICENSE). See [NOTICE](NOTICE) for attribution.

The crates.io releases through 1.20.0 used MIT. Copies already distributed under MIT, including earlier Git snapshots, retain their original terms.
