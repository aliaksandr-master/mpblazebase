# MPBlazeBase

[Getting Started](docs/getting-started.md) · [User Guide](docs/user-guide.md) · [Development and releases](docs/development.md) · [Rust example](clients/rust/examples/durable.rs) · [MIT license](LICENSE)

MPBlazeBase is an embedded Rust column store designed for one file per partition, concurrent appends and optional key-based replacement. The [Rust implementation](src/engine.rs) provides strict and buffered writes with append-only or versioned reads. Version 1.22.0 is experimental. See the [limits and verification record](docs/stages/1.0.0.md) before storing data.

The [Python](clients/python/README.md) and [Node.js](clients/nodejs/README.md) adapters use the same local Rust executable for two fixed Trade profiles. Run `make example-python` or `make example-node` with a prepared runtime. Use `make conformance` to compare all three clients.

## Try it locally

On a supported local filesystem, choose a new path in an existing directory. The [example](clients/rust/examples/durable.rs) writes rows and columns, checks both snapshots and reopens the file.

```sh
make example FILE=trades.mpart
make inspect FILE=trades.mpart
make check-file FILE=trades.mpart
```

The example refuses to replace an existing file. Opening the file and running `inspect` validate the roots and positional descriptor without reading data pages. Use `check` to verify the complete committed prefix. Both diagnostic commands take a shared lock and leave the file unchanged. Run `make help` for the command list and `make ci` for full offline verification.

For ordered input, [stream batches](docs/features/32-batch-reader.md) from a pinned snapshot. Use `prepare_ordered` once per guard to establish physical order. The stream can report errors after earlier batches. For a full decode on every read, set `query.index = Some("full".into())`.

The [experimental 1.1.0 workflow](docs/stages/1.1.0.md) is available in Rust. Run `make example-table ROOT=trades` with a new directory name. The [daily table example](clients/rust/examples/daily.rs) writes two UTC days in one request. Run `make route ROOT=trades NS=0` to resolve the second path from `mpblaze.toml`. Check each partition's outcome before retrying.

Run `make example-selective` for the [1.2.0 Rust example](clients/rust/examples/selective.rs). Reuse one snapshot for [point lookups and projected range scans](docs/stages/1.2.0.md). The first indexed read verifies the entire pinned prefix and builds an in-memory index. Later reads on that snapshot can skip unrelated pages.

Use `make example-compression FILE=grouped.mpart` with a fresh path to try [adaptive groups and page codecs](docs/stages/1.3.0.md). Run `make check-file FILE=grouped.mpart` for codec counts and the decoded size. The original raw profile stays the default.

Use `make example-ingestion FILE=queued.mpart` on a new path to share a [buffered owner](docs/stages/1.4.0.md), capture a barrier and retry a batch after reopening.

Use `make example-replacement FILE=prices.mpart` on a new path to [resolve one row per key](docs/stages/1.5.0.md), pin an older version and verify the winning token after reopening.

Use `make example-mutations FILE=corrections.mpart` to [patch and delete records](docs/stages/1.6.0.md) in a new strict versioned file. Use `make check-file FILE=corrections.mpart` to compare physical changes with visible keys.

Run `make example-compaction FILE=history.mpart` to [rewrite a new partition](docs/stages/1.7.0.md) while an old reader stays active. Preview another pass with `make compact FILE=history.mpart`.

Try `make example-sealing FILE=archive.mpart` to [close a new partition permanently](docs/stages/1.8.0.md). Run `make verify-file FILE=archive.mpart` to verify the logical digest.

Run `make example-paths FILE=quotes.mpart` to [rank trades by price](docs/stages/1.9.0.md), correct a trade and check the same Top-N against a full sort. See the [query guide](docs/user-guide.md#rank-rows-and-reuse-a-filter).

Run `make example-parallel FILE=parallel.mpart` to [compare ordered scans](docs/user-guide.md#parallel-scans) with one and four workers, filter dictionary codes and cancel a cursor.

Run `make example-views FILE=quotes.mpart VIEWS=views.toml` with two new paths to [bind a decimal price filter](docs/user-guide.md#named-views) and reload it without changing a running query.

Run `make example-aggregates FILE=totals.mpart VIEWS=totals.toml` to [group trades by venue](docs/user-guide.md#aggregate-visible-trades) and compare results across a correction and deletion.

Run `make example-codegen FILE=quotes.mpart VIEWS=views.toml` to [compile and run typed views](docs/user-guide.md#compile-selected-views) with a new fixture.

Run `make example-materialized FILE=saved.mpart VIEWS=saved.toml` to [reuse venue totals](docs/user-guide.md#reuse-saved-aggregates) after an append and a deletion.

Run `make example-evolution ROOT=fees` in a new directory to [add a nullable field](docs/user-guide.md#change-a-day-schema) and retain an old snapshot.

Use `make example-coordinated ROOT=writers` to [share one local journal](docs/user-guide.md#coordinate-local-processes), revoke old tickets and retry a batch.

Use [client MultiGet](docs/user-guide.md#look-up-many-trades) to query multiple trade IDs in one snapshot. Run `make example-shards ROOT=venues` in a new directory to [shard a UTC day](docs/user-guide.md#shard-a-utc-day). Run `make example-shard-queries` to [read selected files in parallel](docs/user-guide.md#read-selected-shards). The example also [computes OHLCV](docs/user-guide.md#calculate-shard-ohlcv).

## Release stages

The [performance plan](docs/performance-plan.md) maps the 1.18 measurements to the next targets and defines how to compare them.

Each target adds a usable workflow and retains earlier ones under the [1.x compatibility contract](docs/compatibility.md). The [Rust core](clients/rust/README.md) reaches 1.0.0 independently of [other clients](clients/README.md).

| Stage | What the application can do | Target | Status |
| --- | --- | --- | --- |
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
| [Parallel shard queries](docs/stages/1.21.0.md) | Prune routes and merge ordered reads under one worker budget. | 1.21.0 | 🟡 Experimental |
| [Shard aggregates](docs/stages/1.22.0.md) | Reduce local aggregates across selected shards with deterministic results. | 1.22.0 | 🟡 Experimental |
| [Route policies and ownership](docs/stages/1.23.0.md) | Extend route policies and rebalance local work without changing data placement. | 1.23.0 | ⚪ Planned |
| [Reusable indexes](docs/stages/1.24.0.md) | Reuse verified index work across snapshots and extend safe append prefixes. | 1.24.0 | ⚪ Planned |
| [Streaming client pages](docs/stages/1.25.0.md) | Deliver the first client page without materializing the full result. | 1.25.0 | ⚪ Planned |
| [Column buffers](docs/stages/1.26.0.md) | Expose typed column batches without allocating an object for every row. | 1.26.0 | ⚪ Planned |
| [Adaptive group commit](docs/stages/1.27.0.md) | Coalesce small buffered writes within explicit latency and memory limits. | 1.27.0 | ⚪ Planned |
| [Pipelined encoding](docs/stages/1.28.0.md) | Reuse bounded buffers and overlap column preparation with prior durable I/O. | 1.28.0 | ⚪ Planned |
| [Page pruning](docs/stages/1.29.0.md) | Skip impossible page reads using verified bounds and optional membership filters. | 1.29.0 | ⚪ Planned |
| [Cold index startup](docs/stages/1.30.0.md) | Load an optional verified index on reopen and rebuild stale acceleration data. | 1.30.0 | ⚪ Planned |
| [Optional local transport](docs/stages/1.31.0.md) | Evaluate shared memory only where transfer dominates measured client cost. | 1.31.0 | ⚪ Planned |

## Features

The first target introduces the capability. Each feature page tracks later extensions and [implementation evidence](docs/compatibility.md#recording-progress).

| Feature | Description | First target | Implementation status |
| --- | --- | --- | --- |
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
| [Parallel partial aggregates](docs/features/46-shard-aggregates.md) | Reduce local aggregates across selected shards with deterministic results. | 1.22.0 | 🟡 Experimental |
| [Versioned route policies](docs/features/47-route-policies.md) | Extend route policies and rebalance local work without changing data placement. | 1.23.0 | ⚪ Planned |
| [Generation-aware indexes](docs/features/48-index-reuse.md) | Reuse verified index work across snapshots and extend safe append prefixes. | 1.24.0 | ⚪ Planned |
| [Snapshot-bound cursors](docs/features/49-stream-pages.md) | Deliver the first client page without materializing the full result. | 1.25.0 | ⚪ Planned |
| [Borrowed and owned columns](docs/features/50-column-buffers.md) | Expose typed column batches without allocating an object for every row. | 1.26.0 | ⚪ Planned |
| [Bounded adaptive batching](docs/features/51-group-commit.md) | Coalesce small buffered writes within explicit latency and memory limits. | 1.27.0 | ⚪ Planned |
| [Parallel codec preparation](docs/features/52-encode-pipeline.md) | Reuse bounded buffers and overlap column preparation with prior durable I/O. | 1.28.0 | ⚪ Planned |
| [Page bounds and Bloom filters](docs/features/53-page-pruning.md) | Skip impossible page reads using verified bounds and optional membership filters. | 1.29.0 | ⚪ Planned |
| [Persisted index hints](docs/features/54-cold-index.md) | Load an optional verified index on reopen and rebuild stale acceleration data. | 1.30.0 | ⚪ Planned |
| [Negotiated buffer transport](docs/features/55-local-transport.md) | Evaluate shared memory only where transfer dominates measured client cost. | 1.31.0 | ⚪ Planned |

**Status** · ⚪ Planned · 🔵 In progress · 🟡 Experimental · 🟢 Ready · 🟣 Stable
