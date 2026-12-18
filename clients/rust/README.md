# Rust client

[Getting Started](../../docs/getting-started.md) walks through a complete program. The [User Guide](../../docs/user-guide.md) covers schema design, writes, reads, durability and troubleshooting.

**Experimental** · [First workflow](../../docs/stages/1.0.0.md) · [Client matrix](../README.md)

## Implemented behavior

Use [TradeBridge::options](../../src/engine/host.rs) with [the native fixture](examples/conformance.rs) to exchange append-only and mutable Trade files with [Python](../python/README.md) and [Node.js](../nodejs/README.md). Run `make test-python` for Python alone or `make conformance` for all three clients.

Select [local coordination](../../docs/user-guide.md#coordinate-local-processes) for a shared journal. Run the [producer example](examples/coordinated.rs) with `make example-coordinated ROOT=writers` or exercise the [multi-process test](../../tests/coordinated.rs).

Use [EvolvingDay](../../docs/user-guide.md#change-a-day-schema) for a dedicated UTC day. The [example](examples/evolution.rs) keeps the first snapshot alive while installing a new fee column.

Use the [root Cargo package](../../Cargo.toml), version 1.16.0. The [durable example](examples/durable.rs) and [trade descriptor](examples/trades.rs) show a complete workflow. Run these commands from the repository root with a fresh local path.

```sh
make example FILE=trades.mpart
make check-file FILE=trades.mpart
```

Open through `engine::Local` and `FileOptions::append_only`. Pass `Batch::durable` to `Writer::accept` for rows or `ColumnarWriter::insert_columns` for typed columns. The implementation borrows the input only for the call. Check `Writer::status` and the ticket prefix from `force_sync`. Failed publication may require reconciliation on reopen.

Open checks the file descriptor and active root. Run `mpblaze check FILE` for full verification. A default scan verifies its pinned prefix before returning the iterator. `engine::Rows` builds individual output rows on demand for fixed-width snapshots.

For bounded-memory reads of physically ordered data, call `file.prepare_ordered(&guard)?` and then `file.stream_batches(&guard, &query)?`. Keep the same guard for repeated scans. The initial proof may require one full pass. [Streaming](../../docs/features/32-batch-reader.md) can return an error after yielding batches.

Use `Query::all` and retain the handle and snapshot for the full iteration. Each call to `BatchCursor::next_batch` borrows the output from the cursor. The [tests](../../tests/durable.rs) cover stable ties, nulls, numeric precision, pinned reads and reopen. See the [limits and measured profile](../../docs/stages/1.0.0.md#limits-and-failure-semantics).

### Daily tables

The [experimental 1.1.0 workflow](../../docs/stages/1.1.0.md) uses the source checkout. Run the [daily example](examples/daily.rs) with a new directory name.

```sh
make example-table ROOT=trades
make route ROOT=trades NS=0
```

Generate `config::Settings::daily` from a descriptor with a timestamp key. Use `query::TableFactory` on `engine::Local` to create the table. `engine::DailyTable::load` reopens its saved configuration. `DailyTable::append` returns a separate `RouteOutcome` per UTC day. Preserve successful results when retrying other days. See the [usage guide](../../docs/user-guide.md#route-rows-by-utc-day) and [routing tests](../../tests/routing/daily.rs).

### Selective access

Run `make example-selective` to validate ordered column writes and read projected prices from the same snapshot used for point lookups. The [example](examples/selective.rs) and [tests](../../tests/selective/mod.rs) exercise [1.2.0](../../docs/stages/1.2.0.md). Compare warm and cold index costs with `make bench-selective`.

### Page compression

Run `make example-compression FILE=grouped.mpart` with a new filename. The [example](examples/compression.rs) opts into the [1.3.0 profile](../../docs/stages/1.3.0.md), writes a sparse fee, a constant venue and timestamp deltas, then verifies all values after reopening. See the [compatibility tests](../../tests/compression/mod.rs).

### Concurrent ingestion

Run `make example-ingestion FILE=queued.mpart` to try the [1.4.0 workflow](../../docs/stages/1.4.0.md). The [example](examples/ingestion.rs) shares one publisher across producers. The [integration tests](../../tests/ingestion/mod.rs) poll async reads and writes without a runtime. Run the [shared cases](../conformance/README.md) on every supported version.

### Key replacement

Run `make example-replacement FILE=prices.mpart` on a new file to try the [1.5.0 workflow](../../docs/stages/1.5.0.md). Compare the [standalone example](examples/replacement.rs) with the [versioned daily table](../../tests/routing/versioned.rs). Use `make bench-replacement` to compare full and indexed reads.

### Conditional mutations

Run `make example-mutations FILE=corrections.mpart` on a fresh path for the [1.6.0 workflow](../../docs/stages/1.6.0.md). The [example](examples/mutations.rs) uses a strict local writer. The [tests](../../tests/mutations/mod.rs) compare independent snapshots with a reference map.

### Online compaction

Use a fresh path with `make example-compaction FILE=history.mpart`. The [example](examples/compaction.rs) checks tokens after reopening. The [integration tests](../../tests/compaction/mod.rs) exercise old readers, deletion barriers and space pressure on the [1.7.0 profile](../../docs/stages/1.7.0.md).

### Sealed partitions

Run `make example-sealing FILE=archive.mpart` on a fresh path. The [example](examples/sealing.rs) reopens a verified archive and checks equal keys. See [1.8.0](../../docs/stages/1.8.0.md), [file tests](../../tests/sealing/mod.rs) and [daily routes](../../tests/routing/archive.tests.rs).

### Alternative access paths

Run `make example-paths FILE=quotes.mpart` on a new file to compare [alternate ordering and Top-N](../../docs/stages/1.9.0.md) with full scans. See the [example](examples/paths.rs), [reference tests](../../tests/paths/mod.rs) and [operating guide](../../docs/user-guide.md#rank-rows-and-reuse-a-filter).

### Vectorized scans

Run `make example-parallel FILE=parallel.mpart` with a new path. Compare [dictionary and price filters](examples/parallel.rs) using [one and four workers](../../docs/stages/1.10.0.md). See the [guide](../../docs/user-guide.md#parallel-scans) and [file tests](../../tests/parallel/mod.rs).

### Parameterized views

Run `make example-views FILE=prices.mpart VIEWS=views.toml` with fresh paths. Explain the saved plan with `make explain-view FILE=prices.mpart VIEWS=views.toml NAME=above_price`. See the [example](examples/views.rs), [binding tests](../../tests/named/mod.rs) and [operating guide](../../docs/user-guide.md#named-views).

### Streaming aggregates

Use `make example-aggregates FILE=totals.mpart VIEWS=totals.toml` with two new paths. See the [example](examples/aggregates.rs), [reference tests](../../tests/aggregates/mod.rs) and [operating guide](../../docs/user-guide.md#aggregate-visible-trades).

## Local sharding

Run `make example-shards ROOT=venues` with a new directory. The [example](examples/shards.rs) matches each reopened row to a [logical shard](../../docs/features/44-shard-writes.md).

Use `make example-shard-queries` to [compare serial and parallel reads](examples/shard_queries.rs) and [calculate one OHLCV result](../../docs/user-guide.md#calculate-shard-ohlcv) across those routes. The example creates a separate fixture.

Verified: Rust native client | Assumptions: cooperative local access | Check before sharing: target hardware.

### Compiled views

Run `make example-codegen FILE=quotes.mpart VIEWS=views.toml` with new paths. The [example](examples/codegen.rs) selects two of three definitions. The [consumer](examples/compiled/execute.rs) checks strict execution and fallback on reload. See the [build script](examples/compiled/build.rs), [guide](../../docs/user-guide.md#compile-selected-views) and [generator tests](../../src/engine/named/compiler.tests.rs).

### Materialized results

Run `make example-materialized FILE=saved.mpart VIEWS=saved.toml` with two new paths. See the [example](examples/materialized.rs), [operating guide](../../docs/user-guide.md#reuse-saved-aggregates) and [file tests](../../tests/materialized/mod.rs).
