# Embedded engines in Rust

[Roadmap](../README.md#features) · [Stage](stages/multi-model.md) · [Feature](features/58-multi-model.md) · [Plan](plan/PLAN-0001-multi-model.md)

**Experimental in 2.0.0.** Add `mpblaze-base = "=2.0.0"` under `[dependencies]` for all six engines. From the source tree, run [the complete example](../clients/rust/examples/multimodel.rs) with `cargo run --example multimodel`. It creates private temporary files, verifies a ranked result, runs generated and dynamic joins and publishes a derived view. No daemon or runtime configuration is needed.

## Choose a store

| Data | Entry point | Storage and read path |
|---|---|---|
| Opaque bytes | [`kv::Store::open`](../src/kv.rs) | Ordered in-memory map with shared values. A strict partition log records puts and deletes. `multi_get` keeps repeated slots and misses. `range` is half open. |
| Strict JSON | [`doc::Collection::open`](../src/doc.rs) | A closed schema binds each directory. Store the JSON text, validate on input and rebuild typed rows and optional equality indexes at open. |
| Ticks | [`timeseries::Series::open`](../src/timeseries.rs) | Sortable instrument, UTC nanoseconds and sequence identify a tick. Correct by rewriting that key. Read a range, an ASOF match or [OHLCV windows](../src/timeseries/windows.rs). |
| Dense embeddings | [`vector::Database::open`](../src/vector/database.rs) | Separate vector and JSON partitions. Contiguous matrices by dimension with cached squared norms. Exact top-k scans matching dimensions and combines bounded heaps. |
| Searchable text | [`fulltext::Index::open`](../src/fulltext.rs) | Durable UTF-8 plus in-memory positional postings. Search terms or contiguous phrases with BM25. `Projection` borrows a typed string field. |
| Columnar data | [`engine::Local`](../src/engine.rs) | Existing analyst partitions, codecs and snapshots. Bind a field ID without rewriting files. |

Use an existing parent directory and one distinct path per owner. Opening a new path creates an engine. Keep the handle open across requests. Treat an unexpected missing directory as a recovery incident before calling a create-or-open API. Use cooperative owners on a qualified local filesystem.

```rust
use mpblaze_base::kv::{Change, Store};

fn write_and_read(path: &std::path::Path) -> mpblaze_base::Result<()> {
    let mut db = Store::open(path)?;
    db.write(&[Change::Put(b"a", b"one"), Change::Put(b"b", b"two")])?;
    db.compare_exchange(Change::Put(b"a", b"new"), Some(b"one"))?;
    assert_eq!(db.get(b"a"), Some(b"new".as_slice()));
    Ok(())
}
```

### Documents and vectors

```rust
use mpblaze_base::doc::{Collection, Field, Schema, Type, Value};

let schema = Schema::new(1, vec![
    Field::required("name", Type::String),
    Field::optional("active", Type::Bool).nullable(),
])?;
let mut docs = Collection::open("instruments", schema, &["active"])?;
docs.put(b"Cu", br#"{"name":"Copper","active":true}"#)?;
let allowed = docs.filter("active", &Value::Bool(true))?;
```

Presence and nullability are independent. Objects reject unknown and duplicate fields at all depths. Array elements have one declared type. Invalid rows reject the local write batch. Use `migrate` to copy a compatible schema extension to an empty destination or `rebuild` to switch text analyzers. Each copy must fit a single KV batch.

```rust
use mpblaze_base::vector::{Database, Key, Metric, Search};

let mut db = Database::open("embeddings")?;
db.upsert(Some(Key::new(b"Cu")?), &[1.0, 0.5], "null")?;
let generated = db.upsert(None, &[0.2, 0.1], r#"{"source":"feed"}"#)?;
let top = db.search_where(&[1.0, 0.0], Search::new(Metric::Cosine, 5),
    |k| allowed.binary_search_by(|id| id.as_slice().cmp(k.as_bytes())).is_ok())?;
```

Keys preserve 1 to 16 bytes. An omitted key requests a UUIDv7. Any single JSON value is valid, including `null`. Keep strict metadata in `doc` with the same key. Only the metadata commit exposes the corresponding vector. Replacing a key may change dimensions in an unbound database. Use `open_space` to require the same model, dimension and metric on every open. Dot and cosine use inclusive minimum scores. Euclidean distance uses an inclusive maximum. Cosine is zero for a zero norm. Ties use ascending key bytes. Filter eligibility **before** limiting either ranking. `fulltext::fuse` combines two explicit candidate lists by reciprocal rank, so candidate depth affects the result.

## Link stores

Register existing handles in `catalog::Catalog`. Bind binary keys, UTF-8 or 8-byte big-endian integers. Register `keyed` for primary keys, `documents` for typed foreign keys, `series` for instrument IDs, `vectors` for point IDs, `analyst` for a column or `sharded` for routed key stores. `register` accepts a custom pinned scan with explicit contract and coverage hashes. Pins are acquired independently. A catalog holds read borrows and analyst guards until drop.

```rust
use mpblaze_base::{
    catalog::{Catalog, Codec},
    relations::{Limits, spec::Link},
};

let mut c = Catalog::default();
c.series("trades", &series)?;
c.keyed("docs", docs.store(), Codec::U64)?;
let link = Link::parse("left='trades'\nright='docs'\ncardinality='N:1'")?;
let stats = c.execute(&link, Limits::default(), |left, right| {
    // Resolve the projected payload by primary key only for matching records.
    println!("{left:?} {right:?}");
    Ok(())
})?;
println!("{:?}", stats.plan);
```

This snippet uses documents keyed by instrument ID, as in the complete example. Use a separate alias for a different field of the same table. The supported TOML input is a flat [link](../src/relations/spec.rs) with `left`, `right`, `kind`, `cardinality` and `algorithm`. The larger [catalog example](features/58-multi-model.md#catalog-example) describes a future configuration file.

- Direct joins support inner, left, right, full, semi, anti and explicit cross products. Null keys do not match. `reversed` exchanges endpoints and preserves outer semantics. Semi and anti project only one side. Declare a new direction for those.
- Declare `1:1`, `1:N`, `N:1` or `unconstrained` for equality. Use `Catalog::bridge` with `N:M`, unique endpoint keys and explicit distinct edge pairs. A missing side is `None`. `relations::join_filtered` separates ON predicates from post-join filtering.
- Auto can probe a unique keyed right side for left-driven joins. Hash, sorted and nested strategies operate on materialized columns. A forced `lookup` requires a supported catalog index. `relations::combine` supports concatenation, sorted merge and set operations. `Store::merge` applies insert, update or upsert preconditions.
- `Limits` bounds logical join input and operator memory, output count and cancellation. Source caches, scan internals, allocator overhead and callback output are separate. A failed callback or cancellation may leave a consumed prefix. Never publish that prefix as a complete refresh.
- `Link::generate` produces a Rust call with constant options and a binding check. Compare the [compiled fixture](../clients/rust/examples/compiled/link.rs) with `cargo run --example multimodel -- generate` after formatting. A changed schema invalidates the call. N:M uses the dynamic bridge API.
- For denormalization, build one unique destination key per joined row. Pass a complete result to [`Materialized::refresh`](../src/denormalize.rs). Start with `Catalog::coverage` and incorporate every external predicate, projection version, edge set, limit and expiry boundary. `current` rejects a different fingerprint. Full refresh publishes a verified generation by replacing one manifest. Previous generations remain available.

## Placement and recovery

[`routing::Layout`](../src/routing.rs) maps each slot to an existing root. Hash the whole key or a prefix of 1 to 16 bytes, or split first-byte ranges. `Sharded::open`, `open_documents`, `open_text`, `open_series` and `open_day` persist the binding. Keep placement stable when changing worker and per-device limits. `Sharded<Index>::search` uses global corpus statistics. Use `Database::open_placed` for an ordered list of vector roots and `set_workers` for its independent limit. Vector and analyst workers have their own schedulers.

KV accepts nonempty keys up to 65,535 bytes. A batch charges key and value lengths plus 128 bytes per row, at most 32 MiB and 100,000 distinct keys. Segment rollover is independent of the physical shard count. Check all per-shard outcomes after parallel writes. Reopen after an uncertain I/O outcome and reconcile keys. There is no global write transaction, automatic referential integrity or coordinated cross-file snapshot.

Live KV data, document indexes, text postings and dense matrices must fit RAM. Reopening replays active segments. `Store::compact` verifies a checkpoint before switching the replay chain. Keep old files and abandoned generations for offline maintenance. There is no online garbage collection or incremental view maintenance. The existing columnar file profiles are unchanged. The new directories require the new Rust APIs. Python, Node.js and the CLI retain their existing workflows.

## Local comparison

Run [`cargo run --profile dist --example measure_models`](../clients/rust/examples/measure_models.rs). One local Apple Silicon run used 256 probes against 4,096 eight-byte keys, 32-byte values and 256 matches. Each algorithm had one warm-up and 21 timed iterations. Timing includes catalog execution and the result checksum, excluding source registration and disk writes.

| Plan | Median | p95 | Logical bytes |
|---|---:|---:|---:|
| Lookup | 50 us | 55 us | 32,856 |
| Sorted | 164 us | 199 us | 520,192 |
| Hash | 351 us | 412 us | 552,960 |
| Nested | 1,970 us | 2,193 us | 520,192 |

One strict 4,096-row insert took 13.1 ms, one replacement 11.4 ms and replay of both batches 24.3 ms. These are individual local samples. They establish neither a production capacity nor a multi-device speedup.

Verified: [catalog](../src/catalog.tests.rs), [routing](../src/routing.tests.rs), [operators](../src/relations.tests.rs), [vector recovery](../src/vector/mod.tests.rs), [materialization](../src/denormalize.tests.rs) and the examples above | Assumptions: cooperative local access and sufficient RAM | Check before sharing: release version and target hardware.
