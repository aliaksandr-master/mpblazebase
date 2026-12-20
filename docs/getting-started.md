# Getting Started

[MPBlazeBase](../README.md) · [User Guide](user-guide.md) · [Rust API example](../clients/rust/examples/durable.rs)

Create a local trade log, append two trades, close the writer and read both trades back. This guide covers the experimental 1.22.0 release. It runs inside your Rust process. One regular file holds one append-only partition.

## Before you start

Use Rust 1.100 or later with a native C compiler. The repository pins Rust 1.100.1. Choose an existing directory on local APFS on macOS or ext4 on Linux. The writer checks the filesystem. The [verification record](stages/1.0.0.md#local-verification) describes which machines have actually run the tests.

Use a new file name for each example. Creation never replaces an existing file. Only a writer that has released its handle can be followed by an independent reader or CLI inspection.

## Try the repository example

With GNU Make and the [local build prerequisites](development.md#local-tools), run these commands from the repository root in order.

```sh
make example FILE=trades.mpart
make inspect FILE=trades.mpart
make check-file FILE=trades.mpart
```

The [example](../clients/rust/examples/durable.rs) first commits two rows with ID 7. It streams that snapshot, then writes two columns containing IDs 9 and 3. The first snapshot still sees two rows. After reopening, the program prints four rows sorted by trade ID.

```text
[[U64(3), I64(92)], [U64(7), I64(100)], [U64(7), I64(105)], [U64(9), I64(111)]]
```

Both commands report partition 7, generation 2 and four rows. `inspect` reads metadata. `check` also reads and verifies the committed data. For this fresh example both should exit successfully. Keep the file if you want to explore it. To repeat the example, use a fresh name in all three commands.

## Try a daily table

The [experimental 1.1.0 example](../clients/rust/examples/daily.rs) uses the source checkout. Choose a directory name that does not exist. The example creates the directory, writes `mpblaze.toml` and submits rows one nanosecond apart across UTC midnight.

```sh
make example-table ROOT=trades
make route ROOT=trades NS=-1
make route ROOT=trades NS=0
make check-file FILE=trades/1970/01/01.mpart
```

| Unix nanoseconds | Partition ID | Path under `trades` |
| --- | --- | --- |
| `-1` | `19691231` | `1969/12/31.mpart` |
| `0` | `19700101` | `1970/01/01.mpart` |

`route` reads the saved settings and computes a path even if the file is absent. `check-file` verifies the file itself. Each day commits independently. See [handling partial success](user-guide.md#route-rows-by-utc-day) and [platform limits](stages/1.1.0.md#compatibility-and-limits).

## Find a trade or read a price range

Run `make example-selective`. The [example](../clients/rust/examples/selective.rs) creates a temporary partition. ID 7 occurs once and both requests for it return the same trade. ID 42 is missing. ID 8 occurs twice and returns `Conflict`. Filtering timestamps in `[15, 30)` yields four prices in venue and time order. See [selective queries](user-guide.md#select-rows-and-fields) for the key and projection APIs.

## Try page compression

Choose a new file. Grouped files require a 1.3.0 reader even when every page in a particular write stays raw.

```sh
make example-compression FILE=grouped.mpart
make check-file FILE=grouped.mpart
make bench-compression
```

The [example](../clients/rust/examples/compression.rs) writes 65,537 rows in one commit. Expect 65 groups, including the final one-row group. The benchmark compares logical hashes with the raw profile. See [setting up codecs](user-guide.md#compress-column-pages).

## Try buffered ingestion

Choose a fresh path for the journal. Run these commands from the repository root.

```sh
make example-ingestion FILE=queued.mpart
make check-file FILE=queued.mpart
```

Look for three rows and one retry hit in the example output. The [example](../clients/rust/examples/ingestion.rs) submits three batches and repeats one after reopening. The checker verifies the rows and receipts together. See [sharing a buffered owner](user-guide.md#share-a-buffered-owner) before choosing queue limits or a retry window.

## Keep one price per key

Use a fresh filename for the versioned profile.

```sh
make example-replacement FILE=prices.mpart
make check-file FILE=prices.mpart
```

The [example](../clients/rust/examples/replacement.rs) shows price 120 on the earlier snapshot and 90 after a new commit. The checker reports `physical_rows=4 visible_keys=1`. See [replacement rules](user-guide.md#replace-rows-by-revision) before choosing a revision field.

## Correct and remove trades

Use a fresh path for the strict mutation profile.

```sh
make example-mutations FILE=corrections.mpart
make check-file FILE=corrections.mpart
```

The [example](../clients/rust/examples/mutations.rs) patches trade 7 to 90 and deletes trades in `[7, 9)`. A stale patch returns `Conflict`. An older revision of trade 8 stays hidden. After reopening, only trade 9 is visible. The checker counts six physical operations, including the deletion marker. See [conditional writes](user-guide.md#correct-and-delete-records).

## Use the library in your own application

Add this entry under `[dependencies]` in the application's `Cargo.toml`. The package uses a hyphen and the Rust import uses an underscore.

```toml
mpblaze-base = "=1.22.0"
```

To use a local checkout instead, put the repository beside your binary project and use `mpblaze-base = { path = "../mpblazebase" }`. There is no server to start.

Put this complete program in `src/main.rs`. The price is an integer number of ticks. Field IDs stay fixed across opens. The application supplies the same table ID, partition number and schema every time.

```rust
use mpblaze_base::{
    Result,
    accelerators::{FileFactory, FileOptions},
    concurrency::Snapshots,
    engine::{Cell, Local},
    query::{Query, Reader},
    schema::{DataType, Direction, Field, Record, SortKey},
    write::{Batch, Writer},
};
use std::path::Path;

fn main() -> Result<()> {
    let path = Path::new("first-trades.mpart");
    let field = |id, name: &str, ty: &str| Field {
        id,
        name: name.into(),
        data_type: DataType { name: ty.into(), parameters: vec![] },
        nullable: false,
        codecs: vec![],
        historical_default: None,
    };
    let schema = Record {
        name: "Trade".into(),
        version: 1,
        fields: vec![field(1, "trade_id", "u64"), field(2, "price_ticks", "i64")],
        key_fields: vec![1],
        sort_key: vec![SortKey { field: 1, direction: Direction::Ascending }],
        revision_field: None,
        schema_hash: vec![],
        contract_hash: vec![],
    };
    let mut options = FileOptions::append_only([42; 16], 7, schema);
    {
        let file = Local.create_file(path, &options)?;
        let ticket = file.accept(Batch::durable(vec![
            vec![Cell::U64(9), Cell::I64(111)],
            vec![Cell::U64(3), Cell::I64(92)],
        ]))?;
        let progress = file.barrier(ticket)?;
        assert_eq!(progress.durable_through, Some(ticket));
    } // Dropping the writer releases the lock.

    options.storage.read_only = true;
    let file = Local.open_file(path, &options)?;
    let guard = file.snapshot()?;
    let query = Query::all(file.schema());
    let rows = file.read(&guard, &query)?.collect::<Result<Vec<_>>>()?;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0], vec![Cell::U64(3), Cell::I64(92)]);
    println!("{rows:?}");
    Ok(())
}
```

Run `cargo run` from your application directory. Expect `[[U64(3), I64(92)], [U64(9), I64(111)]]`. Both rows belong to one commit. Reading returns ID 3 first because the schema orders by field 1.

For later runs, replace `Local.create_file(path, &options)?` with `Local.open_file(path, &options)?` in the writer block. Adjust the expected row count if you append again. Repeating the same write adds duplicates. To read without appending, remove the writer block and keep the read-only open.

## Where to go next

- [Write typed columns](user-guide.md#write-rows-or-columns) to avoid constructing one vector per input row.
- [Choose a read path](user-guide.md#choose-a-read-path) based on input order, memory and when you can handle errors.
- [Compact an active partition](user-guide.md#compact-a-partition) using a separate file. Run `make example-compaction FILE=history.mpart` and then `make analyze FILE=history.mpart`. Expect three physical inputs and two retained keys in the example.
- [Seal a new partition](user-guide.md#seal-a-partition) using `make example-sealing FILE=archive.mpart`. Run `make verify-file FILE=archive.mpart` and look for `visible_rows=2` and `verified=true`.
- [Rank trades by price](user-guide.md#rank-rows-and-reuse-a-filter) using `make example-paths FILE=quotes.mpart`. Check for `[2, 1]`, then `[3, 2]` both before and after rebuilding the index.
- [Filter prices and venues](user-guide.md#parallel-scans) with `make example-parallel FILE=parallel.mpart`. Expect 16,384 venue matches and 27,778 price matches. Verify the file with `make check-file FILE=parallel.mpart`.
- [Reload a price filter](user-guide.md#named-views) with `make example-views FILE=prices.mpart VIEWS=views.toml`. Expect `[43]` and then `[42,43]`. Use fresh paths for both files.
- [Group visible trades](user-guide.md#aggregate-visible-trades) with `make example-aggregates FILE=totals.mpart VIEWS=totals.toml`. Expect a sum of 42 on the old snapshot and 25 after a replacement and a deletion.
- [Compile two views](user-guide.md#compile-selected-views) with `make example-codegen FILE=quotes.mpart VIEWS=views.toml`. Use new paths. Expect the generated and dynamic results to agree.
- [Save venue totals](user-guide.md#reuse-saved-aggregates) with `make example-materialized FILE=saved.mpart VIEWS=saved.toml` on two new paths. Expect `reused=2 invalidated=1 decoded=2`.
- [Share a journal](user-guide.md#coordinate-local-processes) with `make example-coordinated ROOT=writers` in a new private directory. Expect `epoch=2 durable=2 fenced=1 retries=1 rows=2`.
- [Add a fee](user-guide.md#change-a-day-schema) with `make example-evolution ROOT=fees` using a new path. Expect `old_fee=NULL new_fee=7`. Run `make schema-diff migrate ROOT=fees` to preview adding a tax.
- [Diagnose an error](user-guide.md#troubleshooting) before retrying a failed write.

## Try batch lookups and sharding

Run `make conformance` for [batched lookups](user-guide.md#look-up-many-trades) in Python and Node.js. Run `make example-shards ROOT=venues` with a fresh path to write and reopen four [local shards](user-guide.md#shard-a-utc-day). Run `make example-shard-queries` to [read two UTC days](user-guide.md#read-selected-shards) in a temporary directory. Compare the [OHLCV result](user-guide.md#calculate-shard-ohlcv) with an ordered scan.

Verified: see the [local verification record](stages/1.0.0.md#local-verification) | Assumptions: cooperative local access | Check before sharing: target storage and toolchain.

## Try the performance optimizations

To test the [1.22.0 Rust APIs](stages/managed-reads.md) from the repository root, run `make test-unit FILTER=engine::memory` for a [shared budget](user-guide.md#share-a-memory-budget) and `make test-integration FILTER=another_process_reads` for a [published snapshot](user-guide.md#publish-a-file-for-another-process). The [three-engine comparison](development.md#compare-local-engines) also requires the retained 1.21.0 archive.

Run `make bench-selective` to compare a fresh index with [reuse and page filters](user-guide.md#reuse-a-verified-index). Run `make bench-ingestion` to compare the [buffered owner settings](user-guide.md#tune-a-buffered-owner) through a durable barrier. For a larger test, `make bench-scale SCALE_ROWS=1000000` provisions eight [range shards](user-guide.md#assign-shard-owners), changes the lane assignment and checks results against an ordered scan. These commands create their own fixtures.

## Try the Python client

With a [prepared interpreter](development.md#python-workflow), run `make example-python`. The [program](../clients/python/example.py) writes an exact decimal, waits for durability, then reopens read-only. See the [Python guide](../clients/python/README.md) for conditional updates.

## Try the Node.js client

With a [prepared Node.js executable](development.md#nodejs-workflow), run `make example-node`. The [program](../clients/nodejs/example.mjs) writes a trade with a BigInt ID, patches its price at revision 5, waits for durability and reads owned batches. See the [Node.js guide](../clients/nodejs/README.md) to use it from an application.
