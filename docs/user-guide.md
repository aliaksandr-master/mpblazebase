# User Guide

For the new Rust APIs in 2.0.0, see [six embedded engines, joins and denormalization](multi-model.md).

[Getting Started](getting-started.md) · [Rust client](../clients/rust/README.md) · [Format and measurements](stages/1.0.0.md) · [Roadmap](../README.md)

MPBlazeBase 2.0.0 is an experimental Rust library with strict and buffered writers. An application owns a file for each partition. A commit adds one or more nonempty batches. Append-only partitions retain duplicates. Versioned partitions expose one winner per key. The CLI inspects and verifies existing files.

The examples below are functions you can add to the [first application](getting-started.md#use-the-library-in-your-own-application). They use its two-field trade schema unless stated otherwise. The [durable example](../clients/rust/examples/durable.rs) combines the operations in one executable.

- [Create and open files](#create-and-open-files)
- [Design a schema](#design-a-schema)
- [Compress column pages](#compress-column-pages)
- [Route rows by UTC day](#route-rows-by-utc-day)
- [Write rows or columns](#write-rows-or-columns)
- [Confirm a commit](#confirm-a-commit)
- [Choose a read path](#choose-a-read-path)
- [Shard a UTC day](#shard-a-utc-day)
- [Read selected shards](#read-selected-shards)
- [Calculate shard OHLCV](#calculate-shard-ohlcv)
- [Inspect and check](#inspect-and-check)
- [Recover after a failure](#recover-after-a-failure)
- [Size and tune a workload](#size-and-tune-a-workload)
- [Troubleshooting](#troubleshooting)

## Create and open files

Use `accelerators::FileFactory` with `engine::Local`. Build `FileOptions::append_only(table_id, partition, schema)` with a 16-byte table ID and a `u64` partition number. Keep those IDs and the schema with your application configuration. A path alone does not identify a partition.

| Task | Call | Contract |
| --- | --- | --- |
| Start a partition | `Local.create_file(path, &options)` | A new regular file in an existing directory. Never replaces an existing path. |
| Resume appends | `Local.open_file(path, &options)` | One exclusive writer. Validates metadata, then synchronizes the file and parent directory. |
| Open a reader | Set `options.storage.read_only = true` before `open_file` | Several handles can share a read lock. A reader cannot confirm a writer's tickets. |
| Look up an unfamiliar file | `mpblaze inspect FILE` | Reports the embedded identity, schema, generation and root slots without caller-supplied options. |

Use the `local` profile with `Access::Positioned` or `Access::Auto`, strict sync and either raw pages or the explicitly enabled grouped profile. Writers require local APFS on macOS or the ext4 driver on Linux. Use a regular file, never a final symlink. Do not rename, unlink or replace a file behind a live handle. The lock protects cooperating access. It does not protect against a process bypassing the protocol.

Lock acquisition is nonblocking. An independent reader, writer or diagnostic command can return `Conflict` while the writer is alive. Share the open `Partition` inside the process and pin snapshots on it to read during appends. A snapshot holds its original prefix while publication continues. Drop cursors, guards and the last handle before independent inspection.

A `Local` open reads the descriptor and selects the newest intact root. It checks compatibility, extent and bounded usage without reading data pages. Opening successfully does not certify earlier writes. Use [check](#inspect-and-check) for that.

### Check capabilities

Before creating a partition, probe the intended file path using the [filesystem API](../src/storage.rs). The parent must exist. This probe does not create the file or reserve the path. Creation still checks access and takes the lock.

```rust
fn supports_durable_writes(path: &str) -> mpblaze_base::Result<bool> {
    use mpblaze_base::{
        engine::LocalFs,
        storage::{Capability, FilesystemFactory},
    };
    let capabilities = LocalFs.capabilities(path)?;
    Ok(capabilities.iter().any(|c| matches!(c, Capability::DurablePublication)))
}
```

For applications managing their **own raw files**, `LocalFs` implements `FilesystemFactory::create` and `Filesystem::open` with a `storage::Profile`. Import `storage::File` for positioned operations. A `read_at` can return fewer bytes than requested. Advance the offset by the actual count and handle EOF. A successful `write_at` covers the entire slice. `set_len` can grow a file but refuses truncation. The local backend uses full file synchronization for both `sync_data` and `sync_all`. Use `LocalFs.sync_parent(path)` to persist the directory entry after creation. Raw writes bypass the partition commit protocol. Never use them to update a partition.

For an open **partition**, check the engine features separately.

Import `accelerators::{Capabilities, Capability}`. Call `file.file_profile()?` for the file revision and feature requirements. Use `file.negotiate(&[Capability::BatchScan])?` to require a capability before processing input. Partitions report `AppendOnly` or `Versioned` according to the file contract. Strict partitions also supply `Uncompressed`, `BatchScan`, `PageOffsetIndex` and `SelectionVector`. A schema with identity fields adds `PointGet` and `MultiGet`. A writable handle also supplies `ColumnarInsert` and `ForceSync`, plus `Presorted` and `OrderedAppend` when a sort key exists outside the MPM1 mutation profile. Unsupported requirements fail explicitly.

Columnar partitions in versions 1.0.0 through 2.0.0 use [file format 2.0](stages/1.0.0.md#file-format-20). The earlier, unreleased format 1 prototype returns `Unsupported`. Keep original files intact. The optional day migration copies into a fresh file. There is no in-place conversion. The [compatibility contract](compatibility.md) distinguishes package versions, file revisions and schema versions.

## Design a schema

Use a nonempty `schema::Record` with a nonblank name and a nonzero version. Declare unique field IDs and unique nonblank names. Row positions follow the field list. Columns are identified by ID. Leave `schema_hash` and `contract_hash` empty to compute them. Read the resulting fingerprints from `file.schema()`. Reopen with the same descriptor, including names and order.

| DataType name | Parameters | Row value | Column values |
| --- | --- | --- | --- |
| `bool` | none | `Cell::Bool(true)` | `Values::Bool(&[true])` |
| `i8`, `i16`, `i32`, `i64`, `i128` | none | Matching signed variant, e.g. `Cell::I32(-7)` | `Values::I32(&[-7])` and corresponding widths |
| `u8`, `u16`, `u32`, `u64`, `u128` | none | Matching unsigned variant, e.g. `Cell::U64(9)` | `Values::U64(&[9])` and corresponding widths |
| `f32`, `f64` | none | `Cell::F32(1.5)` or `Cell::F64(1.5)` | `Values::F32` or `Values::F64` |
| `decimal` | One canonical scale string `"0"` through `"38"` | `Cell::I128(12345)` at scale 2 represents 123.45 | `Values::I128(&[12345])` |
| `timestamp` | `"ns"` | `Cell::I64(1_700_000_000_000_000_001)` | `Values::I64` in nanoseconds |
| `binary` | none | `Cell::Binary(vec![0, 255])` | `Values::Binary { offsets, data }` |
| `utf8` | none | `Cell::Utf8("ABC".into())` | `Values::Utf8 { offsets, data }` |

Set `nullable: true` for fields that accept `Cell::Null`. For raw pages use `codecs: vec![]` or an explicit `"raw"` entry. Keep `historical_default` at `None`. Leave `revision_field` unset for append-only storage. The application supplies decimal coefficients and timestamp units. The writer does not round or rescale input.

- `key_fields` declares identity. It neither deduplicates nor orders rows. Identity fields cannot be nullable.
- `sort_key` defines ascending lexicographic order. NULL sorts first. Equal keys retain input order, including across commits. An empty list preserves append order.
- Use each ID at most once in each list. Floating-point fields cannot participate in either list.

## Replace rows by revision

Use a new file for a dataset such as the latest price by trade ID. Add a non-nullable `u64` field to the existing trade schema, give it a unique ID and set `schema.revision_field = Some(id)`. Declare a nonempty identity in `key_fields` and keep the revision outside it. Then call `FileOptions::versioned(table_id, partition, schema)`. Use those options at both creation and reopen. A plain `FileOptions::append_only` descriptor cannot open the same file. See the [complete Rust example](../clients/rust/examples/replacement.rs).

Supply each full row, including its revision, through the existing row or column API. The winner has the greatest revision, then the latest commit sequence, then the highest original operation index within that commit. Equal revisions are valid. A lower revision can occupy disk space without changing the visible row. For example, key 42 receives these updates.

| Commit | Prices and revisions in input order | Visible price | Token (revision, commit, position) |
| --- | --- | ---: | --- |
| 1 | 120 at 8, 150 at 7 | 120 | (8, 1, 0) |
| 2 | 110 at 8, 90 at 8 | 90 | (8, 2, 1) |

An earlier snapshot keeps price 120. A filter for prices over 100 on the new snapshot excludes key 42 entirely. Point lookup, MultiGet, row and column scans resolve winners before applying filters, projections or limits. Use `query.index = Some("full".into())` to cross-check the index against a full scan. Physical ordered streaming returns `Unsupported` for this mode. Read the token from `Versioned::version`. A queue ticket identifies a submission and can differ from its commit sequence.

For a UTC table call `Settings::daily_versioned(root, table_id, schema, timestamp_id)`. The timestamp must still be part of the identity. The generated TOML binds `storage.mode = "versioned"` and the numeric `schema.revision_field`. Do not change these during reload. See the [daily tests](../tests/routing/versioned.rs).

Run `make inspect FILE=prices.mpart` to see the revision field and winner rule without scanning. Run `make check-file FILE=prices.mpart` to verify pages and count physical rows and visible keys separately. Older versions continue to consume their original append-only files. Read the [format limits](stages/1.5.0.md#compatibility-and-limits) before enabling replacement.

## Correct and delete records

Create a separate file with `FileOptions::mutable(table_id, partition, schema)` and the same key and revision constraints as [full replacement](#replace-rows-by-revision). Reuse those options on reopen. This profile supports strict, raw files under `Local`. Existing files keep their original capabilities. Select `Capability::ConditionalMutations` and `Capability::RangeDelete` when negotiating a writer.

The [complete example](../clients/rust/examples/mutations.rs) runs with `make example-mutations FILE=corrections.mpart`. Keep the full token from `get`. For a masked update of price field 2, encode only its new value. The following function works on the three-field trade schema in the example.

```rust
pub fn change_price(
    file: &mpblaze_base::engine::Partition,
    id: u64,
    base: mpblaze_base::mutation::Version,
    revision: u64,
    ticks: i64,
) -> mpblaze_base::Result<mpblaze_base::Ticket> {
    use mpblaze_base::write::{Batch, Operation, Patch};
    let fields = vec![2];
    let value = file.encode_patch(&fields, &[Cell::I64(ticks)])?;
    file.mutate(Batch::durable(vec![Operation::Patch {
        key: file.encode_key(&[Cell::U64(id)])?,
        revision,
        patch: Patch { base, field_mask: fields, value },
    }]))
}
```

Use a nonempty mask with unique field IDs in value order. The key stays fixed and the operation supplies the revision. A patch inherits all unspecified fields. For `Operation::Put`, use `encode_put` with a complete row matching the operation key and revision. For `Operation::Delete`, supply the encoded key and revision. On these two operations `expected: Some(token)` requires a live match. A stale base or decreasing conditional revision fails the entire batch with `Conflict`. Re-read before deciding whether to retry. Unconditional operations can arrive late.

Use `Batch::durable`. Each operation sees earlier winners in the same batch. The returned ticket covers the whole publication. Retry IDs, buffering, page compression and ordered column hints are unsupported here. Normal row writes and general column writes remain available as unconditional replacements.

For ranges use `RangeWriter::delete_ranges` with a separate durable batch of `RangeDelete` and `RetryPolicy::Disabled`. Both encoded endpoints are local to the same partition. The start is included and the end excluded in typed key order. Equal bounds record a no-op marker. Reversed bounds reject the batch. A higher revision can restore a deleted key, and equal revisions follow commit order and operation index. The deletion still protects gaps from older revisions.

Use `file.mutation_coverage(&guard, &range)` to read per-commit counts, changed field IDs and the last overlapping commit on that snapshot. It decodes the prefix on demand. A late write can advance the watermark even if the visible value stays unchanged. `make check-file FILE=corrections.mpart` reports physical counts, including empty range markers. See the [limits and measurements](stages/1.6.0.md).

## Compact a partition

Call `options.enable_compaction()?` on new raw append-only options or `FileOptions::mutable` before creation. Pass the same profile when reopening. The [example](../clients/rust/examples/compaction.rs) shows how a reader can keep its old snapshot during publication. MPC1 supports strict local writes, general column insertion, indexed queries and full scans. Use a separate file for grouped compression, buffered writes, daily routing, ordered insertion or streaming.

For a closed file, try the following sequence with a fresh path.

```sh
make example-compaction FILE=history.mpart
make analyze FILE=history.mpart
make compact FILE=history.mpart
make compact FILE=history.mpart APPLY=1
make defragment FILE=history.mpart APPLY=1
make check-file FILE=history.mpart
```

`compact` and `optimize` perform the same merge. `defragment` returns data to the lower bank and trims a free tail. Make previews changes by default. **The direct CLI applies changes by default.** Use `mpblaze compact history.mpart --dry-run` to preview. Inspect `reserve_bytes` before applying. Zero means the alternate bank is unavailable. Release retired snapshots and retry. Analysis runs a read-only merge preview and reports logical address ranges, including sparse holes. Check `trimmable_bytes` for the free tail that can be removed without moving banks. A write or sync failure on either bank fences the owner. Run `check` separately to verify payloads in both recovery chains.

For a live owner, use `file.rewrite(&options, true)` for a preview or `false` to publish. The default `CompactionOptions` disables background work. For a single background attempt, parse this standalone document with `CompactionOptions::from_toml` and call `schedule` on an `Arc<Partition>`. Join the returned handle and inspect `published` and `score`. The table settings loader does not consume this document.

```toml
[compaction]
policy = "automatic"
fields_per_pass = 2
max_input_bytes = 134217728
max_scratch_bytes = 1073741824
max_output_bytes = 68157440
max_amplification_milli = 128000
```

The four limits shown are defaults. Omit `fields_per_pass` to gather all fields together. A concurrent commit can cause `Conflict`. Retry on a fresh snapshot. `Backpressure` can indicate an exhausted budget, a pinned bank or the [profile limits](stages/1.7.0.md#compatibility-and-limits). After `UnknownOutcome`, reopen and verify before resuming.

Compaction preserves visible values and logical version tokens. It discards superseded values, so mutation coverage describes the remaining physical groups. The checkpoint watermark conservatively includes the last covered commit. Keep a separate history if you need every change.

## Expire and restore rows

In 1.23.0, create a raw daily table with `Settings::daily` or `Settings::daily_versioned`. Append the following to the generated `settings.toml` string before `Local.create(&settings)`. Here `created_at` is a UTC nanosecond timestamp. No SQL or external scheduler is required.

```toml
[[ttl]]
name = "old_trades"
condition = "addYears(created_at, 7) < now64(9)"
recoverable = true
recovery_period = "30d"
```

This selects rows strictly older than seven calendar years. For expiry at the anniversary, replace the condition with `deadline = "created_at + INTERVAL 7 YEAR"`. See [two independent rules](../clients/rust/examples/ttl.toml). Recovery defaults to off. Run `cargo run --locked --offline --profile dist --example ttl` from the repository root to [expire both kinds and recover only trades](../clients/rust/examples/ttl.rs).

Keep the `DailyTable` open. Its worker waits one second between sweeps and retries busy days. Inspect `table.ttl_maintenance_status()?` for progress and errors. An open partition handle holds the file lock. Drop it to allow background expiry or call `file.run_ttl()?` on that handle. For an immediate sweep of a closed day use `table.run_ttl(day)?`. A standalone file requires `FileOptions::enable_ttl()`, policy installation and a call to compaction or `run_ttl`.

Read the journal and choose a partition-local operation ID. The following restores the first listed operation. Check the report for conflicts or expired windows.

```rust
pub fn restore_first(table: &mpblaze_base::engine::DailyTable, day: u64) -> mpblaze_base::Result<()> {
    use mpblaze_base::{
        compaction::ttl::recovery::{RecoveryControl, RestoreTarget},
        query::Table,
    };
    use std::num::NonZeroUsize;

    let file = table.open_partition(day)?;
    let events = file.history(day, None, NonZeroUsize::MIN)?;
    if let Some(event) = events.first() {
        let report = file.restore(day, RestoreTarget::Operation(event.operation))?;
        println!("{report:?}");
    }
    Ok(())
}
```

Only TTL deletions enter history. A newer winner or explicit deletion can block restoration. Restored versions stay protected from the matching rules until replaced or explicitly released with `file.release_protection(day, operation)?`. Running a restore twice cannot duplicate data. The [recovery contract](features/57-ttl.md#restore-deleted-rows) also supports selection by rule, key or append occurrence.

For a staged rollout, create a managed table with root-level `ttl = []` and use the [reload protocol](features/12-configuration.md#reload-safely) to activate rules. Reload an empty list to stop new deletions without losing existing recovery rights. An unmanaged table cannot switch profiles by reload. Run `make test-integration FILTER=automatic_daily_ttl` for the [executable workflow](../tests/routing/ttl.rs).

## Seal a partition

Use `FileOptions::enable_sealing()` before creating a new raw append-only or mutable partition. This reserves MPS1 and enables compaction. Pass the same options on reopen. A previously created MPC1 file cannot acquire the seal capability. The [Rust example](../clients/rust/examples/sealing.rs) creates, closes and verifies a new archive.

To finalize an existing MPS1 file, stop its owner and preview the count and digest first. **Applying a seal permanently stops writes to that partition.**

```sh
make inspect FILE=history.mpart
make seal FILE=history.mpart
make seal FILE=history.mpart APPLY=1
make verify-file FILE=history.mpart
```

Make previews by default. Direct CLI use requires `mpblaze seal history.mpart --dry-run` to preview. The `inspect` command reads the manifest and reports `verified=false`. Both `verify` and `check` recompute the logical hash on a sealed partition. Compare with the digest saved by your application. A digest stored in the same file cannot prove authenticity.

On a live strict owner, import `mpblaze_base::compaction::Control` and call `file.seal(partition_id)?`. Admission stops under the writer lock. Every accepted ticket is already durable. An earlier snapshot remains readable. Release older snapshots holding the spare bank if you receive `Backpressure`. A second maintenance job gets `Conflict`. Direct late writes return `Sealed`.

After a failed or uncertain seal, drop the owner and inspect the file. On `OPEN`, reconcile the last durable ticket before retrying. On `SEALING`, retry `make seal FILE=history.mpart APPLY=1` to complete the transition. On `SEALED`, verify the digest and both recovery slots. Investigate corruption or an incomplete pair before relying on the archive. There is no unseal command.

`Partition::open_sealed(path, &options)` checks the manifest, frame chain, sorted order and logical digest before returning a `SealedFile`. Its `report()` contains the cutoff, visible count and digest. Snapshots reuse the verified index. Read-only `Local.open_file` also verifies a sealed generation. Budget for this full pass on open. The [format and measurements](stages/1.8.0.md) describe the space and latency costs.

For daily data, generate settings with `Settings::daily` or `Settings::daily_versioned` and call `settings.enable_sealing()?` before `ArchiveTable::create(&settings)`. Open the day with `Table::open_partition`, seal it and drop the writer. Use `Table::sealed_partition` for verified reads. After restart use `ArchiveTable::open(&settings)`. Inspect each `RouteOutcome` separately. A late write to a sealed day can fail while a write to the next day succeeds.

## Compress column pages

For a new standalone partition, set the codec lists before fingerprinting the schema. Pass the same options on reopen. The following function uses the trade schema from Getting Started.

```rust
pub fn grouped_trades() -> mpblaze_base::Result<mpblaze_base::accelerators::FileOptions> {
    let mut opts = options();
    opts.schema.fields[0].codecs = vec!["delta-lz4".into()];
    opts.schema.fields[1].codecs = vec!["lz4".into(), "sparse".into()];
    opts.enable_page_codecs()?;
    Ok(opts)
}
```

- List a subset of `lz4`, `delta-lz4`, `sparse`, `dictionary` in that order. Dictionary encoding requires `u64` and MPD1 support. LZ4 and sparse support fixed-width fields. Delta with LZ4 accepts only `i64`, `u64` and nanosecond timestamps. Variable fields remain raw. At least one field needs a non-raw candidate.
- `enable_page_codecs` selects `Compression::SchemaCodecs` and pins the reader and writer requirements. A grouped writer advertises `AdaptiveCodec`, `AdaptiveGranularity` and, with a sparse candidate, `SparseSerialization`. Older readers reject this profile at open. Keep daily tables and files shared with older clients raw.
- A row batch uses one group. For columns, add `LayoutHint::AdaptiveGranularity { max_rows, target_bytes }` to `InsertOptions.layout` with two positive `NonZeroUsize` values. Count masks, offsets and values in the target. A legal oversized row stands alone. All groups share one ticket. The 64 MiB limit includes the directory and applies before and after compression.
- To narrow one field's list, add `LayoutHint::AdaptiveCodec { field, candidates }` or `LayoutHint::SparseSerialization { field }`. Duplicate or conflicting choices fail before publication. The writer compares at most four candidate lengths. Ties favor raw, then the first smallest candidate. Sparse uses all-zero bits as the implicit value and keeps a separate validity mask.
- Read through the same APIs. Use `make check-file FILE=grouped.mpart` for the group count, minimum and maximum group sizes, selected codec counts, stored and decoded page bytes and their ratio. File length also includes metadata. `inspect` does no page reads.

See the [complete Rust example](../clients/rust/examples/compression.rs), [format and measurements](stages/1.3.0.md) and [boundary tests](../tests/compression/mod.rs).

## Route rows by UTC day

Use the [daily table example](../clients/rust/examples/daily.rs) from this checkout for the [experimental 1.1.0 workflow](stages/1.1.0.md). The single-file example above has no timestamp. For a table, include a non-nullable `timestamp` field with parameters `["ns"]` in `key_fields`. A plain `i64` field cannot act as the clock.

Create a local directory under application control. Generate settings with `config::Settings::daily(root, table_id, schema, field_id)?`. With `query::TableFactory` in scope, call `Local.create(&settings)?` to persist `mpblaze.toml`. Reopen with `engine::DailyTable::load(root)?` using a `&Path`, or call `Local.open(&settings)?` to require the exact saved generation and text. Loading reads the configuration without enumerating partitions.

Call `table.append(Batch::durable(rows))`. The table groups the rows by UTC day and keeps their input order within each group. Distinguish the two levels of the result.

| Result | Application action |
| --- | --- |
| Outer `Err` | The request failed before publishing any group. Check input, limits and existing route identities. |
| `Ok(outcomes)` | Inspect every `RouteOutcome` in date order. Save each successful ticket together with its partition ID. |
| One outcome contains `Err` | Keep the successful groups out of the retry. For an uncertain write, [reconcile that file](#recover-after-a-failure) before resubmitting only missing rows. |

For example, if the write at `-1` ns succeeds and a competing writer holds the file for `0` ns, retry only the latter group after the lock is released. Replaying the whole request would duplicate the first row.

Use `partition::Router` to compute a day ID from `ns.to_le_bytes().to_vec()` for an `i64` timestamp. Use `query::Table` to open that ID with `table.open_partition(id)?`, then [read its snapshot](#choose-a-read-path). A partition opened through the table checks the day of every row and column fragment. Direct `Local.open_file` access bypasses the day and request limits. Keep direct writers under application control.

### Change the request limit

With `config::Control` in scope, get a copy using `table.generate()?`. Set `limits.max_rows` in its TOML and raise both `generation` and `Settings.version` to the same new value. Pass the edited copy to `table.reload(&candidate)?`. Do not edit the live file first. The [reload protocol](features/12-configuration.md#reload-safely) checks the current text of the handle under a directory lock. Serialize edits on a shared handle from generation through reload.

The default limit of 1,000,000 rows applies to the whole request before splitting it. Each group must also satisfy the [file limits](#size-and-tune-a-workload). With `max_rows = 1` the two-row midnight request fails even when each day receives only one row. In-flight requests, existing partition handles and independently loaded tables retain their previous settings. Reopen them to pick up the change.

## Write rows or columns

A row is a `Vec<Cell>` in schema order. Submit one or more rows in `Batch::durable`. To add two observations of the same trade, call this function inside the writer block.

```rust
fn append_prices(file: &mpblaze_base::engine::Partition)
    -> mpblaze_base::Result<mpblaze_base::Ticket>
{
    use mpblaze_base::{engine::Cell, write::{Batch, Writer}};
    file.accept(Batch::durable(vec![
        vec![Cell::U64(7), Cell::I64(100)],
        vec![Cell::U64(7), Cell::I64(105)],
    ]))
}
```

When the producer already has typed arrays, group them into `ColumnarBatch` fragments. The following call publishes three rows in one commit with one ticket. Every fragment must contain every field exactly once with the same nonzero row count within the fragment. Different fragments can have different lengths. Input slices are borrowed only during the call.

```rust
fn append_fragments(file: &mpblaze_base::engine::Partition)
    -> mpblaze_base::Result<mpblaze_base::Ticket>
{
    use mpblaze_base::{
        accelerators::{Column, ColumnarBatch, ColumnarWriter, InsertOptions, Values},
        write::Batch,
    };
    fn fragment<'a>(ids: &'a [u64], prices: &'a [i64]) -> ColumnarBatch<'a> {
        ColumnarBatch {
            rows: ids.len(),
            columns: vec![
                Column { field: 1, values: Values::U64(ids), validity: None },
                Column { field: 2, values: Values::I64(prices), validity: None },
            ],
        }
    }
    file.insert_columns(
        Batch::durable(vec![fragment(&[8, 9], &[110, 111]), fragment(&[10], &[115])]),
        &InsertOptions::default(),
    )
}
```

Keep the default general ingest order, disabled retries and empty layout hints. The physical order is the order of the submitted rows, even for an unsorted batch. A validation failure in any fragment rejects the whole submission. An I/O failure during publication requires [reconciliation](#recover-after-a-failure).

On MPM1 files use only `IngestOrder::General`. For ordered columns on supported profiles set `InsertOptions.order` to `IngestOrder::Presorted` or `OrderedAppend`. Both check the sort tuple within and across fragments. Ordered append additionally requires the first tuple to exceed the maximum already committed. Equal tuples within a submission are allowed. A failed check returns `ContractMismatch` without publishing a ticket. Use `General` for overlaps and unsorted data. Inspect `file.last_ingest_order()?` on this handle or run the [ordered write example](../clients/rust/examples/selective.rs).

### Encode NULL, empty text and bytes

Use `validity: None` for all present values. Otherwise supply exactly `ceil(rows / 8)` bytes. Bit zero of byte zero represents the first row. A set bit means present. Each fixed-width array still has one entry per row. Values at NULL positions are ignored when encoding.

For a **nullable UTF-8 field 3** on a different schema, this column means `"é"`, NULL and an empty string. Both empty ranges have length zero. The bitmap distinguishes them.

```rust
fn labels() -> mpblaze_base::accelerators::Column<'static> {
    use mpblaze_base::accelerators::{Column, Values};
    Column {
        field: 3,
        values: Values::Utf8 { offsets: &[0, 2, 2, 2], data: "é" },
        validity: Some(&[0b0000_0101]),
    }
}
```

For `Values::Binary` use a byte slice in place of text. Both formats use `rows + 1` nondecreasing `u64` byte offsets, starting at zero and ending at the byte length. UTF-8 offsets must fall on character boundaries.

## Confirm a commit

A successful submission under the strict profile returns a durable ticket. The engine synchronizes the data, writes the inactive root, then synchronizes the root before returning. Several threads can submit through the same handle. Ticket order reflects serialized publication. Keep the partition identity with each ticket.

| Writer operation | When to use it |
| --- | --- |
| `status(ticket)` | Verify a known ticket. Successful tickets report `Status::Durable(ticket)`. Zero and future tickets return `Conflict`. |
| `barrier(ticket)` | Confirm the prefix through a particular ticket. Test `progress.durable_through >= Some(ticket)` when other callers might have appended. |
| `force_sync()` | Read progress for all previously published batches. The empty partition has `durable_through == None`. There is no pending write buffer. |
| `flush()`, `sync_data()`, `sync_all()` | Flush checks writable state. The sync calls explicitly request data or full file synchronization. |
| `cancel(ticket)` | A known committed ticket returns `false`. No committed rows are removed. |
| `shutdown()` | Fence subsequent writes through this handle. Drop it to release the lock. |

A strict writer has no built-in retry key. Replaying a successful append can duplicate it.

## Share a buffered owner

Start with `Buffered::create(path, &options, QueueOptions::default())`. Use a new standalone file and the raw append-only options from [Getting Started](getting-started.md). Share the result in an `Arc`. Each partition has its own queue, retry namespace and barriers. Keep the handle alive until shutdown. See the [complete example](../clients/rust/examples/ingestion.rs).

| Queue option | Default | Effect |
| --- | --- | --- |
| `queue_bytes` | 16 MiB | Bound admitted jobs including input vector capacities and in-flight work. Encoding, indexes, query results and receipt history use separate memory. |
| `batch_rows` | 16,384 | Maximum rows per request and publication group. Reaching it requests an early drain. |
| `max_delay` | 5 ms | Batching deadline from the oldest pending request. Device sync can take longer. |
| `max_waiters` | 1,024 | Limit registered completion waits. Drop unused waits to free capacity. |
| `reorder` | false | Enable stable group sorting with a nonempty sort key. Original operation positions are preserved. |
| `retention` | None | Disable IDs. With a positive duration every submission must supply a 16-byte retry ID. |

### Submit and wait

Use `Writer::accept` or `AsyncWriter::accept`. Both validate and admit at invocation. `Durability::Buffered` returns the ticket on admission. `Committed` and `Durable` both wait for both syncs. Independent `Ordering::Unordered` requests can overtake earlier buffered work. Ordered requests fence that bypass. A physical sort never changes the logical operation index. For column fragments use general input order and no layout hints. Match the owner's retry policy and, when enabled, pass a `ReorderWindow` with the same rows, bytes and delay. The owner copies borrowed columns before returning.

A rejected reservation reports `Backpressure`. Blocking writes, prefix waits and shutdown from a callback running directly on the publisher also return `Backpressure` to prevent self-deadlock. Retry after a drain or split an oversized batch. Check `metrics()` for queued bytes, pending rows, last group size, late rows, retry hits, conflicts and barrier lag. A ticket identifies a submission. A commit sequence identifies a published group. Wait for one ticket with `AsyncWriter::wait`, or for a prefix with `barrier(ticket)`. Calling `force_sync()` captures the current prefix even before its first poll. Later submissions cannot extend that cutoff. Dropping a wait does not cancel admission. Explicit cancellation returns false for known tickets. On a buffered owner the flush and sync calls wait for a durable prefix.

### Read and recover

Use `Snapshots::snapshot` for a committed view. Sync scans, batch cursors, indexes, point reads and MultiGet use that view. `AsyncReader::read` and `AsyncReader::get` delegate filesystem work to a worker. Poll the returned stream with `AsyncRows::poll_next`. The async scan materializes the same bounded result as the strict iterator. One active async read is allowed per handle. A competing one can return `Backpressure`. Dropping an active read lets the worker finish and release the file.

Call `shutdown()` to stop admission and observe the drain result. A `shutdown_timeout` error leaves the drain running. Drop may wait. After a crash use `Buffered::open` with the same descriptor and policy. This writer verifies and rebuilds the ledger. Ordinary read-only `Local` open stays metadata-only. Never infer the outcome of an interrupted submission solely from a ticket number after restart. Unpublished tickets can disappear or be reused. If ticket 2 survived but ticket 1 is missing, the durable prefix stops before the gap. A barrier covering the gap drains current work and returns `UnknownOutcome`. Inspect individual durable tickets and retry IDs. A new admission cannot repair a lost ticket. Reconcile and move to a new file to restore continuous prefix reporting.

With retention enabled, repeat the same ID and exact ordered rows to join pending work or obtain its recorded ticket. A changed payload returns `Conflict`. Expiry uses the host Unix clock and starts when the publication group is encoded. Use a window longer than sync, downtime and retry delays. A forward clock jump or an expired ID can allow another append. Reconcile uncertain outcomes outside the window. See the [recovery and retry tests](../tests/ingestion/mod.rs).

### Control the running owner

On Unix, call `owner.serve_control(path)` on an `Arc<Buffered>` and retain the returned guard. Choose a new socket under a canonical, trusted directory owned by the effective user with mode 0700. Keep ancestors stable. Run `make force-sync SOCKET=/absolute/private/control.sock` or `mpblaze force-sync SOCKET`. Success reports the owner's durable prefix. A timeout or disconnect gives no confirmation.

Signals are opt-in and process-wide. Import `maintenance::Control` and call `owner.install_signals()` for a five-second drain or `owner.install_signals_timeout(duration)`. The first SIGINT or SIGTERM requests shutdown. Check `signal_result()` for the one-time outcome and have the host decide when to exit. Dropping the owner closes the iterator. Default signal dispositions are not restored. Abrupt termination bypasses this path.

### Tune a buffered owner

Pass `QueueTuning` after the queue options to `Buffered::create_tuned` or `Buffered::open_tuned`. Start with one worker and set a positive `idle_delay` no greater than `max_delay`. A quiet queue closes the current group early. A busy one stops waiting at the oldest request's deadline. A sync in progress can still delay acknowledgment. Tuned mode preserves FIFO admission order across groups and reserves more bytes per request. Watch backpressure and `pipeline_metrics()` before raising the worker count (1 to 64).

Use [the ingestion example](../clients/rust/examples/ingestion.rs) to compare [group delays](features/51-group-commit.md) and [parallel column preparation](features/52-encode-pipeline.md) on the same input. Confirm the final durable ticket in both runs.

## Choose a read path

Pin a `Guard` with `file.snapshot()?`. Its `partition()`, `generation()` and `visible_through()` methods come from `concurrency::Snapshot`. Reuse it for a repeatable read. Obtain a fresh guard to see later commits. A guard belongs to the exact handle that created it.

| Need | API | Before the first result |
| --- | --- | --- |
| Owned rows | `file.read(&guard, &query)?` | Verifies the pinned prefix and prepares the full result in memory. |
| Borrowed columns | `file.scan_batches(&guard, &query, &[])?` | Same verification and ordering. Each batch lends up to 1,024 rows. |
| Bounded memory on ordered input | `file.prepare_ordered(&guard)?` then `file.stream_batches(&guard, &query)?` | Establishes order once per guard. The stream verifies frames as it advances. |

Use `Query::all(file.schema())`. Full ascending scans return all columns in schema order. Use the [selective read API](#select-rows-and-fields) for lookups, ranges and filters. Optional scan hints may be ignored. Use `file.cursor(&guard, &query, hints)?.diagnostics()` to see which ones.

This function handles unsorted data by falling back to a full scan only when preparation reports an inversion. It consumes each borrowed batch before asking for the next one.

```rust
fn count_rows(file: &mpblaze_base::engine::Partition) -> mpblaze_base::Result<usize> {
    use mpblaze_base::{
        Error, Result,
        accelerators::{BatchCursor, ColumnarReader},
        concurrency::Snapshots,
        query::Query,
    };
    fn count(mut cursor: impl BatchCursor) -> Result<usize> {
        let mut rows = 0;
        while let Some(batch) = cursor.next_batch()? {
            rows += batch.data.rows;
        }
        Ok(rows)
    }
    let guard = file.snapshot()?;
    let query = Query::all(file.schema());
    match file.prepare_ordered(&guard) {
        Ok(()) => count(file.stream_batches(&guard, &query)?),
        Err(Error::ContractMismatch) => count(file.scan_batches(&guard, &query, &[])?),
        Err(error) => Err(error),
    }
}
```

Order must hold across frame boundaries. For example, `[7, 7]` followed by `[9, 3]` requires a default scan. Preparation can read the entire snapshot once. Empty snapshots and schemas with no sort key require no order pass. A default fixed-width scan can also establish physical order for the same guard.

A streaming error is terminal and can occur after earlier data has been consumed. Treat the whole result as verified only after `Ok(None)`. When downstream actions cannot be undone, use the default scan or stage results until the stream ends. Copy borrowed values before advancing if they must outlive the batch.

### Reuse a verified index

For repeated selective reads, call `file.indexed_snapshot(0, None)?` and pass the returned guard to the query. Inspect [the returned statistics](features/48-index-reuse.md) to distinguish verified reuse from a rebuild. A new indexed guard verifies frames eagerly. Keep the ordinary snapshot for lazy access. Set a positive byte budget for [bounds and Bloom filters](features/53-page-pruning.md) if many pages can be excluded. Release older guards to free their retained indexes.

For append-only data, save `file.index_hint(&guard)?` to a separate file. On reopen pass a reader as the second argument to `indexed_snapshot`. Check `hint_used` before attributing a speedup to the [saved order](features/54-cold-index.md). A stale hint triggers a rebuild. A storage error still fails the query.

### Select rows and fields

Reuse a single snapshot for several lookups. The first indexed query verifies the entire prefix and caches the page locations, key columns and row order in memory until the guard is dropped. Later queries verify only the pages that they fetch. A new snapshot starts without this cache. Use `query.index = Some("full".into())` or `mpblaze check` to detect damage elsewhere. On versioned files even `Query::all` can reuse the directory and skip pages without winners.

The following function reads trades 8 and 9 from the example above. Use `Reader::get` for a single identity and `MultiGet::multi_get` for repeated requests. Each slot contains a versioned row, absence or an error. In append-only mode, two visible rows with the same identity give `Conflict` on lookup. Both remain visible in a range.

```rust
fn selected_prices(file: &mpblaze_base::engine::Partition)
    -> mpblaze_base::Result<Vec<mpblaze_base::engine::Row>>
{
    use mpblaze_base::{
        accelerators::MultiGet, concurrency::Snapshots, engine::Cell,
        mutation::Range, query::{Query, Reader},
    };
    let guard = file.snapshot()?;
    let key = |id| file.encode_key(&[Cell::U64(id)]);
    let slots = file.multi_get(&guard, &[key(8)?, key(42)?, key(8)?])?;
    assert!(matches!(slots.as_slice(), [Ok(Some(_)), Ok(None), Ok(Some(_))]));
    let mut query = Query::all(file.schema());
    query.range = Some(Range { start: key(8)?, end: key(10)? });
    query.projection = vec![2];
    file.read(&guard, &query)?.collect()
}
```

Bounds apply to the identity tuple in `key_fields` order. The upper endpoint is excluded. Rows follow the schema sort key. `Order::Descending` reverses this sequence. Apply `query.limit` to bound the number of matches. See [typed comparisons](features/09-scan.md#implemented-behavior) for filtering a different field.

A regular projected batch contains only matches. With `ScanHint::SelectionVector`, consume `ReadBatch.selection` when present. Its entries are positions within this batch, including when a filter selects no rows. Use `query.index = Some("full".into())` to compare with a full decode. The [selective example](../clients/rust/examples/selective.rs) shows how to read [page counters](features/34-page-index.md#implemented-behavior).


## Rank rows and reuse a filter

Run `make example-paths FILE=quotes.mpart` with a new path. The [example](../clients/rust/examples/paths.rs) filters venue 1 and requests the two highest prices. The initial result is `[2, 1]`. Changing trade 3 to 115 returns `[3, 2]` immediately. Rebuilding the projection and reopening yields the same answer.

- Set `query.order` to `Order::By` with a nonempty vector of distinct `SortKey` values. Each key supplies a field ID and direction. Ascending puts NULL first, descending puts it last. Identity fields and the original commit and operation break ties in ascending order. Float keys are unsupported. Order and predicate columns need not appear in the output.
- To persist a named order, enable compaction before creating a strict raw file. Call `file.build_projection(&guard, "price", &order)?` on its current snapshot. This replaces the single optional projection. Use `query.index = Some("price".into())` or `ScanHint::LightweightProjection` with the same name and exact order. An explicit index name takes priority over a hint. `pages` forces the normal directory and `full` forces the reference scan.
- Check `file.indexes(&guard)?.projections` or run `make check-file FILE=quotes.mpart`. A new commit, rewrite or seal retires the projection. Rebuild on a fresh guard when useful. A stale, invalid or missing record falls back automatically. After a build I/O error reopen the file before retrying. Never truncate an active partition to clear an index.
- Use `file.cursor(&guard, &query, &hints)?` to inspect `diagnostics()` and consume batches. `ScanHint::TopN` requires a limit. For selective ordered queries it probes the leading rows, then reads the remaining predicate inputs together only if more matches are needed.
- `ScanHint::ConditionCache { max_bytes }` accepts a nonzero budget. The first call evaluates the entire filtered range even with Top-N. Reuse the guard for repeated predicates. Changing output fields or the limit permits reuse. A different predicate or candidate sequence needs another evaluation. The cache holds one entry, including a compact negative result. This budget excludes temporary scan buffers and the page directory.

Diagnostics show projection selection, cache hits, predicate evaluations and whether enough ordered rows established a complete bound. Page and group counters refer to the final filter and output reader. Directory construction, projection verification and alternate sort-key reads are separate work. See the [measurements and limits](stages/1.9.0.md).

## Parallel scans

Run `make example-parallel FILE=parallel.mpart` with a new file, then `make check-file FILE=parallel.mpart`. The [example](../clients/rust/examples/parallel.rs) scans 65,536 ordered trades, checks IDs and nullable prices against a full scan and cancels a separate query. The two predicates are independent. Venue 1 selects 16,384 trades including null prices. Price above 100 selects 27,778 trades.

On an existing fixed-width partition pass `ScanHint::Parallel { max_workers }` and optionally `ScanHint::Prefetch { max_bytes }` to `file.cursor(&guard, &query, &hints)`. Use nonzero sizes. The cap is eight workers, with 8 MiB speculative space by default and a 64 MiB ceiling. Prefetch alone needs at least 1 KiB to start a worker scan. With repeated limits the smallest wins. Start with one worker, then compare four on your files.

Read `next_batch()?` until `None`. Process each borrowed batch before advancing. Check `cursor.diagnostics()` for ignored hints and kernel counts. `cursor.metrics()` returns `None` for serial fallback. If any physical group spans more than eight jobs, the serial projector takes over and reports `serial=page_reuse`. Inspect the final byte counters after EOF or `cursor.cancel()`. Cancellation waits for current reads, drops queued results and releases the cursor's pin. Drop independent snapshot guards when done. A read error ends the scan and must be handled.

For a new MPG2 file, set `field.codecs = vec!["dictionary".into()]` on a `u64` field before `options.enable_page_codecs()?`. All consumers need [MPD1](stages/1.10.0.md#dictionary-format). Request `ScanHint::CompressedExecution` for equality against a literal. For signed `i64` prices, a single `gt` comparison can use the vector loop automatically in worker scans. Nulls never match either predicate. See [measurements and memory limits](stages/1.10.0.md#measurements).

## Named views

Run the following commands with two new local paths. The [example](../clients/rust/examples/views.rs) creates the configuration first and leaves both files for inspection. Use an application-controlled directory.

```sh
make example-views FILE=prices.mpart VIEWS=views.toml
make explain-view FILE=prices.mpart VIEWS=views.toml NAME=above_price
make check-file FILE=prices.mpart
```

Keep the view document separate from daily routing settings. The saved definition compares the signed 128-bit price at scale 8 with a parameter that permits up to 20 decimal digits at that same scale.

```toml
generation = 1

[views.above_price]
parameters = { minimum = "decimal(20,8)" }
select = ["trade_id", "price"]
filter = "price > :minimum"
```

Load the definitions once, then bind a name and a snapshot. A price of 100 at scale 8 has an unscaled value of 10,000,000,000. The example returns ID 43 with price 101.50000000. ID 42 is exactly at the threshold. ID 44 has no price.

```rust
pub fn above_price(
    file: &mpblaze_base::engine::Partition,
    definitions: &std::path::Path,
) -> mpblaze_base::Result<Vec<mpblaze_base::engine::Row>> {
    use mpblaze_base::{
        concurrency::Snapshots,
        engine::{ViewCatalog, ViewValue},
        views::Executor,
    };

    let catalog = ViewCatalog::load(file, definitions)?;
    let guard = file.snapshot()?;
    let view = catalog.bind("above_price", file, &guard)?;
    let args = [ViewValue::decimal(10_000_000_000, 8)];
    view.execute(&guard, view.plan(), &args)
}
```

Pass values in the order of the TOML parameter declarations. Use `ViewValue::signed` for `i64` and `ViewValue::unsigned` for `u64`. Missing, null, extra, wrong-scale and out-of-precision arguments fail before the scan. Use `view.read(&args)` for repeated calls on the same guard or `view.query(&args)` to build an ordinary query. An explicit `Executor::execute` call checks the guard address, partition, generation and visible prefix, then runs the matching plan on the original pinned guard. The `required` list in `explain-view` includes the projection, filter, explicit order, physical sort keys, identity fields and revision field.

The [grammar and limits](stages/1.11.0.md#definition-contract) allow comparisons joined by uppercase `AND`. An optional `order = ["price", "trade_id"]` selects ascending sort keys. Omitting `filter` intentionally selects all visible rows. An invalid expression fails the whole document.

To change the definition, edit a candidate string, increment `generation` and call `catalog.reload(&candidate)?`. This updates only the current catalog in memory. An invalid edit or stale generation preserves the active definitions. The example changes `>` to `>=` in generation 2 and returns IDs 42 and 43. The original binding still returns ID 43. The command-line inspector reads generation 1 from disk. Persist your chosen document separately for the next process start.

## Aggregate visible trades

Use two new local paths. The [example](../clients/rust/examples/aggregates.rs) inserts prices 10, 12 and 20, replaces 12 with 15 and deletes 20. It checks both snapshots and reopens the partition.

```sh
make example-aggregates FILE=totals.mpart VIEWS=totals.toml
make explain-view FILE=totals.mpart VIEWS=totals.toml NAME=totals
make check-file FILE=totals.mpart
```

```toml
generation = 1

[views.totals]
group_by = ["venue"]
select = ["count(*)", "sum(price_ticks)", "mean(price_ticks)"]
```

Load and bind `totals` as in [named views](#named-views). Call `binding.aggregate(&[], workers)?` with a positive `NonZeroUsize`. The report holds rows in ascending group order and execution statistics. A row starts with the group fields, then the requested measures. Venue 7 returns three rows counted, sum 42 and mean coefficient 14000000 at scale 6. The new snapshot returns count 2, sum 25 and coefficient 12500000, which represents 12.5. The old guard still sees the original group.

Use `binding.read(&[])` for the rows alone or `binding.aggregate_reference(&[])` for a full scalar check. A grouped view cannot be converted to an ordinary `Query`. A separate ungrouped `select = ["count(*)"]` without a filter can use the verified visible count. Look for `exact_count=true`. Building the directory on first access can still read the entire file.

For [minute candles](features/15-views.md#extend-a-view-with-grouping), declare a `duration_ns` parameter. Pass `ViewValue::duration_ns(60_000_000_000)` for one minute. Use a non-null nanosecond timestamp as the first order key for open and close. Equal times are ordered by remaining sort keys, identity and original operation order. A tick on the boundary belongs to the new bucket. The [numeric and memory limits](stages/1.12.0.md#aggregate-contract) apply before any result is returned.

## Inspect and check

Close independent writers before running either command from the repository root.

```sh
make inspect FILE=trades.mpart
make check-file FILE=trades.mpart
```

`inspect` reports identity, schema, generation, row count and both slots without reading pages. `check` also verifies frame hashes, page layouts, values, cumulative counts and the intact spare root against the preceding prefix. Both are read-only and preserve any uncommitted tail.

The spare slot is normally empty at generation zero. An invalid or unexpectedly empty slot produces a warning. Inspection can succeed with this warning. The CLI check exits unsuccessfully on a warning or error. Rust callers should check warning diagnostics explicitly.

```rust
fn check_file(path: &std::path::Path) -> mpblaze_base::Result<bool> {
    use mpblaze_base::{
        engine::Inspector,
        maintenance::{Command, CommandControl, Mode},
    };
    let report = Inspector::open(path)?.execute(Command::Check, Mode::ReadOnly, false)?;
    Ok(!report.iter().any(|entry| entry.component == "warning"))
}
```

## Recover after a failure

1. Stop submitting through a handle that reported a persistence error. Preserve the input batch and last known durable ticket. Drop the handle.
2. Run `inspect` and `check`. If a slot is degraded or verification fails, preserve the file and investigate using a separate copy or known-good backup. Neither command repairs it.
3. For a healthy file, reopen for writing with the same descriptor. This confirms the selected root on the storage backend. Read a fresh snapshot and reconcile application identifiers and values with the source.
4. Replay only records known to be absent. A failed root publication can still become visible after reopening. A read-only observation alone cannot certify durability.

If creation failed, the path may already exist. Identify and verify it before deciding how to proceed. Never truncate a file to make creation succeed.

## Size and tune a workload

| Limit | Scope |
| --- | --- |
| 1 MiB | Encoded descriptor |
| 1,000,000 cells and 64 MiB | One encoded batch including its directory |
| 64 MiB | Separate budget for borrowed variable-length input, including NULL placeholders |
| 4,000,000 cells and 256 MiB | Cumulative encoded batches in a partition |

Cells equal rows times fields. For example, two fields allow at most 500,000 rows per batch and 2,000,000 rows per partition, subject to byte limits. Rotate to a new partition under application control before either partition limit. Smaller batches cannot free capacity already consumed.

Group writes to amortize both syncs. Keep columns in schema order to avoid a field lookup. For repeated scans in physical order reuse a prepared guard. The default scan can need additional memory for arrays, decoded values and sorting. Streaming memory depends on the largest frame and conversions, not just the 1,024-row output batch.

Run `make bench` from the repository on a supported local temporary filesystem. Compare like-for-like row counts, order, sync policy and cache conditions. See the [measured workloads](stages/1.0.0.md#paired-performance-measurements).

## Troubleshooting

| Symptom | Action |
| --- | --- |
| `InvalidSchema` | Check duplicate IDs or names, nonzero version and key restrictions. |
| `ContractMismatch` | Compare table, partition, schema and fingerprints. On insert check types, lengths, offsets, masks and budgets. During order preparation use the default scan for unsorted data. |
| `Unsupported` | Check file revision, required features, writable filesystem, type parameters, ascending sort direction, access mode, query shape and stream preparation. |
| `Conflict` | Release a competing lock or verify the ticket belongs to the committed prefix. For a stale reload, load the saved settings and reapply the intended change. |
| `InvalidSnapshot` | Obtain the guard from the same open handle. |
| `Backpressure` | Check the whole request against `limits.max_rows`, then check remaining partition capacity and available memory. |
| `OutOfSpace` or `Io` | Check the underlying error, path, permissions and free space. Reconcile any uncertain write. |
| `StaleOwner` | A shut-down writer cannot admit another batch. Drop it and reopen deliberately. |
| `UnknownOutcome` | Follow [recovery](#recover-after-a-failure) before replaying. |
| `Corrupt` or an incomplete root pair | Preserve the file and run the [diagnostic commands](#inspect-and-check). Never assume a successful open verified the body. |

For executable edge cases see [durability tests](../tests/durable.rs), [CLI tests](../tests/cli.rs) and [simulated I/O failures](../src/engine/disk.tests.rs). The [roadmap](../README.md) distinguishes the experimental Rust implementation from future features and language adapters.

## Look up many trades

With the 1.19.0 or later client sources and a compatible worker, use `db.multi_get([7, 8, 7])` in Python or `await db.multiGet([7n, 8n, 7n])` in Node.js. Each request uses one snapshot. Results are ordered like the IDs, including repeats. A hit has the same row and token as `get`. A miss is `None` or `null`. Test each other slot for Python `Error` or JavaScript `BridgeError` before unpacking it. For example, a duplicate ID on append-only storage returns a slot with code `Conflict`.

Check for `multi_get` in `db.operations` or `db.capabilities.operations`. A worker without it returns `Unsupported` through the adapter. Send at most 8,192 IDs. Splitting a larger list into separate calls can observe different commits. See the [wire contract and tests](features/43-client-multiget.md).

## Shard a UTC day

The [Rust example](../clients/rust/examples/shards.rs) uses four dedicated local roots. Run `make example-shards ROOT=venues` in a trusted directory. Inspect a file with `make check-file FILE=venues/0/1970/01/01.mpart`.

Create a `ShardLayout` with ordered root paths, a logical table ID, a schema, a timestamp field ID and an ordered list of u64 identity field IDs. Keep this descriptor in application configuration. Provision each new root exactly once using `Local.create` on its generated settings. Provisioning is per root. After interruption verify existing configurations and create only missing ones. Never replace a mismatched root. Call `layout.open()` to validate the entire set before submitting rows.

Use one `ShardedTable` writer for the set. Direct writes through the underlying daily APIs bypass the hash rule. `route(&row)` resolves the UTC date and logical shard. Submit a `Batch::durable` with a positive worker limit to `append`. Changing that limit leaves placement intact. Results are sorted by day then slot. Record the route with each local ticket. On partial failure preserve successes, reconcile ambiguous outcomes and retry only proven failures. There is no cross-file atomicity or automatic deduplication.

To read a specific file, open the settings at `route.shard` with `Local.open` and select `route.partition`. Release the handle before writing to that file. For multiple files use the read-only path below.

## Assign shard owners

For new roots, choose a [versioned policy](features/47-route-policies.md) with `ShardLayout::with_policy`. Call `provision()` on dedicated directories, then `claim()`. Reconcile any pending writes against the application log. Call `resume_after_recovery(&lanes)` with one lane number per slot. Pass its lease to `append`. Save each route's result separately.

Use `handoff(&lease, &new_lanes)` to change scheduling. Replace the old lease with the returned one. The assignment leaves each key in its original file. A single hot key remains serial. An uncertain result requires reconciliation before resuming. Never use a second writer through a daily API. Changing the placement policy requires a new layout and a verified migration.

## Read selected shards

Run `make example-shard-queries`. The [example](../clients/rust/examples/shard_queries.rs) creates three roots and writes rows across two UTC days. With its schema, field 1 is the symbol, 2 the nanosecond timestamp and 3 the venue. The hash uses venue then symbol.

```rust
pub fn recent_trades(
    table: &mpblaze_base::engine::ShardedTable,
    workers: std::num::NonZeroUsize,
) -> mpblaze_base::Result<mpblaze_base::engine::ShardRows> {
    use mpblaze_base::{engine::ShardQuery, schema::Direction};
    let mut query = ShardQuery::new(vec![19_691_231, 19_700_101], workers);
    query.equals = vec![(3, 7), (1, 1)];
    query.direction = Direction::Descending;
    query.limit = Some(10);
    table.read(&query)
}
```

Inspect `result.rows` and `result.stats`. A complete equality tuple selects one path per day. Removing the symbol equality searches every slot for venue 7. Both paths test the actual values even when hashes collide. Only equality on distinct hash fields is supported. Give each valid UTC date once. The date list must be nonempty.

Rows contain all fields in schema order. Equal times use ascending shard and physical append position in either direction. A single `offset` and `limit` apply to the merged result. Each call opens new read-only snapshots. Keep the table unchanged between pages when stable pagination matters. There is no global snapshot across files.

An absent candidate contributes zero rows. The daily layout has no manifest of expected files, so it cannot distinguish a lost file from a day without trades. Keep backups and check expected file inventory separately. A conflicting writer, corrupt selected file or exceeded budget fails the entire call. Even a zero limit verifies the selected data. See [limits and cancellation](features/45-shard-reads.md).

## Calculate shard OHLCV

Call `table.ohlcv(&query, 4, 5)?` to reduce price ticks and decimal volume in the example. Use chronological direction, no limit and offset zero for a full candle. With descending order, open is the first non-null price in descending time order. High and low use non-null prices. Volume sums independently, including trades without a price. The result holds raw coefficients. For scale four, 200000 represents 20.0000.

With no pagination, each file contributes one [partial state](features/46-shard-aggregates.md). A nonzero offset or any limit switches to the ordered row path so only the requested page contributes. Check `ordered_fallback`, `partial_count`, `partial_bytes` and `stats.merge_rows` to see which work ran. The sharded profile accepts append-only data. For mutable files use [single-file aggregate views](features/16-aggregates.md).

Verified: [Rust example](../clients/rust/examples/durable.rs) and [local verification](stages/1.0.0.md#local-verification) | Assumptions: cooperative local access and honored storage barriers | Check before sharing: target hardware.

## Compile selected views

Create a fixture and run a Rust consumer with two new local paths. Inspect the active dependencies, then generate a separate source file. Use a fresh output path. Shell redirection truncates an existing file even when the command fails.

```sh
make example-codegen FILE=quotes.mpart VIEWS=views.toml
make explain-view FILE=quotes.mpart VIEWS=views.toml NAME=above_price
make codegen FILE=quotes.mpart VIEWS=views.toml NAMES="above_price totals" >selected.rs
```

The [fixture](../clients/rust/examples/compiled/fixture.rs) defines a nullable decimal price at scale four. Pass `view_above_price::Parameters { p_minimum: 1_000_000 }` for a threshold of 100. At prices 90, 120 and null, the generated function returns trade 2 with `c_price = Some(1_200_000)`. The grouped view returns venue 7, sum 210, open 90, close 120, count 3, high 120 and low 90. Its numeric measures keep the input scale. The count includes the null row.

### Build a consumer

Use the same package version for `mpblaze-base` under both `[dependencies]` and `[build-dependencies]`. Keep a representative local schema file and the definitions beside the consumer's manifest. The [build script](../clients/rust/examples/compiled/build.rs) writes into Cargo's `OUT_DIR`, tracks both inputs and depends on the generator crate. Include the modules with `include!(concat!(env!("OUT_DIR"), "/selected.rs"));` as in the [consumer](../clients/rust/examples/compiled/execute.rs). Rust 2024 and the standard crate name `mpblaze_base` are required for these examples.

At runtime load a `ViewCatalog` and bind a view to a snapshot. Call `view_above_price::run(&binding, Mode::Compiled, &args)`. Use `view_above_price::Bound(&binding)` for the `CompiledView` trait. A bound handle retains its original plan on catalog reload. Rebind for the new generation.

| Mode | On a changed filter with the same typed arguments and output |
| --- | --- |
| `Compiled` | Reject the old artifact before scanning. Regenerate it. |
| `Hybrid` | Run the active definition if compiled dependencies no longer match. |
| `Dynamic` | Use the active definition. |

All three typed calls reject a changed parameter signature, including a change in decimal precision. Rebuild the consumer or use the ordinary dynamic API with matching arguments. A scan error propagates to the caller. Hybrid does not retry failed reads. See [dependency rules](stages/1.13.0.md#compatibility-checks).

## Reuse saved aggregates

Use a compactable partition and two fresh local paths. The [example](../clients/rust/examples/materialized.rs) saves per-venue sums, minima and counts through commit 1. It appends a row to venue 1 and deletes the minimum in venue 2. At commit 3, venue 1 keeps its old sum and adds 3, venue 2 recomputes its minimum as 10 and venue 3 keeps its original state.

```sh
make example-materialized FILE=saved.mpart VIEWS=saved.toml
make check-file FILE=saved.mpart
```

Load the definitions with `ViewCatalog::load`. Choose `catalog.materialized("totals", &file, Policy::OnCompaction, &[])`. Call `refresh_report(through)` with the current logical commit sequence. This explicit operation performs a compaction, then publishes an optional cache if the logical snapshot is still current. Release old guards before another rewrite if they pin the inactive bank. Calling `file.rewrite` by itself does not request materialization.

`RefreshReport.page_bytes` counts stored data page bytes requested by the reduction including repeated reads. It excludes directory construction and the rewrite. `written` counts optional record writes including the provisional header. `SavedReport.state_bytes` counts the encoded group block used before reconciliation, excluding the version ledger. A dynamic fallback reports zero saved bytes. These counts describe logical work. OS cache hits can reduce device traffic. After an uncertain publication, reopen before consulting progress.

Use `Policy::OnSeal` only on a sealable file. Its refresh permanently closes admission and publishes an archive. Reopen with `Partition::open_sealed` and use `SealedFile::partition` for read-only bindings. Choose `Policy::Disabled` to run a dynamic aggregate. `Policy::Incremental` returns `Unsupported`.

Read with `saved.read(&guard)`. Compare `report.through` with `guard.visible_through()`. The first is the recorded boundary, the second is the requested snapshot. `reused` counts groups with retained contributions, including groups that receive new rows. `invalidated` counts groups affected by removals or replacements. `source_rows` counts rows decoded for reduction, excluding snapshot directory construction. A read never advances `Materializer::progress`. A read after reopening may verify the entire input once or use the dynamic path when the stored prefix is older.

Choose one saved view and parameter set per file. Group by non-null integer fields or a time bucket. Select count, sum, min, max, high, low or mean. Filters, explicit ordering, open and close require dynamic execution. Changing parameters or definitions selects a fresh dynamic result until another refresh. See the [storage and fallback rules](stages/1.14.0.md#optional-records).

The optional area can contain a sort projection or saved aggregates. Building one over the other fails. Defragmentation may release the area. A reported checksum does not certify coverage. Treat a failed refresh separately from a failed source operation. Compaction may already have completed. Reopen after `UnknownOutcome`, check the file and inspect the visible state before retrying.

## Change a day schema

Use [EvolvingDay](../src/engine/table/evolution.rs) for a dedicated single UTC day on qualified local storage. All readers and writers use one owner. Reserve space for a full new file per attempt. Keep the directory private and stable. Never edit the head, link generations or open them for direct writes.

Run the [example](../clients/rust/examples/evolution.rs) with a new directory name. It stores trade 42, adds a nullable fee with ID 8, then stores trade 43 with fee 7. A pinned query still sees the first trade alone. The new reader gets NULL and 7. The example leaves two alternative proposals in that directory.

```sh
make example-evolution ROOT=fees
make schema-diff ROOT=fees NEXT=next.toml
make migrate ROOT=fees NEXT=next.toml
make migrate ROOT=fees NEXT=next.toml APPLY=1
```

The diff validates the contract and lists table IDs, keys, ordering, row limits and ignored hints. The preview scans the committed input without creating a target. Compare `through`, physical and visible counts, control sum and digest against the applied report. Stop writers across preview and application if both must capture the same input. A successful command prints `applied=true`. Run CLI commands with the embedded owner and its handles closed.

To change key order instead, start with another new directory. The explicit rebuild uses a different table ID and retains both copies. Only append-only files support a key or sort change.

```sh
make example-evolution ROOT=rekey
make schema-diff ROOT=rekey NEXT=rebuild.toml
make rebuild ROOT=rekey NEXT=rebuild.toml
make rebuild ROOT=rekey NEXT=rebuild.toml APPLY=1
```

In Rust, create the initial settings with `Settings::daily` or `Settings::daily_versioned`. Call `EvolvingDay::create(settings, 19700101)` for 1970-01-01 or `EvolvingDay::open(root)` for an existing catalog. Obtain both objects together with `owner.current()`. The return value contains a settings copy and an `Arc<Partition>`. Keep the handle alive as long as its snapshots are needed.

For a new contract, generate fresh settings from the complete new schema with empty input hashes. Increase the schema version and the top-level TOML generation. Preserve all prior fields in order. Append nullable fields with fresh IDs. Supply a single filename inside the owner directory to `owner.proposed(path, false)`, or pass the new TOML to `owner.candidate(text, false)`. Call `owner.preview(&plan)` then `owner.execute(&plan)`. For a rebuild set the flag to true and use a new table ID. The [migration traits](../src/migration.rs) are available through the owner and `owner.migration(&plan)`.

Refresh the configuration and file together after cutover. Bind an earlier view catalog once with `views.projected(&file)`. Bind individual views to fresh guards on that file. This also works for strict generated plans over the original fields. A changed key, sort or column type fails validation. Writers must supply the entire current row. A retired writer returns `StaleOwner`.

On `Conflict`, release competing owners or let an active rewrite finish. A concurrent append during the copy also causes a conflict. Reload the current configuration before retrying. On `UnknownOutcome` drop all handles, reopen and inspect the selected generation first. A damaged root pair blocks migration even when an older reader can recover one valid prefix. Keep the files for recovery and reconcile with a verified backup before resuming. Earlier files and incomplete candidates remain on disk. Keep them until all readers finish and the new generation has been independently verified. See the [limits and recovery checks](stages/1.15.0.md#day-catalog).

## Coordinate local processes

Run `make example-coordinated ROOT=writers` once on a short, unused path. The [example](../clients/rust/examples/coordinated.rs) creates a mode 0700 directory and `journal.mpart`. It opens two producers, pins a copy, revokes the first epoch and resubmits the second batch. The socket disappears at shutdown. Check the result with `make check-file FILE=writers/journal.mpart`.

In the owner process, select `process::Profile::MultiProcess` with `coordinator: LocalAuthority::NAME.into()`. Pass the capabilities from `LocalAuthority::capabilities(path)` and a `QueueOptions` with a positive retention window to `LocalAuthority::create` or `open`. The profile is an explicit application setting for a standalone journal. Daily table TOML still rejects coordinated ownership. Use raw append-only or versioned file options. Keep the socket in an existing canonical private directory owned by the effective user. Use short paths and trusted ancestors. Treat access to the directory as permission to read and write the entire journal.

In each producer call `RemoteWriter::connect(socket, &options)` with identical options. Use `accept(id, &rows)` for a nonempty batch with a distinct 16-byte ID. An accepted ticket can still be pending. Use `barrier(ticket)` to wait for the captured prefix or `force_sync()` for all preceding admissions. Group rows into batches to amortize one connection per call. Call `snapshot()` for a bounded, ordered copy. It can lag pending admissions. The copy survives owner shutdown. Inspect the live owner from another terminal with `make owner-status SOCKET=/absolute/private/dir/s`. The command does not open the partition.

Call `handoff(expected_epoch)` on the authority to close admission, drain and revoke connected producers. The optional `Coordinator` lease is exclusive. Releasing it performs the same handoff. Reconnect after `StaleOwner`. Never reconstruct a ticket from a number. After a lost reply, retry only the same ID with identical rows within the configured retention window. A mismatched payload returns `Conflict`. Reconcile from durable records after expiry, clock changes or a lost publication barrier.

For a new process, call `shutdown()` then drop the authority before reopening. A suspended owner still holds the file lock. After a crash choose a fresh socket path and recover the same journal before resubmission. Never unlink an active endpoint. A non-contiguous durable prefix prevents coordinated startup. See [bounds and recovery](stages/1.16.0.md#local-authority).

## Use Python

The [Python 1.0.0 guide](../clients/python/README.md) covers creation, reopening, typed errors, conditional updates and cancellation. This adapter uses [two exact Trade profiles](../clients/conformance/README.md#trade-exchange) and a private local worker. Close a writer before transferring ownership. Use `ids_above` for projected reads and `total` for the built-in aggregate to avoid constructing every row in Python. Use [the native API](../clients/rust/README.md) for custom schemas or other plans. See [measurements and limits](stages/1.17.0.md).

## Use Node.js

The [Node.js 1.0.0 guide](../clients/nodejs/README.md) demonstrates exact BigInt fields, decimal coefficients, tokens and errors on the same Trade files. Read `client.capabilities` before issuing a request. Keep the token from `get` for a conditional price patch. Use `for await` over `batches()` for owned rows. Cancelling `barrier(ticket, { signal })` stops the wait. Call `barrier(ticket)` again to check the durable prefix. Always await `close()` when done. Use `make conformance` to compare the [three adapters](../clients/conformance/README.md#trade-exchange) and [the stage report](stages/1.18.0.md) to assess conversion and event-loop costs.

## Stream ordered Trade data

Check the negotiated operations for `stream`, `resume` and `cancel`. On an append-only file ordered by ID, use `stream(1024)` for rows, Python `column_batches(1024, timestamps=False)` or Node.js `columnBatches(1024, false)` for IDs and prices. [Typed pages](features/50-column-buffers.md) retain their own storage. Use a page cap from 1,024 to 8,192. Close a Python generator with `contextlib.closing` or use `for await` in Node.js for prompt cancellation on early exit.

Only successful exhaustion confirms the [whole scan](features/49-stream-pages.md). Later corruption or out-of-order IDs can fail after delivery. Use `scan()` when sorting or validation before the first result is required.

## Share a memory budget

With the [experimental Rust APIs in 1.22.0](stages/managed-reads.md), create one pool for cooperating owners. Pass it by reference or clone it across threads. Set `query.index` to `pages` for indexed reads. Reuse the same managed snapshot to benefit from the cache.

```rust
fn managed_count(file: &mpblaze_base::engine::Partition) -> mpblaze_base::Result<usize> {
    use mpblaze_base::{accelerators::BatchCursor, engine::MemoryBudget, query::Query};
    let budget = MemoryBudget::new(64 << 20);
    let mut query = Query::all(file.schema());
    query.index = Some("pages".into());
    let mut count = 0;
    {
        let pin = file.managed_snapshot(&budget, 1 << 20)?;
        for _ in 0..2 {
            count = 0;
            let mut cursor = pin.cursor(&query, &[])?;
            while let Some(batch) = cursor.next_batch()? {
                count += batch.data.rows;
            }
        }
    }
    assert_eq!(budget.used(), 0);
    Ok(count)
}
```

With a bound catalog, call `pin.aggregate(&views, "candles", &args, workers, 1 << 20)` to allow 1 MiB for group storage. For tuned ingestion pass the pool as the final argument to `Buffered::create_managed` or `Buffered::open_managed`. Drop cursors, snapshots and owners when finished. On `Backpressure`, reduce concurrent work or the requested allowances. Check [accounting limits](features/56-managed-reads.md) before sizing a process.

For fixed-width shards construct `ShardWork { budget: &budget, sort_bytes: 262144, spill_directory: Some(scratch), max_spill_bytes: 268435456 }`. Supply an existing trusted local directory as `scratch: &Path`. Call `table.read_bounded(&query, &work)` or `table.ohlcv_bounded(&query, price_id, volume_id, &work)`. Use a page limit to bound returned rows. Setting the directory to `None` disables [temporary runs](features/45-shard-reads.md#bounded-shard-pages). An OS write failure or exhausted disk allowance fails the operation. Retry with a fresh query after resolving the cause.

## Publish a file for another process

A strict append-only writer can call `writer.publish_snapshot(path)?` with an unused path in a trusted directory outside table roots. Send the published name to a reader only after success. In the other process set `options.storage.read_only = true` and call `Local.open_file(path, &options)?` with the original profile. Each call creates an independent owner-readable file. The writer pauses during the copy. Later updates require a new name. The application owns retention and removal. Do not change permissions or edit the copy.

Direct access to the writer's inode still conflicts. After `UnknownOutcome`, inspect and verify the destination before retrying. Do not replace a prior snapshot. See the [process example](../tests/published.rs) and [publication guarantees](features/07-concurrency.md#publish-an-independent-snapshot).
