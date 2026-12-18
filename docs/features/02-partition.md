# Partition files and routing

[Rust contract](../../src/partition.rs) | [Roadmap](../../README.md)

## Extensions

See [1.20 local hash shards](44-shard-writes.md) for parallel strict writes across pinned roots and [v2 routing policies](47-route-policies.md) for explicit placement and owner handoff.

## Design and usage

### Concurrent and sealed partitions

Group writes by route and track each result independently. If January 2 is sealed and January 3 is open, report the rejected January 2 batch separately. Never replay a successful append to January 3 merely because the other batch failed.

The physical sort key can start with venue and time while the version index uses identity. If the sort key can change, maintain both old and new locations until resolution. Prefer immutable sort components for efficient range scans.

The lifecycle is OPEN, SEALING, then SEALED. An open partition accepts writes and supports snapshots while compaction runs. Sealing rejects new writes and drains accepted work. A sealed partition is final. See [sealing](11-seal.md) and [concurrency](07-concurrency.md).

## Acceptance checks

- Route keys on both sides of UTC midnight. Reopen after a configuration reload and verify identical paths for the original keys.
- Reject an escaped parent directory, two IDs mapped to one file and a file with a different table UUID before writing.
- Race two creators of one route. Exactly one creates the file. Hold publication on that route and verify that another open partition can progress.

## Implemented behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.1.0](../stages/1.1.0.md) | Experimental | Resolve one file per UTC day and report an independent outcome per day. |
| [1.4.0](../stages/1.4.0.md) | Experimental | Admit independent batches concurrently across partitions. |
| [1.8.0](../stages/1.8.0.md) | Experimental | Reject late writes to a sealed route. |

Use `ArchiveTable` for a new daily table with sealing enabled. The [route tests](../../tests/routing/archive.tests.rs) verify a late write fails independently of the next day. See the [example](../../clients/rust/examples/sealing.rs) and [tests](../../tests/sealing/mod.rs).

Create a separate `Buffered` owner for each standalone partition. Different owners can admit the same retry ID independently. Sync and shutdown are per owner. The UTC table continues to use strict routing.

Rust `mpblaze-base` 1.4.0 on the experimental local profile. See the [example](../../clients/rust/examples/ingestion.rs), [tests](../../tests/ingestion/mod.rs) and [operating limits](../user-guide.md#share-a-buffered-owner).

### Choose the partition before admitting a batch

The [daily example](../../clients/rust/examples/daily.rs) creates a [`DailyTable`](../../src/engine/table.rs) from a [timestamp key](01-schema.md#implemented-behavior). `Router::partition` takes exactly eight bytes, the signed Unix timestamp in nanoseconds in little-endian order. Supply only the clock value even for a composite record key. The partition ID is the numeric UTC date `YYYYMMDD`. `Router::file` validates the calendar date and returns a relative path. For example, `-1` ns selects `19691231` and `1969/12/31.mpart`. The supported days span 1677-09-21 through 2262-04-11.

`Table::create_partition` creates a new file exclusively for a key. `Table::open_partition` opens an existing file by ID. Both return a handle that enforces the selected day on row and column writes. On `DailyTable`, `sealed_partition` returns `Unsupported`. The table computes paths on demand without discovering files or checking historical row timestamps.

### Submit more than one day

`DailyTable::append` uses one [configuration generation](12-configuration.md#reload-safely) for the request. It groups rows by UTC day, validates each group and probes existing paths before writing. Invalid rows and detected identity collisions reject the request. A competing writer or a failure to create one date directory can fail just that route. The writer attempts each group once, in chronological order, preserving input order within a day.

An outer success contains one `RouteOutcome` per day. Check every `result`. A ticket identifies a commit only within its partition. There is no cross-file transaction or automatic replay. Retain successes and [reconcile uncertain outcomes](../user-guide.md#recover-after-a-failure) before retrying. The [daily routing tests](../../tests/routing/daily.rs) exercise midnight, leap days, competing creators, partial failures and reopen through both APIs.

### Validate paths and ownership

The lower-level Rust [`TableRoot`](../../src/engine/disk/local/root.rs) implements [`FileFactory`](../../src/engine.rs) for explicit paths in the form `YYYY/MM/DD.mpart`. Use a directory tree under application control. Prevent external changes to links, mount points and directory names. Pin an existing directory with trusted ancestors using `TableRoot::open`. Call `create_file` with a relative path and append-only options. Drop the writer before reopening through the same root or through `Local` with the full path.

Creation publishes a fully initialized file using an exclusive rename. A crash before publication may leave an unreferenced staging file. The file layer checks the path shape, opens each child relative to its parent descriptor and rejects symlinks and multiply linked files. It checks the table ID, partition ID and schema on reopen. The caller still supplies the calendar date and matching partition ID. The [integration tests](../../tests/routing/mod.rs) cover races, independently writable files, directory renames and rejected paths.

Direct 1.0.0 file access and explicit `TableRoot` paths bypass the table's day and request limits. Check existing data before adopting a file. Its descriptor alone cannot establish that every row belongs to the expected day.

Verified: routing tests on macOS APFS | Assumptions: trusted root ancestors | Check before sharing: Linux qualification.
