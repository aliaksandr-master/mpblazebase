# Administration and CLI

[Rust contract](../../src/maintenance.rs) | [Roadmap](../../README.md)

## Design and usage

### Diagnose a file

Use `inspect` on `trades.mpart` in read-only mode. For a file with partition ID 7, generation 12 and a valid open root, expect those identifiers, OPEN, the schema and the storage capabilities. Run `check` to validate the root and referenced structure. A directory checksum failure must produce a failing result and an actionable diagnostic. Neither operation repairs the file.

These operation names describe the proposed CLI. Rust callers pass a `Command`, `Mode` and `dry_run` flag to `CommandControl::execute`. Use administrative mode for changes. Reject unsupported commands and unavailable guarantees explicitly.

### Plan maintenance

Verification checks structure and checksums, while a full content pass is an explicit operation. A rebuild compares transformed live keys and control aggregates before a coordinated switch. Space reservations must account for output, metadata, active writes and pinned snapshots. Insufficient reserve delays work or applies backpressure.

| Proposed operation | Result |
| --- | --- |
| inspect, check, verify | Header and capability report, structural validation, optional full payload and digest pass. |
| analyze, stats | Segment and hole counts, live, obsolete, pinned and reusable bytes, largest free span, overlap depth and dirty coverage. |
| sync, compact, optimize, defragment, seal | Request the owner to apply the selected operation, with progress and outcome. |
| migrate, rebuild | Compare source and target TOML, map fields, rewrite and verify each target partition, then coordinate cutover. |
| codegen | Generate selected ordinary and aggregate Rust views. |

Calculate fragmentation as reusable internal hole bytes divided by allocated arena bytes, excluding the free suffix. For 20 MiB of holes in a 100 MiB arena, report 20%. Report an empty arena separately. Label estimated, exact and unknown values individually.

Install signal handling only on request. The handler notifies a worker, which stops admission, drains and syncs with a deadline. An external force-sync uses an owner control channel. Abrupt termination and power loss cannot run shutdown hooks. See [storage](03-storage.md) and [migration](13-migration.md).

## Acceptance checks

- Compare identifiers and errors from Rust and CLI inspection. Compare file bytes before and after read-only operations.
- Request a modifying command in read-only mode, then preview it administratively. Neither may publish a root.
- Interrupt a rewrite and reopen the last complete generation. Verify that a failed sync or expired shutdown deadline cannot report success.

## Implemented behavior

Rust 1.15.0 supports the [single-day workflow](../user-guide.md#change-a-day-schema) on a dedicated local root. See the [example](../../clients/rust/examples/evolution.rs), [generation tests](../../tests/evolution/mod.rs) and [projection tests](../../src/engine/named/projected.tests.rs).

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.16.0](../stages/1.16.0.md) | Experimental | Inspect the live broker with `mpblaze owner-status SOCKET`. See the [CLI and process test](../../tests/coordinated.rs). |
| [1.15.0](../stages/1.15.0.md) | Experimental | Compare, preview and install day contracts. |
| [1.0.0](../stages/1.0.0.md) | Experimental | Inspect one file by path and check structural integrity without modifying it. |
| [1.1.0](../stages/1.1.0.md) | Experimental | Resolve a UTC day from the saved table configuration without opening a partition. |
| [1.4.0](../stages/1.4.0.md) | Experimental | Ask the owner to sync and handle opt-in shutdown signals. |
| [1.7.0](../stages/1.7.0.md) | Experimental | Analyze space and request compaction or defragmentation. |
| [1.8.0](../stages/1.8.0.md) | Experimental | Seal partitions and verify their logical content digests. |
| [1.13.0](../stages/1.13.0.md) | Experimental | Generate typed Rust code for selected views. |

Use `mpblaze seal FILE --dry-run` to preview, `mpblaze seal FILE` to apply or resume, and `mpblaze verify FILE` to check logical contents. See [CLI tests](../../tests/cli.rs) and the [operating guide](../user-guide.md#seal-a-partition). See the [example](../../clients/rust/examples/sealing.rs) and [tests](../../tests/sealing/mod.rs).

Use [maintenance commands](../user-guide.md#compact-a-partition) for closed MPC1 files. Make previews by default. Direct CLI commands require `--dry-run` to preview. The [CLI tests](../../tests/cli.rs) compare file bytes across previews. See the [example](../../clients/rust/examples/compaction.rs) and [tests](../../tests/compaction/mod.rs).

Keep the guard from `owner.serve_control(path)` alive. Run `mpblaze force-sync SOCKET` from the same user account in a private directory. Opt in separately to signal-triggered shutdown and observe the one-time result. See the [control tests](../../src/engine/buffered/control.tests.rs).

Rust `mpblaze-base` 1.4.0 on the experimental local profile. See the [example](../../clients/rust/examples/ingestion.rs), [tests](../../tests/ingestion/mod.rs) and [operating limits](../user-guide.md#share-a-buffered-owner).

Use [mpblaze](../../src/bin/mpblaze.rs) with `inspect FILE` or `check FILE`. `inspect` reads only the roots and descriptor. `check` also verifies the committed chain, pages and usage counters. Both report identity, active generation, both root slots, schema and capabilities. An invalid or unexpectedly empty root slot causes a warning in the report and a nonzero exit from `check`. The unused slot at generation zero is normal. The [CLI tests](../../tests/cli.rs) compare bytes and Rust diagnostics.

Rust `mpblaze-base` 1.0.0 on the [experimental local profile](../stages/1.0.0.md). See the [running example](../../clients/rust/examples/durable.rs) and [round-trip tests](../../tests/durable.rs).

### Inspect a route

After the [daily example](../../clients/rust/examples/daily.rs), run `make route ROOT=trades NS=0`. The CLI syntax is `mpblaze route ROOT TIMESTAMP_NS`. Pass a signed 64-bit Unix timestamp in nanoseconds.

```text
partition=19700101 generation=1 path=1970/01/01.mpart storage=Positioned ignored_hints=[]
```

`generation` belongs to `mpblaze.toml`. The final field lists quoted, escaped names from `[hints]`. The CLI loads the persisted settings, while `DailyTable::inspect_route` uses its handle's active configuration. Both resolve a path without creating the partition or checking its contents. Use `check FILE` to verify a file separately. The [route tests](../../tests/cli.rs) cover negative timestamps, overflow, hints and absent files.

Use `mpblaze explain-view FILE VIEWS NAME` in [1.11.0](../stages/1.11.0.md) to validate all named definitions and print the selected plan's dependencies without scanning pages. See the [example](../../clients/rust/examples/views.rs) and [CLI tests](../../tests/cli.rs).

See the [generated consumer](../../clients/rust/examples/compiled/execute.rs), [operating guide](../user-guide.md#compile-selected-views) and [CLI tests](../../tests/cli.rs). Use `mpblaze codegen FILE VIEWS NAME...` to emit selected Rust modules and `explain-view` for dependencies.

Verified: local Rust tests | Assumptions: cooperative local access | Check before sharing: device qualification.
