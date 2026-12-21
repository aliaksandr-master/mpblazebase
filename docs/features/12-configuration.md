# Table configuration

[Rust contract](../../src/config.rs) | [Roadmap](../../README.md)

## TTL in 1.23.0

The [retention stage](../stages/ttl.md) supports top-level `[[ttl]]` entries in `mpblaze.toml` for [table-wide rules](57-ttl.md#declare-rules-in-mpblazetoml). They are required settings, never hints or standalone `[compaction]` options. Declare the section at creation on a raw daily table. Use root-level `ttl = []` to suspend expiry on reload. Existing unmanaged profiles reject upgrades by reload. See the [operating guide](../user-guide.md#expire-and-restore-rows).

Configure [recovery per delete rule](57-ttl.md#configure-recovery-per-rule) with `name`, `recoverable` and `recovery_period`. Reload affects future deletions only. A shorter period or a disabled policy cannot shorten an existing recovery window.

## Implemented behavior

The [1.16.0 Rust example](../../clients/rust/examples/coordinated.rs) selects `local-mpq1` in the application. One local authority owns an existing MPQ1 profile. [Process tests](../../tests/coordinated.rs) exercise alias rejection, handoff and recovery. See the [operating guide](../user-guide.md#coordinate-local-processes).

Rust 1.15.0 supports the [single-day workflow](../user-guide.md#change-a-day-schema) on a dedicated local root. See the [example](../../clients/rust/examples/evolution.rs), [generation tests](../../tests/evolution/mod.rs) and [projection tests](../../src/engine/named/projected.tests.rs).

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.16.0](../stages/1.16.0.md) | Experimental | Require explicit process profile, storage support and a retry window. |
| [1.15.0](../stages/1.15.0.md) | Experimental | Switch the settings and file of one UTC day as a unit. |
| [1.1.0](../stages/1.1.0.md) | Experimental | Generate a daily table contract, preserve optional hints and reload the request limit. |
| [1.4.0](../stages/1.4.0.md) | Experimental | Configure queue limits and sync scheduling. |
| [1.5.0](../stages/1.5.0.md) | Experimental | Declare replacement semantics explicitly for new contracts. |
| [1.7.0](../stages/1.7.0.md) | Experimental | Choose automatic or manual compaction. |
| [1.11.0](../stages/1.11.0.md) | Experimental | Validate and atomically replace an in-memory catalog of named views. |

Use a standalone [views document](15-views.md) alongside daily settings. Daily TOML still rejects inline views and [schema migration](13-migration.md) sections.

Load a standalone document using `ViewCatalog::load` or `ViewCatalog::from_toml`. All definitions must pass before `reload` installs a higher generation. See the [example](../../clients/rust/examples/views.rs), [file and concurrency tests](../../tests/named/mod.rs) and [operating guide](../user-guide.md#named-views).

The Rust owner parses a standalone [compaction policy](../user-guide.md#compact-a-partition) using `CompactionOptions::from_toml`. Daily routing settings remain separate. See the [example](../../clients/rust/examples/compaction.rs) and [tests](../../tests/compaction/mod.rs).

`Settings::daily_versioned` selects `[storage]` mode `versioned` and a numeric `[schema]` revision field ID (`revision_field`). The routing timestamp remains part of the key. Switching modes on reload fails. See the [daily tests](../../tests/routing/versioned.rs).

Rust `mpblaze-base` 1.5.0 on the experimental local profile. See the [example](../../clients/rust/examples/replacement.rs), [reference tests](../../tests/replacement/mod.rs) and [usage guide](../user-guide.md#replace-rows-by-revision).

Pass `QueueOptions` separately to each `Buffered` owner. Set positive byte, row, waiter and delay limits. A configured retry window requires IDs. These settings are local to the handle and do not change the daily TOML schema.

Rust `mpblaze-base` 1.4.0 on the experimental local profile. See the [example](../../clients/rust/examples/ingestion.rs), [tests](../../tests/ingestion/mod.rs) and [operating limits](../user-guide.md#share-a-buffered-owner).

### Create a table description

Run `make example-table ROOT=trades` with a new directory name to inspect a complete `trades/mpblaze.toml`. The [Rust example](../../clients/rust/examples/daily.rs) calls `Settings::daily(root, table_id, schema, field_id)`. This validates the [file descriptor](01-schema.md#implemented-behavior), computes its fingerprints and generates TOML in memory. `Local.create(&settings)` requires an existing root and publishes the configuration exclusively. The root path stays outside the TOML.

For append-only tables the [settings implementation](../../src/engine/table/settings.rs) accepts one fixed profile. The persisted file is UTF-8 and limited to 4 MiB. Keep a backup of this file along with the partitions.

| Location | Required settings |
| --- | --- |
| Top level | `generation` starts at 1. Its value must equal `Settings.version`. |
| `[table]` | `id` is the 16-byte table ID in 32 lowercase hexadecimal digits. `partition_field` is a numeric key field ID. `path` is `"{year}/{month}/{day}.mpart"`, `timezone` is `"UTC"` and `unit` is `"ns"`. `route_hash` binds this daily rule to the table and schema. |
| `[storage]` | `profile = "local"`, `access = "positioned"`, `mode = "append-only"`, `compression = "raw"`, `durability = "strict"` and `multi_process = false`. |
| `[schema]` | `name`, `version`, `schema_hash`, `contract_hash`, `key_fields` and `sort_ascending`. Both ID lists are ordered. |
| `[[schema.fields]]` | Each field supplies `id`, `name`, `type`, `parameters`, `codecs` and `nullable` in descriptor order. The clock uses `type = "timestamp"`, `parameters = ["ns"]` and `nullable = false`. |
| `[limits]` | `max_rows` ranges from 1 through 1,000,000 and defaults to 1,000,000 in generated settings. |

The schema version and configuration generation are separate positive TOML integers up to `i64::MAX`. The [file fingerprints](../../src/engine/metadata/wire.rs) cover the canonical descriptor and key order. The route fingerprint is the hexadecimal BLAKE3 digest of the bytes `MPB2/daily/UTC/ns`, the raw table ID, the little-endian 32-bit field ID and the two binary digests in schema then contract order. It detects inconsistent edits, including switching between two eligible timestamps. Anyone able to replace the entire file can also recompute these hashes. Protect the directory from external changes.

### Reload safely

`DailyTable::load(root)` validates the saved configuration without visiting partition files. Use `Local.open(&settings)` when both generation and source text must match a caller's copy. The table verifies individual file identities when accessing [a route](02-partition.md#implemented-behavior).

Start with `table.generate()?` to copy the active settings. Change `max_rows` or advisory hints in that copy. For example, to admit one row per request after generation 1, set `max_rows = 1` and `generation = 2` in the TOML and set `candidate.version = 2`. Call `table.reload(&candidate)?`. A two-row request now exceeds the limit even when each row routes to a different day. Per-file cell, byte and capacity limits still apply.

The [table](../../src/engine/table.rs) validates the candidate and requires the same root, table ID, routing field and schema. The generation must increase. Under a directory lock, [configuration storage](../../src/engine/disk/local/root/settings.rs) compares the saved text byte for byte with the previous source, including comments. A stale handle, a busy directory lock or a non-increasing generation returns `Conflict`. Serialize the entire generate, edit and reload sequence on a shared handle. A higher generation derived from an older copy can overwrite intermediate edits on that same handle. Do not edit the live file before calling `reload`.

Publication syncs the staged file, renames it and syncs the directory before switching the active settings. Validation failures preserve the previous configuration. If the final directory sync fails after rename, `UnknownOutcome` means the new text may already be visible. Reopen and reconcile the saved configuration before retrying.

Requests in progress, existing partition handles and independently loaded table handles retain their prior settings. A pinned scan continues on its original snapshot. New requests and partition handles on the updated table use the new limit.

### Forward-compatible settings

Optional hints belong under `[hints]`. For example, add this section to the candidate.

```toml
[hints]
cache_pages = 9
```

The table preserves the original text and reports ignored names through [route diagnostics](19-maintenance.md#inspect-a-route). Unknown required keys, malformed TOML and unsupported storage choices fail before publication.

## Acceptance checks

- [Settings tests](../../src/engine/table/settings.tests.rs) regenerate a descriptor and exercise invalid key types, fingerprints, limits and unknown required keys.
- [Storage tests](../../src/engine/disk/local/root/settings.tests.rs) exercise exclusive publication, stale text, concurrent reloads, file sizes and aliases.
- [Routing tests](../../tests/routing/daily.rs) check rejected reloads, a changed limit, a pinned scan, ignored hints and restart.

For [1.8.0 archives](../stages/1.8.0.md), `Settings::enable_sealing` adds `sealing = true` under `[storage]` and uses the `MPB2/daily/UTC/ns/MPS1` route hash domain. Removing the key from a saved contract invalidates the fingerprint. Reload cannot change lifecycle policy. See the [route tests](../../tests/routing/archive.tests.rs).

Verified: Rust settings and routing tests on macOS APFS | Assumptions: cooperative local access | Check before sharing: Linux qualification.
