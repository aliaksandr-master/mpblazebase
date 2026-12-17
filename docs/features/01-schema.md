# Typed records and schemas

[Rust contract](../../src/schema.rs) | [Roadmap](../../README.md)

## Design and usage

### Define a record before creating a file

Supply a `schema::Record` directly or obtain it from `TypedRecord::descriptor()`. For a minimal trade, assign ID 1 to `trade_id: u64` and ID 2 to `price_ticks: i64`. Use field 1 for the key and ascending sort. Encode `(42, 120)` and `(42, 90)` with that descriptor. An append-only scan returns both rows. Declaring a key alone never enables replacement.

Pass the descriptor in [FileOptions](../../src/accelerators.rs) with the table ID, partition ID, `FileMode::AppendOnly`, positioned storage, `SyncPolicy::Strict` and `Compression::Uncompressed`. Use `FileFactory::create_file` for a new path and `open_file` for an existing one. Reopening must verify those identities before accepting a batch.

A schema assigns stable IDs, types, nullability and parameters to fields. Identity, partition routing and physical order are separate choices. A trade can use `(venue, trading_day, trade_id)` as its key when the day is part of its identity. Do not add a day to a globally unique identity merely to accelerate scans.

The file contains a canonical schema descriptor. `schema_hash` covers the schema name, version and ordered field descriptors. `contract_hash` covers the append-only mode, key fields and ascending sort order. The [table configuration](12-configuration.md) binds both digests to the chosen routing field in a separate `route_hash`. See [migration](13-migration.md) for schema changes.

At creation, validate every field and comparator before publishing a root. On reopen, compare the embedded descriptor with the requested one. In the strict profile, reject a mismatch even if the caller only wants a subset. See the [compatibility rules](../compatibility.md) for older programs.

### Types and fingerprints

The proposed type registry includes booleans, fixed-width signed and unsigned integers, floating point, fixed-precision decimals, UTF-8, binary, UUID, dates, timestamps with units, durations, arrays and nested records. Parameters such as scale, timezone policy, field presence and null ordering belong to the contract. Reject unknown required types, repeated IDs, nullable identity fields and ambiguous key comparisons. Field IDs are never reassigned. A type name alone cannot establish compatibility.

A Rust derive can emit a static descriptor, key comparator and borrowed column accessors. Use canonical encoding for schema fingerprints, including parameters, nullability and historical defaults. Keep operational settings out of that fingerprint.

## Acceptance checks

- Declare field ID 2 twice, then try a nullable identity. Both creations must fail without a published file.
- Reopen with the same IDs but a different price scale or signedness. Reject the incompatible type before decoding rows.
- Change the key without changing the fields. Reject the contract mismatch. After a compatible migration, verify the historical default for every old row.

## Implemented behavior

Rust 1.15.0 supports the [single-day workflow](../user-guide.md#change-a-day-schema) on a dedicated local root. See the [example](../../clients/rust/examples/evolution.rs), [generation tests](../../tests/evolution/mod.rs) and [projection tests](../../src/engine/named/projected.tests.rs).

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.15.0](../stages/1.15.0.md) | Experimental | Validate a trailing nullable extension and preserve field IDs. |
| [1.0.0](../stages/1.0.0.md) | Experimental | Require an exact descriptor match when opening a single append-only file. |
| [1.1.0](../stages/1.1.0.md) | Experimental | Bind the daily route to a non-nullable timestamp field in the record key. |
| [1.5.0](../stages/1.5.0.md) | Experimental | Opt in to a revision field and replacement order. |

Declare an explicit nonempty identity and a separate non-nullable `u64` revision. `FileOptions::versioned` selects mode 2. The revision field ID participates in the contract fingerprint. Append-only files retain the original fingerprint rule.

Rust `mpblaze-base` 1.5.0 on the experimental local profile. See the [example](../../clients/rust/examples/replacement.rs), [reference tests](../../tests/replacement/mod.rs) and [usage guide](../user-guide.md#replace-rows-by-revision).

Use `FileOptions::append_only` with nonzero schema version. Pass empty fingerprints to derive both from the canonical descriptor, or supply matching BLAKE3 digests. Null identity, duplicate fields and incompatible reopen fail. The [positional descriptor](../../src/engine/metadata/wire.rs) uses numeric type tags and field IDs. User-defined record and field names occur once in the trailing UTF-8 pool. See [validation](../../src/engine/metadata.rs).

Rust `mpblaze-base` 1.0.0 on the [experimental local profile](../stages/1.0.0.md). See the [running example](../../clients/rust/examples/durable.rs) and [round-trip tests](../../tests/durable.rs).

For a daily table, pass the stable field ID to `Settings::daily`. The logical type must be `timestamp` with the single parameter `"ns"`. Its physical row value is `Cell::I64`. A field's position in the record can differ from its ID. The [daily example](../../clients/rust/examples/daily.rs) uses a timestamp key. The [settings tests](../../src/engine/table/settings.tests.rs) also exercise a second eligible timestamp and reject a changed route with a stale fingerprint.

Verified: local Rust tests | Assumptions: cooperative local access | Check before sharing: device qualification.
