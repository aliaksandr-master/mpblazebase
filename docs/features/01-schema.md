# Typed records and schemas

[Rust contract](../../src/schema.rs) | [Roadmap](../../README.md)

## Planned behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.1.0](../stages/1.1.0.md) | Planned | Bind routing to immutable key fields in the table contract. |
| [1.5.0](../stages/1.5.0.md) | Planned | Opt in to a revision field and replacement order. |
| [1.15.0](../stages/1.15.0.md) | Planned | Validate additive changes against the fields each reader needs. |

## Design and usage

### Define a record before creating a file

Supply a `schema::Record` directly or obtain it from `TypedRecord::descriptor()`. For a minimal trade, assign ID 1 to `trade_id: u64` and ID 2 to `price_ticks: i64`. Use field 1 for the key and ascending sort. Encode `(42, 120)` and `(42, 90)` with that descriptor. An append-only scan returns both rows. Declaring a key alone never enables replacement.

Pass the descriptor in [FileOptions](../../src/accelerators.rs) with the table ID, partition ID, `FileMode::AppendOnly`, positioned storage, `SyncPolicy::Strict` and `Compression::Uncompressed`. Use `FileFactory::create_file` for a new path and `open_file` for an existing one. Reopening must verify those identities before accepting a batch.

A schema assigns stable IDs, types, nullability and parameters to fields. Identity, partition routing and physical order are separate choices. A trade can use `(venue, trading_day, trade_id)` as its key when the day is part of its identity. Do not add a day to a globally unique identity merely to accelerate scans.

The file contains a canonical schema descriptor. `schema_hash` covers field IDs and types. `contract_hash` covers keys, routing, ordering and version comparison. A schema change follows [configuration](12-configuration.md) and [migration](13-migration.md). Views and generated code bind to compatible versions.

At creation, validate every field and comparator before publishing a root. On reopen, compare the embedded descriptor with the requested one. In the strict profile, reject a mismatch even if the caller only wants a subset. See the [compatibility rules](../compatibility.md) for older programs.

### Types and fingerprints

The proposed type registry includes booleans, fixed-width signed and unsigned integers, floating point, fixed-precision decimals, UTF-8, binary, UUID, dates, timestamps with units, durations, arrays and nested records. Parameters such as scale, timezone policy, field presence and null ordering belong to the contract. Reject unknown required types, repeated IDs, nullable identity fields and ambiguous key comparisons. Field IDs are never reassigned. A type name alone cannot establish compatibility.

A Rust derive can emit a static descriptor, key comparator and borrowed column accessors. Use canonical encoding for schema fingerprints, including parameters, nullability and historical defaults. Keep operational settings out of that fingerprint.

## Acceptance checks

- Declare field ID 2 twice, then try a nullable identity. Both creations must fail without a published file.
- Reopen with the same IDs but a different price scale or signedness. Reject the incompatible type before decoding rows.
- Change the key without changing the fields. Reject the contract mismatch. After a compatible migration, verify the historical default for every old row.

## Implemented behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.0.0](../stages/1.0.0.md) | Experimental | Require an exact descriptor match when opening a single append-only file. |

Use `FileOptions::append_only` with nonzero schema version. Pass empty fingerprints to derive both from the canonical descriptor, or supply matching BLAKE3 digests. Null identity, duplicate fields and incompatible reopen fail. The [positional descriptor](../../src/engine/metadata/wire.rs) uses numeric type tags and field IDs. User-defined record and field names occur once in the trailing UTF-8 pool. See [validation](../../src/engine/metadata.rs).

Rust `mpblaze-base` 1.0.0 on the [experimental local profile](../stages/1.0.0.md). See the [running example](../../clients/rust/examples/durable.rs) and [round-trip tests](../../tests/durable.rs).

Verified: local Rust tests | Assumptions: cooperative local access | Check before sharing: device qualification.
