# Rust client

**Planned** · [First workflow](../../docs/stages/1.0.0.md) · [Client matrix](../README.md)

Use the [root Cargo package](../../Cargo.toml). The [public modules](../../src/lib.rs) are the native client. This directory is reserved for client-facing examples and integration notes.

## Planned behavior

Supply a typed schema and path, create a file through the [file contract](../../src/accelerators.rs), insert a column batch, force sync and reopen. Keep the guard and cursor alive while borrowing batch buffers. Check the [compile-only usage](../../tests/api.rs) for type relationships. No concrete factory exists yet.

## Acceptance checks

Verify the application builds with no Python or Node.js runtime. Exercise short reads, duplicate keys and snapshot lifetime. From 1.4.0, exercise the same workflow with a runtime-neutral async producer. Run the [shared cases](../conformance/README.md) on every supported version.

## Implemented behavior

None yet.

Verified: design scope only | Assumptions: planned client | Check before sharing: implementation evidence.
