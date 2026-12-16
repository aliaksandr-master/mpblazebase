# MPBlazeBase clients

[Roadmap](../README.md) · [Compatibility contract](../docs/compatibility.md) · [Language bindings](../docs/features/21-bindings.md)

This repository owns the core, client packages and shared conformance cases. Each client is planned. These folders document package boundaries and contain no installable packages.

| Client | Implementation home | First planned workflow | Status |
| --- | --- | --- | --- |
| [Rust](rust/README.md) | Root Cargo package and [src](../src/lib.rs) | [Durable storage](../docs/stages/1.0.0.md) | Planned |
| [Python](python/README.md) | `clients/python/` | [Python release](../docs/stages/1.17.0.md) | Planned |
| [Node.js](nodejs/README.md) | `clients/nodejs/` | [Node.js release](../docs/stages/1.18.0.md) | Planned |
| Additional languages | `clients/<language>/` | First adapter release with conformance evidence | Planned |

A new client owns its adapter, manifest, packaging, examples, tests and release notes in its directory. Rust remains the native library at the repository root. Do not create a second Rust implementation. Each adapter advertises its package version, core version, supported operations and file profiles. Use a shared Rust engine and versioned function registry. Optional bindings must never add a language toolchain requirement to a core build.

## Shared acceptance scenario

Write a raw fixture in Rust containing duplicate IDs, timestamps in nanoseconds, a null value and a decimal with scale. Open it from each available client. Verify full scans and equivalent errors. Use a separate versioned fixture for conditional mutation tests. Then write from each adapter that supports mutation, force a barrier, reopen from every other reader and compare values and ordering. Test incompatible required operations before writes and optional hints with the reference path.

Keep reusable fixtures and expected results under [conformance](conformance/README.md). A language-specific wrapper may add idiomatic syntax. It must preserve the engine's visibility, precision, lifetime and durability semantics.

Verified: directory layout | Assumptions: planned packages | Check before sharing: published versions.
