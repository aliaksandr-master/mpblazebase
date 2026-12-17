# MPBlazeBase clients

[Roadmap](../README.md) · [Compatibility contract](../docs/compatibility.md) · [Language bindings](../docs/features/21-bindings.md)

This repository owns the core, client packages and shared conformance cases. The native Rust client and both local adapters are experimental.

| Client | Implementation home | Current or first planned workflow | Status |
| --- | --- | --- | --- |
| [Rust](rust/README.md) | Root Cargo package and [src](../src/lib.rs) | [Coordinated writers](../docs/stages/1.16.0.md) | Experimental |
| [Python](python/README.md) | `clients/python/` | [Python release](../docs/stages/1.17.0.md) | Experimental |
| [Node.js](nodejs/README.md) | `clients/nodejs/` | [Node.js release](../docs/stages/1.18.0.md) | Experimental |
| Additional languages | `clients/<language>/` | First adapter release with conformance evidence | Planned |

A new client owns its adapter, manifest, packaging, examples, tests and release notes in its directory. Rust remains the native library at the repository root. Do not create a second Rust implementation. Each adapter advertises its package version, core version, supported operations and file profiles. Use a shared Rust engine and versioned function registry. Optional bindings must never add a language toolchain requirement to a core build.

The [1.1.0 table workflow](../docs/stages/1.1.0.md) is experimental in Rust. The [daily example](rust/examples/daily.rs) spans UTC midnight. Its [routing tests](../tests/routing/daily.rs) verify one outcome per partition and compare reads through both APIs. The result of each partition must remain visible to callers of any future adapter.

## Shared acceptance scenario

Write a raw fixture in Rust containing duplicate IDs, timestamps in nanoseconds, a null value and a decimal with scale. Open it from each available client. Verify full scans and equivalent errors. Use a separate versioned fixture for conditional mutation tests. Then write from each adapter that supports mutation, force a barrier, reopen from every other reader and compare values and ordering. Test incompatible required operations before writes and optional hints with the reference path.

Keep reusable fixtures and expected results under [conformance](conformance/README.md). A language-specific wrapper may add idiomatic syntax. It must preserve the engine's visibility, precision, lifetime and durability semantics.

Verified: Rust, Python and Node.js Trade round trips | Assumptions: local worker | Check before sharing: target runtime versions.
