# Ahead-of-time compilation

[Rust contract](../../src/codegen.rs) | [Roadmap](../../README.md)

## Design and usage

### Generate a typed entry point

A macro and further specialization of scan and aggregation operators remain planned. See [implemented integrations](#implemented-behavior) for build scripts and the CLI.

Pass the [view definitions](15-views.md) to `Generator::parse`, select `above_price` and call `generate` for the chosen integration. The output should expose a typed minimum parameter and trade ID and price fields. Bind decimal 100 against visible prices 90 and 120. Generated execution must return only the trade priced at 120.

Bind only the views requested by an application. A build script tracks the TOML and generator version as inputs. A macro can expose typed arguments and result records. A CLI can emit reviewable source for the same selected plans. A generated aggregate can specialize accumulation, merge and finalization. A generated row scan can specialize predicate, projection and decoding. Keep runtime checks for file compatibility and CPU features.

### Handle stale output

Generation checks types at build time and records schema, contract, view and function hashes. A changed dependency triggers regeneration. Runtime checks reject or safely fall back from stale artifacts according to the selected compiled, dynamic or hybrid mode. Fusion can combine compatible operations without changing semantics.

Validate a projected schema fingerprint, table contract, normalized view and function versions before executing. An unrelated additive column need not force rejection when the projection is proven compatible.

| Mode | After a referenced function changes |
| --- | --- |
| Dynamic | Bind a new typed plan using the available registry. |
| Compiled | Reject incompatible generated code before executing it. |
| Hybrid | Rebind dynamically if the new plan validates. Propagate validation errors otherwise. |

## Acceptance checks

- Generate only the requested view. Change its parameter type and verify that stale callers cannot execute the old signature.
- Change the version of a referenced function. Exercise all three modes and check the table above.
- Compare dynamic and generated results and errors at one snapshot for both row and aggregate views, including scalar [kernel](14-kernels.md) fallback.

## Implemented behavior

Rust 1.15.0 supports the [single-day workflow](../user-guide.md#change-a-day-schema) on a dedicated local root. See the [example](../../clients/rust/examples/evolution.rs), [generation tests](../../tests/evolution/mod.rs) and [projection tests](../../src/engine/named/projected.tests.rs).

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.15.0](../stages/1.15.0.md) | Experimental | Reuse strict generated views through a checked projection. |
| [1.13.0](../stages/1.13.0.md) | Experimental | Generate selected Rust row and aggregate functions and validate them before use. |

The [compiler](../../src/engine/named/compiler.rs) selects ordinary and grouped definitions from a pinned catalog. [Generated Rust](../../src/engine/named/emit.rs) contains a typed plan, argument encoder and result decoder. The [runtime](../../src/engine/named/artifact.rs) checks the schema, function registry, plan and [typed signature](../../src/engine/named/typed.rs). The scanner and reducer are shared. Macro integration remains planned.

Run the [consumer](../../clients/rust/examples/compiled/execute.rs) with the [guide](../user-guide.md#compile-selected-views). See [generator tests](../../src/engine/named/compiler.tests.rs), [runtime tests](../../src/engine/named/artifact.tests.rs) and [CLI tests](../../tests/cli.rs).

Verified: Rust on local APFS | Assumptions: trusted Rust build | Check before sharing: matching generator and runtime versions.
