# Vertical compaction

[Rust contract](../../src/accelerators.rs) | [Roadmap](../../README.md)

## Design and usage

`CompactionStrategy::Vertical` bounds fields per pass. The compactor pins input runs and builds an ordered row mapping. In append-only mode it retains every occurrence. In replacing mode it resolves winners and records any base rows needed by patches. Each pass reads a bounded set of fields and applies the same mapping to values and validity bits.

For example, sorted output keys `[1, 2, 3]` may come from rows `[A0, B0, A1]`. Separate price and volume passes must follow that sequence even when the source columns have different page boundaries. A patched price can come from a delta while volume comes from its base.

Reserve output inside the same partition file. The [publisher](10-compaction.md) validates all passes together and preserves later writes. An interrupted or over-budget rewrite leaves the prior directory authoritative. Retain tombstones and original logical version tokens where required.

## Acceptance checks

- Compare the result with a full-row merge using one field per pass.
- Interrupt between passes and verify that recovery exposes no mixed generation.

## Implemented behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.7.0](../stages/1.7.0.md) | Experimental | Merge keys once and rewrite wide payloads in bounded groups of columns. |

MPC1 gathers materialized field values using the retained physical order. A vertical merge limits fields per pass but still holds one output frame. The [wide schema tests](../../src/engine/pack.tests.rs) compare checkpoint bytes and corrupt the last pass. See the [example](../../clients/rust/examples/compaction.rs) and [tests](../../tests/compaction/mod.rs).

Verified: local Rust tests | Assumptions: cooperative local access | Check before sharing: device qualification.
