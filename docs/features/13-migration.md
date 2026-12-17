# Schema evolution

[Rust contract](../../src/migration.rs) | [Roadmap](../../README.md)

## Design and usage

### Add a nullable field

Construct a `migration::Plan` from the current [schema](01-schema.md) to one with a fresh field ID 8 for nullable `fee_ticks: i64`. Include both settings versions in a `ConfigurationPlan` for a routed table. Validate before invoking `migrate`. Historical trade 42 has `fee_ticks = NULL`. New trade 43 written with a fee of 7 returns 7.

For a compatible field addition, writer D first publishes a contract with a stable new field ID and a NULL or fixed historical default. D then writes new segments. Readers A and B check the generation on a new snapshot, reload configuration and cache a compatible projection. An active query keeps its original plan. Old binaries must already support skipping unknown fields.

An application using its original 1.0 profile through a newer core keeps its existing behavior. A binary that does not understand a mandatory feature must reject it. Check the [compatibility policy](../compatibility.md) before publishing a change to shared files.

### Change a key or type

A full hash mismatch triggers compatibility checks for required fields and the contract. Unknown mandatory codecs and changed keys are errors. Changing types, ordering or routing requires rebuilding a new dataset, checking it and switching the catalog at a coordinated write boundary. Retain the old generation until readers finish.

A compatible addition can stay virtual for older pages. A later compaction may materialize defaults while preserving original version tokens. Keep old schema descriptors accessible as long as any segment or snapshot needs them. Never reinterpret a field ID. Rebuilding sealed files creates a separate target dataset under explicit migration control. A rebuild requires extra storage and a cutover protocol. Normal online compaction stays in one physical file.

## Acceptance checks

- Keep readers A and B pinned across the example addition. Compare their original projection with a fresh projection that includes fees.
- Compact older pages and compare historical defaults and full version tokens before and after the rewrite.
- Attempt to reuse ID 8 for a different type, change routing without rebuilding and install an unknown required decoder. Each must fail validation.
- Interrupt a rebuild before cutover. The original verified dataset must remain selectable.

## Implemented behavior

Rust 1.15.0 supports the [single-day workflow](../user-guide.md#change-a-day-schema) on a dedicated local root. See the [example](../../clients/rust/examples/evolution.rs), [generation tests](../../tests/evolution/mod.rs) and [projection tests](../../src/engine/named/projected.tests.rs).

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.15.0](../stages/1.15.0.md) | Experimental | Migrate a nullable addition or rebuild an append-only key in a separate file. |


Verified: local generation tests | Assumptions: cooperative local access | Check before sharing: storage qualification.
