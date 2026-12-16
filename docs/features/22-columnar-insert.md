# Native columnar insert

[Rust contract](../../src/accelerators.rs) | [Roadmap](../../README.md)

## Planned behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.0.0](../stages/1.0.0.md) | Planned | Submit aligned typed columns as one synchronous partition batch. |

A Rust caller passes typed arrays to `ColumnarWriter::insert_columns` for one open `.mpart` file. Each field ID identifies one typed array. Position `i` in every array belongs to the same input row. The writer validates the complete batch against the embedded [schema](01-schema.md) before publishing any rows.

For example, `trade_id = [7, 7, 9]` and `volume = [4, 6, 8]` produce three rows, including both trades with ID 7. A two-element volume array rejects the whole batch. Missing fields, repeated field IDs and incompatible physical types also fail validation.

The writer splits all columns at common row boundaries, writes raw pages and publishes their directory through the partition [commit protocol](05-commit.md). The writer secures all borrowed buffers before returning a ticket. Publication and durable synchronization have separate guarantees.

## Acceptance checks

- Read back all three pairs after `force_sync()` and reopen.
- Submit a malformed last column and verify that the previous snapshot remains current.

## Implemented behavior

None yet.

Verified: design scope only | Assumptions: proposed behavior | Check before sharing: implementation status.
