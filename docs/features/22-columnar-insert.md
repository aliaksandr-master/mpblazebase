# Native columnar insert

[Rust contract](../../src/accelerators.rs) | [Roadmap](../../README.md)

## Usage

A Rust caller passes typed arrays to `ColumnarWriter::insert_columns` for one open `.mpart` file. Each field ID identifies one typed array. Position `i` in every array belongs to the same input row. The writer validates the complete batch against the embedded [schema](01-schema.md) before publishing any rows.

For example, `trade_id = [7, 7, 9]` and `volume = [4, 6, 8]` produce three rows, including both trades with ID 7. A two-element volume array rejects the whole batch. Missing fields, repeated field IDs and incompatible physical types also fail validation.

The writer splits all columns at common row boundaries, writes raw pages and publishes their directory through the partition [commit protocol](05-commit.md). The writer secures all borrowed buffers before returning a ticket. Publication and durable synchronization have separate guarantees.

## Acceptance checks

- Read back all three pairs after `force_sync()` and reopen.
- Submit a malformed last column and verify that the previous snapshot remains current.

## Implemented behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.0.0](../stages/1.0.0.md) | Experimental | Submit aligned typed columns as one synchronous partition batch. |

[Partition](../../src/engine.rs) validates all borrowed fragments and publishes one raw batch. The [encoder](../../src/engine/data/pages.rs) merges validity bits, rebases variable offsets and writes one page per column in fragment order. A NULL has zero fixed bytes or an empty variable range. Splitting the input does not change the encoded bytes or the two size limits. Up to 64 MiB of variable input counts even at NULL positions. The independent 64 MiB encoded limit includes the directory and excludes discarded NULL data.

Validation precedes access and quota checks. Encoding runs outside the publication lock. Publication rechecks access and quota against the latest state. Invalid or rejected input leaves the previous root intact.

Rust `mpblaze-base` 1.0.0 on the [experimental local profile](../stages/1.0.0.md). See the [running example](../../clients/rust/examples/durable.rs) and [round-trip tests](../../tests/durable.rs).

Verified: local Rust tests | Assumptions: cooperative local access | Check before sharing: device qualification.
