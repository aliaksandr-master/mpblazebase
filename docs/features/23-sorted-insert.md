# Pre-sorted insert

[Rust contract](../../src/accelerators.rs) | [Roadmap](../../README.md)

## Design and usage

The caller requests `IngestOrder::Presorted`. The writer compares every pair of adjacent rows with the [schema](01-schema.md) comparator, including secondary fields, direction and null placement. It also checks the boundary between consecutive chunks of the same batch.

With ascending `(venue, time)`, `[(A, 10), (A, 10), (B, 3)]` qualifies. Both equal entries retain their original positions relative to each other. Changing the last tuple to `(A, 9)` produces `ContractMismatch` before admission. A valid batch can still overlap older segments. The separate [append optimization](25-append-path.md) requires a stronger boundary check.

Validation leaves the batch intact. The encoder consumes the original row order across column fragments.

## Acceptance checks

- Place the only inversion across a chunk boundary and verify that no ticket is issued.
- Compare valid input with ordinary insertion using equal sort keys and distinct payloads.

## Implemented behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.2.0](../stages/1.2.0.md) | Experimental | Validate caller-supplied physical order and encode the original fragments directly. |

Use `ColumnarWriter::insert_columns` with `InsertOptions.order = IngestOrder::Presorted`. The [validator](../../src/engine/ordered.rs) requires an ascending schema sort key, compares NULL before present cells and allows ties. A missing sort key returns `Unsupported`. The check spans the submitted batch only. Use `OrderedAppend` to check the partition boundary too.

General writes also preserve input order. The extra guarantee is rejection of an inversion before publication. A later scan can still need to sort rows from overlapping batches.

Rust `mpblaze-base` 1.2.0, experimental local profile. See the [ordered column example](../../clients/rust/examples/selective.rs) and [fragment tests](../../src/engine/ordered.tests.rs).

Verified: Rust order validation path | Assumptions: ascending schema sort key | Check before sharing: release qualification.
