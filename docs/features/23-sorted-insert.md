# Pre-sorted insert

[Rust contract](../../src/accelerators.rs) | [Roadmap](../../README.md)

## Planned behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.2.0](../stages/1.2.0.md) | Planned | Validate caller-supplied physical order and skip sorting a conforming batch. |

The caller requests `IngestOrder::Presorted`. The writer compares every pair of adjacent rows with the [schema](01-schema.md) comparator, including secondary fields, direction and null placement. It also checks the boundary between consecutive chunks of the same batch.

With ascending `(venue, time)`, `[(A, 10), (A, 10), (B, 3)]` qualifies. Both equal entries retain their original positions relative to each other. Changing the last tuple to `(A, 9)` produces `ContractMismatch` before admission. A valid batch can still overlap older segments. The separate [append optimization](25-append-path.md) requires a stronger boundary check.

Validation leaves the batch intact. The encoder can consume the original column order and build marks from the verified rows. Physical sorting never reassigns logical operation indices in modes that use version ordering.

## Acceptance checks

- Place the only inversion across a chunk boundary and verify that no ticket is issued.
- Compare valid input with ordinary insertion using equal sort keys and distinct payloads.

## Implemented behavior

None yet.

Verified: design scope only | Assumptions: proposed behavior | Check before sharing: implementation status.
