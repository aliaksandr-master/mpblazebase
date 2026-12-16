# Sparse serialization

[Rust contract](../../src/accelerators.rs) | [Roadmap](../../README.md)

## Planned behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.3.0](../stages/1.3.0.md) | Planned | Store exceptional values and their positions when a column mostly repeats its default. |

For each page, the encoder compares the total cost of dense values with a sparse representation. The sparse descriptor identifies the default value, logical row count and encoding version. Ordered positions locate exceptions. A validity bitmap distinguishes nulls from omitted default values.

For example, with default zero the input `[0, 0, 7, NULL, 0, 2]` stores exceptions `(2, 7)` and `(5, 2)` using zero-based positions. The bitmap marks row 3 as null. A predicate for zero must therefore select rows 0, 1 and 4.

A reader validates counts, monotonic positions and bounds before reconstructing values. A dense neighbor remains readable under its own descriptor. A reader missing a required sparse decoder reports an unsupported encoding under the [page contract](04-layout.md).

## Acceptance checks

- Round-trip all-default, all-null and mixed pages and compare both values and validity bits.
- Reject duplicate exception positions and an index equal to the row count.

## Implemented behavior

None yet.

Verified: design scope only | Assumptions: proposed behavior | Check before sharing: implementation status.
