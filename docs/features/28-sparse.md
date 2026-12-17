# Sparse serialization

[Rust contract](../../src/accelerators.rs) | [Roadmap](../../README.md)

## Implemented behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.3.0](../stages/1.3.0.md) | Experimental | Store exceptional values and their positions when a column mostly repeats its default. |

For each page, the encoder compares the total cost of dense values with a sparse representation. The entry stores the row count. Tag 3 in MPG2 version 1 implies a zero-bit default. Ordered positions locate exceptions. A validity bitmap distinguishes nulls from omitted default values.

For example, with default zero the input `[0, 0, 7, NULL, 0, 2]` stores exceptions `(2, 7)` and `(5, 2)` using zero-based positions. The bitmap marks row 3 as null. A predicate for zero must therefore select rows 0, 1 and 4.

A reader validates counts, monotonic positions and bounds before reconstructing values. A dense neighbor remains readable under its own descriptor. A reader missing a required sparse decoder reports an unsupported encoding under the [page contract](04-layout.md).

## Acceptance checks

- Round-trip all-default, all-null and mixed pages and compare both values and validity bits.
- Reject duplicate exception positions and an index equal to the row count.

The Rust implementation uses zero bits as the implicit fixed-width value. Its checked u32 positions are strictly increasing. Explicit NULL retains its validity bit. See the [implementation](../../src/engine/data/pages/codec.rs), [unit tests](../../src/engine/data/pages/codec.tests.rs), [file tests](../../tests/compression/mod.rs) and [example](../../clients/rust/examples/compression.rs). The local Rust profile requires `mpblaze-base` 1.3.0.

Verified: experimental local Rust workflow | Assumptions: cooperative access | Check before sharing: target device qualification.
