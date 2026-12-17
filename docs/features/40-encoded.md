# Compressed execution

[Rust contract](../../src/accelerators.rs) | [Roadmap](../../README.md)

## Design and usage

The planner matches the page encoding and predicate to a kernel with the required comparison and null semantics. For dictionary equality, it can compare the literal against dictionary entries once and test the resulting set of codes against the encoded stream. It must still account for each row in the validity bitmap.

For example, dictionary `[B, A]` with codes `[0, 1, 1, 0]` selects positions 1 and 2 for `venue = A` when all rows are valid. A neighboring page with dictionary `[A, B]` requires a new code lookup. Numeric code order cannot establish lexical order.

Unsupported operations decode first and use the [scalar reference](14-kernels.md). Invalid codes fail integrity checks. Mutable values require version resolution before a filter can discard rows. Stored pages remain portable across CPU architectures.

## Acceptance checks

- Compare decoded and encoded evaluation on swapped dictionaries, nulls and short tails.
- Inject an invalid dictionary code and require an error even when the requested literal is absent.

## Implemented behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.10.0](../stages/1.10.0.md) | Experimental | Evaluate supported operations directly on validated encoded data. |

Rust [1.10.0](../stages/1.10.0.md) is experimental. An explicit `CompressedExecution` hint permits direct equality on [MPD1 u64 codes](../stages/1.10.0.md#dictionary-format). Every selected page is verified before matching, including codes outside the requested rows. Other filters decode first. See [format tests](../../src/engine/data/pages/grouped/dictionary.tests.rs). See the [example](../../clients/rust/examples/parallel.rs) and [file tests](../../tests/parallel/mod.rs).

Verified: local Rust tests | Assumptions: cooperative local access | Check before sharing: target hardware.
