# Adaptive codec selection

[Rust contract](../../src/accelerators.rs) | [Roadmap](../../README.md)

## Implemented behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.3.0](../stages/1.3.0.md) | Experimental | Choose a supported encoding chain per page and retain a raw fallback. |

`Compression::Uncompressed` always writes raw pages. For grouped files, the writer tests the permitted candidates on the entire page. The directory uses the same fixed-size entry for each candidate. The shortest body wins.

For an increasing timestamp column, a delta transform can encode `[100, 103, 106]` as a base of 100 and increments `[3, 3]`. A short page may still cost less in raw form. Each [page descriptor](04-layout.md) records a codec tag and the original length. The profile version fixes the parameters so a subsequent policy change leaves old data readable.

The reader checks size limits before allocation, reverses transforms in order and validates the decoded length. Unknown required decoders fail explicitly. A reader cannot reinterpret compressed bytes as raw values.

## Acceptance checks

- Mix raw and encoded pages in one file and compare decoded values after reopening.
- Reject oversized declared output and truncated encoded input without returning partial values.

The Rust implementation tries at most three candidates per fixed-width page in canonical order. It retains raw on a tie. Adaptive sampling and time-based budgets remain future work. See the [implementation](../../src/engine/data/pages/codec.rs), [unit tests](../../src/engine/data/pages/codec.tests.rs), [file tests](../../tests/compression/mod.rs) and [example](../../clients/rust/examples/compression.rs). The local Rust profile requires `mpblaze-base` 1.3.0.

Verified: experimental local Rust workflow | Assumptions: cooperative access | Check before sharing: target device qualification.
