# Adaptive codec selection

[Rust contract](../../src/accelerators.rs) | [Roadmap](../../README.md)

## Planned behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.3.0](../stages/1.3.0.md) | Planned | Choose a supported encoding chain per page and retain a raw fallback. |

`Compression::Uncompressed` always writes raw pages. Otherwise the writer limits candidates by type, allowed versions and encoding budget. A bounded sample can narrow the choices. The encoder then compares complete encoded sizes, including dictionaries and descriptors. Raw storage remains available when a transform expands the input or exceeds its budget.

For an increasing timestamp column, a delta transform can encode `[100, 103, 106]` as a base of 100 and increments `[3, 3]`. A short page may still cost less in raw form. Each [page descriptor](04-layout.md) records the chosen chain, parameters and original length so a subsequent policy change leaves old data readable.

The reader checks size limits before allocation, reverses transforms in order and validates the decoded length. Unknown required decoders fail explicitly. A reader cannot reinterpret compressed bytes as raw values.

## Acceptance checks

- Mix raw and encoded pages in one file and compare decoded values after reopening.
- Reject oversized declared output and truncated encoded input without returning partial values.

## Implemented behavior

None yet.

Verified: design scope only | Assumptions: proposed behavior | Check before sharing: implementation status.
