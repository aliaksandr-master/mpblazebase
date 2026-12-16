# Write amplification control

[Rust contract](../../src/accelerators.rs) | [Roadmap](../../README.md)

## Planned behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.7.0](../stages/1.7.0.md) | Planned | Limit physical output and amplification per compaction job. |

`CompactionControl::compact_with` accepts a `RewriteBudget` with two hard limits. Count physical output bytes, including new metadata, against the absolute cap. Compare that output with the live logical input bytes in the selected range. The second cap expresses this ratio in thousandths. Foreground writes belong to a separate reservation.

For 100 KiB of live input and `max_amplification_milli = 1500`, the ratio allows 150 KiB. An absolute cap of 120 KiB lowers the permitted output to 120 KiB. With zero live bytes the ratio permits no positive output.

[Compaction](10-compaction.md) checks both limits before reserving space and again as actual page sizes become known. Exceeding either cap fails the job without publishing partial output. Use checked integer arithmetic to avoid overflow or rounding down the ratio.

## Acceptance checks

- Test equality at both limits and rejection one byte beyond each.
- Force an underestimate and verify that the original runs remain readable.

## Implemented behavior

None yet.

Verified: design scope only | Assumptions: proposed behavior | Check before sharing: implementation status.
