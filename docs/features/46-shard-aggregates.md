# Parallel partial aggregates

[Roadmap](../../README.md) · [1.22.0 · Shard aggregates](../stages/1.22.0.md) · [Underlying contract](16-aggregates.md)

## Planned behavior

Compute exact OHLCV from partial states per file. Resolve ties by the full row order. Use the ordered path for pagination.

## Example

Compute volume and OHLC for a symbol over multiple days with equal timestamps in two routes.

## Acceptance checks

Compare with serial aggregation under worker permutations, nulls, skew, ties and cancellation. Require profile rejection for versioned data. Measure rows and partial-state bytes crossing the merge.

Verified: design only | Assumptions: local execution | Check before sharing: release evidence.
