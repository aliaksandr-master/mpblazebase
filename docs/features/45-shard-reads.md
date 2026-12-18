# Shard pruning and merge

[Roadmap](../../README.md) · [1.21.0 · Parallel shard queries](../stages/1.21.0.md) · [Underlying contract](39-parallel.md)

## Planned behavior

Prune routes with complete hash keys. Filter collisions and merge by timestamp, shard and physical position before applying a global offset and limit.

## Example

Filter a day by a complete exchange and symbol pair, then repeat with just the exchange and a limit.

## Acceptance checks

Compare against a full serial merge with ties, empty shards, skew and pagination. Cancel during merge and verify all pins release. Account for nested scan workers under one CPU, memory and open-file budget.

Verified: design only | Assumptions: local execution | Check before sharing: release evidence.
