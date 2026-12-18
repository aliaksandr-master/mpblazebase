# Local hash shards

[Roadmap](../../README.md) · [1.20.0 · Sharded writes](../stages/1.20.0.md) · [Underlying contract](02-partition.md)

## Planned behavior

Route a day by immutable key attributes and publish independent files in parallel. Keep the same file and row order within each route. Report each file and ticket separately.

## Example

Split one UTC day by the hash of exchange_id and symbol_id. Submit the same mixed rows with one and four workers.

## Acceptance checks

Compare serial and parallel strict writes on identical roots with equal sync counts. Reopen, check each file, cross midnight and change worker counts. Reject swapped roots and detect skew.

Verified: design only | Assumptions: local execution | Check before sharing: release evidence.
