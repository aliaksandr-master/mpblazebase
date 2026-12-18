# Versioned route policies

[Roadmap](../../README.md) · [1.23.0 · Route policies and ownership](../stages/1.23.0.md) · [Underlying contract](02-partition.md)

## Planned behavior

Extend route policies and rebalance local work without changing data placement. Persist the policy version, seed, field IDs, boundaries and resolver identity. Fence each owner before handoff. Changing placement requires explicit validated migration. Reject unknown policies, changed routing fields and ambiguous mappings.

## Example

Assign virtual shards to a different worker set during maintenance. Configure time, value, range, seeded hash or composite rules and a registered deterministic custom resolver.

## Acceptance checks

Restart during handoff, sealing and compaction. Check stale tickets and retry IDs per file, missing mappings, hot keys, skew, resource bounds and failures isolated to a route. Compare paths before and after reassignment.

Verified: design only | Assumptions: compatible local profile | Check before sharing: implementation status.
