# Ordered append fast path

[Rust contract](../../src/accelerators.rs) | [Roadmap](../../README.md)

## Planned behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.2.0](../stages/1.2.0.md) | Planned | Extend a verified ordered range without merging overlapping runs. |

`IngestOrder::OrderedAppend` accepts a [pre-sorted batch](23-sorted-insert.md) when its first tuple sorts strictly after the last tuple in the partition. The partition owner verifies this condition against the current tail and earlier reserved batches before accepting an explicit ordered append. An empty partition has no lower bound.

For ascending timestamps ending at 105, `[106, 109]` qualifies. Both `[104, 109]` and `[105, 110]` fail the strict boundary check with `ContractMismatch`. Ordinary insertion can still store overlapping data. The owner orders publication so later arrivals cannot invalidate an accepted boundary.

The writer adds new pages and directory entries inside the same file. Existing snapshots keep their old end position. A physical order guarantee alone cannot establish identity uniqueness or bypass version checks when the identity and sort keys differ.

## Acceptance checks

- Race two requests for the same tail and verify that both cannot claim the same exclusive interval.
- Reopen after synchronization and check the new boundary against the final committed tuple.

## Implemented behavior

None yet.

Verified: design scope only | Assumptions: proposed behavior | Check before sharing: implementation status.
