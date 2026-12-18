# Generation-aware indexes

[Roadmap](../../README.md) · [Performance backlog](../performance-plan.md#backlog) · [Underlying contract](34-page-index.md)

## Planned behavior

Reuse verified index work across snapshots and extend safe append prefixes. Share immutable verified metadata only with matching identity, epoch, schema and generation. Extend proven append-only prefixes. Rebuild on mutation, replacement, compaction or uncertain ancestry. Keep pins independent and bound retained memory.

## Example

Repeat a selective query on new guards of one open handle. Append one frame while an older reader remains pinned.

## Acceptance checks

Compare with a fresh build for old and new guards. Race first use, append and recycling. Inject corruption and count bytes reverified. Preserve checksum and full check semantics.

Verified: design only | Assumptions: compatible local profile | Check before sharing: implementation status.
