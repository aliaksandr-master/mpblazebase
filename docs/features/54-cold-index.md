# Persisted index hints

[Roadmap](../../README.md) · [Performance backlog](../performance-plan.md#backlog) · [Underlying contract](34-page-index.md)

## Planned behavior

Load an optional verified index on reopen and rebuild stale acceleration data. Bind hints to exact file identity, generation, schema, extents and integrity evidence. Reject invalid offsets before allocation. Rebuild from authoritative data on missing or stale hints. Keep default files and fast metadata-only open compatible.

## Example

Reopen a file with a saved index after clean shutdown, an append and an interrupted rewrite.

## Acceptance checks

Compare first query, open and full check separately. Truncate or swap optional metadata, crash during publication, test old readers and report space and write amplification.

Verified: design only | Assumptions: compatible local profile | Check before sharing: implementation status.
