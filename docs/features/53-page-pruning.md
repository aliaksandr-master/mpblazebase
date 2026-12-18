# Page bounds and Bloom filters

[Roadmap](../../README.md) · [Performance backlog](../performance-plan.md#backlog) · [Underlying contract](37-condition-cache.md)

## Planned behavior

Skip impossible page reads using verified bounds and optional membership filters. Use conservative min/max and Bloom negatives only when bound to verified page contents and comparison rules. Read candidates on possible matches or absent hints. Never hide corruption of authoritative data.

## Example

Search an absent symbol and a narrow time range across many pages on first access.

## Acceptance checks

Prove no false negatives against full scans with nulls, extreme values, collisions, updates and corrupt hints. Report skipped pages, filter memory and false positives separately from the condition cache.

Verified: design only | Assumptions: compatible local profile | Check before sharing: implementation status.
