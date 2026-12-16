# MultiGet

[Rust contract](../../src/accelerators.rs) | [Roadmap](../../README.md)

## Planned behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.2.0](../stages/1.2.0.md) | Planned | Resolve many point lookups against one snapshot while preserving request order. |

`MultiGet::multi_get` validates the snapshot and identity key contract once. It groups equivalent keys, schedules nearby index probes together and scatters each result back to every original request position. The result vector has the same length as the input. An empty request produces an empty vector.

Suppose key 7 identifies one trade, key 8 is absent and key 9 identifies two append-only rows. Requesting `[7, 8, 7, 9]` yields the trade with its version, `None`, the same trade again and `Conflict`. A [range scan](09-scan.md) can return both rows for key 9.

In replacing mode the visible winner supplies the value and complete version token. A winning deletion yields absence. Individual lookup failures occupy their own slots. A foreign snapshot or unsupported point lookup rejects the whole request.

## Acceptance checks

- Compare each slot with a separate point lookup on the pinned snapshot.
- Commit a replacement during the lookup and verify identical results for both occurrences of a repeated key.

## Implemented behavior

None yet.

Verified: design scope only | Assumptions: proposed behavior | Check before sharing: implementation status.
