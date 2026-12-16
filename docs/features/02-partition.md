# Partition files and routing

[Rust contract](../../src/partition.rs) | [Roadmap](../../README.md)

## Planned behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.1.0](../stages/1.1.0.md) | Planned | Route each key to a single file under a table root. |
| [1.4.0](../stages/1.4.0.md) | Planned | Admit independent batches concurrently across partitions. |
| [1.8.0](../stages/1.8.0.md) | Planned | Reject late writes to a sealed route. |

### Choose the partition before admitting a batch

Set the table root to `trades` and partition by immutable UTC trading day. Call `Router::partition` for the key, then `Router::file` for the resulting ID. With `{year}/{month}/{day}.mpart`, venues X and Y on 2026-01-02 both select `trades/2026/01/02.mpart`. A row from the next day selects `trades/2026/01/03.mpart`.

Each partition occupies one self-contained `.mpart` file. A stable routing rule selects that file for every key. Atomicity is scoped to one partition. A batch spanning partitions returns a separate result for each one.

On a new route, `Table::create_partition` exclusively creates the file for the key. An existing file must be opened separately and its identity verified. Concurrent creators cannot truncate a winner.

Group writes by route and track each result independently. If January 2 is sealed and January 3 is open, report the rejected January 2 batch separately. Never replay a successful append to January 3 merely because the other batch failed.

### Validate paths and ownership

Resolve a table root and a relative template such as `{year}/{month}/{day}.mpart` against canonical UTC calendar components. Bind time unit, timezone, escaping and case rules at table creation. Reject traversal, absolute substitutions, platform aliases and duplicate paths. Verify embedded table UUID and partition identity before use. A mutable timestamp cannot drive routing unless changing it is modeled as an explicit move.

The physical sort key can start with venue and time while the version index uses identity. If the sort key can change, maintain both old and new locations until resolution. Prefer immutable sort components for efficient range scans.

The lifecycle is OPEN, SEALING, then SEALED. An open partition accepts writes and supports snapshots while compaction runs. Sealing rejects new writes and drains accepted work. A sealed partition is final. See [sealing](11-seal.md) and [concurrency](07-concurrency.md).

## Acceptance checks

- Route keys on both sides of UTC midnight. Reopen after a configuration reload and verify identical paths for the original keys.
- Reject an escaped parent directory, two IDs mapped to one file and a file with a different table UUID before writing.
- Race two creators of one route. Exactly one creates the file. Hold publication on that route and verify that another open partition can progress.

## Implemented behavior

None yet.

Verified: interface scope | Assumptions: proposed behavior | Check before sharing: implementation status.
