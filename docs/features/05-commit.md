# Atomic commits and recovery

[Rust contract](../../src/commit.rs) | [Roadmap](../../README.md)

## Planned behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.0.0](../stages/1.0.0.md) | Planned | Publish strict partition batches and recover complete roots after restart. |
| [1.4.0](../stages/1.4.0.md) | Planned | Track accepted tickets separately from grouped commits and durable prefixes. |

### Establish a durable boundary

Submit a batch containing rows 41 and 42 to one partition. Retain the ticket and call `force_sync()`. On success, check `Progress::durable_through` covers the ticket. Close and reopen. A fresh snapshot must include both rows. A snapshot pinned before publication sees neither.

One owner serializes publication for each partition. A strict commit writes new pages, synchronizes the file, writes the inactive copy-on-write root and synchronizes again. Atomic publication of an immutable in-memory snapshot uses CAS or an equivalent primitive. Memory atomicity does not replace disk synchronization.

Accepted, committed and durable are distinct states. A committed sequence defines snapshot visibility. Buffered modes can expose a committed tail that is not yet durable. A sync captures the prefix of previously accepted tickets and waits for that prefix to become durable. See [writes](06-write.md).

Compare ticket numbers only with ticket boundaries. `committed` and `durable` are commit sequences. A high sequence cannot prove that a slower, earlier ticket finished.

### Crash boundaries

| Interruption | Recovery rule |
| --- | --- |
| Before the data barrier | Use the previous root. Reservations and orphaned bytes cannot publish themselves. |
| After data sync, before slot write | Retain the previous root. The new directory is unreachable. |
| During slot write or final sync | Validate both slots. The client outcome is unknown until checked. |
| After durable acknowledgement | The complete batch must survive on a qualified device. |

Validate generation, identity, feature flags, directory checksum and bounds before selecting the newest complete slot. Distinguish an interrupted slot update from corruption of a committed page. Report corruption explicitly. Do not silently roll back acknowledged data. Ensure the initial file and its directory entry are durably published before the first strict acknowledgement. Buffered commits can remain in memory until a grouped checkpoint runs the same two barriers. Never overwrite the last recoverable root to expose a buffered tail.

After `UnknownOutcome`, reconcile the recovered data before retrying an ordinary append. Blind replay may duplicate it. With an active retry window, resubmit the same `retry_id` and payload to recover the outcome without a second publication.

## Acceptance checks

- Inject a short write and a crash at each boundary in the table. Recovery must expose either the previous snapshot or the complete batch, never just row 41.
- Fail each sync, including parent synchronization on creation. No failed barrier may produce a durable acknowledgement.
- Damage an acknowledged data page. Verify an explicit corruption error instead of silently reporting an older root as current.

## Implemented behavior

None yet.

Verified: interface scope | Assumptions: proposed behavior | Check before sharing: implementation status.
