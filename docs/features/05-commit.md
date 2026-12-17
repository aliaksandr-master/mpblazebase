# Atomic commits and recovery

[Rust contract](../../src/commit.rs) | [Roadmap](../../README.md)

## Design and usage

### Establish a durable boundary

Submit a batch containing rows 41 and 42 to one partition. Retain the ticket and call `force_sync()`. On success, check `Progress::durable_through` covers the ticket. Close and reopen. A fresh snapshot must include both rows. A snapshot pinned before publication sees neither.

One owner serializes publication for each partition. A strict commit writes new pages, synchronizes the file, writes the inactive copy-on-write root and synchronizes again. Atomic publication of an immutable in-memory snapshot uses CAS or an equivalent primitive. Memory atomicity does not replace disk synchronization.

Accepted, committed and durable are distinct states. A committed sequence defines snapshot visibility. The experimental buffered publisher waits for both syncs before exposing the new generation. A sync captures the prefix of previously accepted tickets and waits for that prefix to become durable. See [writes](06-write.md).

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

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.0.0](../stages/1.0.0.md) | Experimental | Publish strict partition batches and recover complete roots after restart. |
| [1.4.0](../stages/1.4.0.md) | Experimental | Track accepted tickets separately from grouped commits and durable prefixes. |

The MPQ1 journal publishes one or more requests per generation. Each ticket maps to its group's commit sequence. A later durable ticket cannot close an earlier gap. `Buffered::open` verifies the ledger and reconstructs durable outcomes.

Rust `mpblaze-base` 1.4.0 on the experimental local profile. See the [example](../../clients/rust/examples/ingestion.rs), [tests](../../tests/ingestion/mod.rs) and [operating limits](../user-guide.md#share-a-buffered-owner).

The [publisher](../../src/engine/disk.rs) synchronizes data before replacing the inactive root and synchronizes the root before returning a ticket. A failed publication fences further writes. The root protects the cumulative row and byte counts. Open validates the envelope and descriptor. A scan verifies the pinned prefix and `check` verifies the active one. See the [failure matrix](../../src/engine/disk.tests.rs).

Rust `mpblaze-base` 1.0.0 on the [experimental local profile](../stages/1.0.0.md). See the [running example](../../clients/rust/examples/durable.rs) and [round-trip tests](../../tests/durable.rs).

Verified: local Rust tests | Assumptions: cooperative local access | Check before sharing: device qualification.
