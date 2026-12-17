# Buffered and batch writes

[Rust contract](../../src/write.rs) | [Roadmap](../../README.md)

## Design and usage

### Submit and confirm a batch

Open `trades.mpart` for writing. Build an ordered `Batch` with two complete rows for key 42, prices 120 and 90, no retry ID and `Durability::Durable`. For row operations call `Writer::accept`. For a [columnar batch](../../src/accelerators.rs), pass IDs `[42, 42]` and prices `[120, 90]` to `ColumnarWriter::insert_columns` with general input order and retry disabled. Submit through one path only. Retain the returned ticket, inspect `status` and use `force_sync()` to confirm durability. A new append-only snapshot contains both prices. An invalid second row prevents publication of the first.

Use a one-element batch for a single row. The first release returns `Unsupported` for later delivery modes or mutation requests. The proposed convenience calls `insert`, `insert_buffered`, `insert_batch` and `insert_unordered` would share this admission path.

### Choose the completion boundary

| Requested state | What the producer can rely on |
| --- | --- |
| Buffered | The engine owns the accepted input. Wait for publication before reading it. |
| Committed | New snapshots can see the batch. A crash may lose an unsynced tail. |
| Durable | The batch passed the required persistence barriers on a qualified profile. |

Limit queues by bytes, row count and delay. Return `Backpressure` when admission cannot reserve capacity. Group small requests without changing operation order inside an atomic batch. Unordered admission may reorder independent batches, affecting equal-revision winners in replacing mode.

`force_sync()` captures the partition-wide accepted prefix when invoked, even if an async caller delays the first poll. `barrier(ticket)` waits for an explicit boundary.

Suppose tickets 1 and 2 have been accepted. Capture a sync, then complete ticket 3 first. The sync still waits for 1 and 2 and reports any covered failure. `flush()` alone requests publication. Dropping a wait does not revoke admission. Explicit cancellation cannot undo publication.

### Retry safely

Persist the retry identity with the outcome. Within its documented window, replaying the same ID and payload must not append again. Reject a payload mismatch. Outside that guarantee, reconcile uncertain results first. See [concurrency](07-concurrency.md).

## Acceptance checks

- Reuse the caller's source storage after transfer. Verify that accepted bytes remain unchanged.
- Repeat the example without an ID and observe four rows. With one valid retry ID for both submissions, observe two.
- Fail a covered ticket and verify that the barrier reports failure even when a later ticket is durable.

## Implemented behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.0.0](../stages/1.0.0.md) | Experimental | Accept ordered synchronous append batches and wait for durable completion. |
| [1.4.0](../stages/1.4.0.md) | Experimental | Add bounded buffering, unordered admission, async waits and identified retries. |
| [1.5.0](../stages/1.5.0.md) | Experimental | Allow full replacements only under an explicit replacing contract. |
| [1.6.0](../stages/1.6.0.md) | Experimental | Validate conditional operations as one partition batch. |

`FileOptions::versioned` selects complete replacements. Row and column submissions supply the revision field. An earlier revision can be durable without being visible. The ticket tracks publication independently of the visible winner.

Rust `mpblaze-base` 1.5.0 on the experimental local profile. See the [example](../../clients/rust/examples/replacement.rs), [reference tests](../../tests/replacement/mod.rs) and [usage guide](../user-guide.md#replace-rows-by-revision).

`Buffered` accepts owned row batches or copies general-order column fragments. A buffered ticket signals admission. Committed and durable requests wait for both persistence barriers. A failed reservation returns `Backpressure`.

Rust `mpblaze-base` 1.4.0 on the experimental local profile. See the [example](../../clients/rust/examples/ingestion.rs), [tests](../../tests/ingestion/mod.rs) and [operating limits](../user-guide.md#share-a-buffered-owner).

[Partition](../../src/engine.rs) accepts `Batch::durable` synchronously. An acknowledgement covers one generation. Check `Writer::force_sync` for the durable prefix. That strict handle rejects buffered modes, retries and unordered admission.

Rust `mpblaze-base` 1.0.0 on the [experimental local profile](../stages/1.0.0.md). See the [running example](../../clients/rust/examples/durable.rs) and [round-trip tests](../../tests/durable.rs).

Use `Partition::mutate` for atomic point operations and `RangeWriter::delete_ranges` for a batch of intervals. Both use the same strict publication and ticket status as full replacements. The writer validates each conditional token and rechecks the generation at publication.

Rust `mpblaze-base` 1.6.0 on the experimental strict local mutation profile. See the [example](../../clients/rust/examples/mutations.rs), [tests](../../tests/mutations/mod.rs) and [operating limits](../user-guide.md#correct-and-delete-records).

Verified: local Rust tests | Assumptions: cooperative local access | Check before sharing: device qualification.
