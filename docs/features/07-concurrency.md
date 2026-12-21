# Concurrent Rust access

[Rust contract](../../src/concurrency.rs) | [Roadmap](../../README.md)

## Design and usage

### Read while producers are active

Acquire a guard with `Snapshots::snapshot()`. Record `partition()`, `generation()` and `visible_through()`. Start a scan of keys 1 and 2. After reading 1, let a second producer publish key 3. Finish the first iterator with just 2. A new guard includes 3. Passing the first guard to a different partition fails with `InvalidSnapshot`.

Many producers can prepare and submit batches while a single partition owner orders publication. The publisher serializes reservations under a mutex. An atomic immutable snapshot gives readers a stable generation. Bounded queues apply backpressure in bytes and reserve capacity for progress.

Synchronous scans return an iterator. The async interface exposes futures and a polled stream that registers a waker when pending. Use bounded workers for blocking filesystem calls or a native completion backend when qualified. Never block an executor in a poll method. No runtime is mandatory.

### Bound outstanding work

With a queue budget of 1024 bytes and 800 bytes already reserved, another 400-byte reservation cannot enter yet. A nonblocking request reports `Backpressure`. Let the owner drain, then retry admission. Existing tickets and their barriers must still make progress.

Capture the accepted prefix when calling async `force_sync()`, even if the future is polled later. Dropping the future releases waiter resources while accepted work continues.

Readers pin their generation. Compaction may build output concurrently, then validate its inputs against the current root before publication. Old pages stay protected while readers or recovery roots reference them. See [compaction](10-compaction.md) and [processes](20-processes.md).

Compare per-producer rings with sharded multi-producer queues. Use compare-and-swap on reservations and publication descriptors where it reduces contention. Pair atomic publication with safe lifetime management. Prevent ABA by tracking generations and delaying reuse. Scheduling, filesystem barriers and admission under pressure may block. Do not promise lock-free storage.

## Acceptance checks

- Delay ticket 1 and complete ticket 2. Capture a barrier, then admit 3 before polling. The barrier waits for 1 and 2 and can finish without 3.
- Saturate the queue and cancel waits. Verify bounded memory, wakeups after capacity returns and unchanged admitted payloads.
- Replay the same history through an iterator and a polled stream at the same guard. Verify identical rows and errors.

## Implemented behavior

The [1.16.0 Rust example](../../clients/rust/examples/coordinated.rs) selects `local-mpq1` in the application. One local authority owns an existing MPQ1 profile. [Process tests](../../tests/coordinated.rs) exercise alias rejection, handoff and recovery. See the [operating guide](../user-guide.md#coordinate-local-processes).

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.16.0](../stages/1.16.0.md) | Experimental | Keep a broker pin through delivery of a copied snapshot. |
| [1.4.0](../stages/1.4.0.md) | Experimental | Share pinned snapshots and bounded submission queues across sync and async producers. |
| [1.7.0](../stages/1.7.0.md) | Experimental | Protect readers while background rewrites publish new generations. |

An MPC1 guard pins one bank. Publication switches to the other bank. Foreground commits during preparation invalidate the replacement, and an existing pin prevents reuse. See the [example](../../clients/rust/examples/compaction.rs) and [tests](../../tests/compaction/mod.rs).

An `Arc<Buffered>` shares a single publisher and immutable snapshot prefixes. Polling a scan consumes a worker result. A second active async filesystem read can return `Backpressure`. One pending read can finish after cancellation.

Rust `mpblaze-base` 1.4.0 on the experimental local profile. See the [example](../../clients/rust/examples/ingestion.rs), [tests](../../tests/ingestion/mod.rs) and [operating limits](../user-guide.md#share-a-buffered-owner).

Verified: local Rust tests | Assumptions: cooperative local access | Check before sharing: device qualification.

## Publish an independent snapshot

**Experimental in Rust [1.22.0](../stages/managed-reads.md)**

For an active strict append-only writer, [publish a snapshot](../user-guide.md#publish-a-file-for-another-process) to a fresh local name. The [implementation](../../src/engine/disk/publish.rs) holds the writer state lock while copying both root slots and the committed extent through a 64 KiB buffer. It releases that lock before verifying the copy and publishing with atomic no-replace semantics. The reader needs no lease on the live file. The writer still holds its exclusive lock. The copy retains the source file format.

The [process test](../../tests/published.rs) reads the old generation while the writer appends and publishes another. [Failure tests](../../src/engine/disk/publish.tests.rs) exercise racing names, aliases, torn slots, interrupted copying and a failed directory sync.
