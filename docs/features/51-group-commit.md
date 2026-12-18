# Bounded adaptive batching

[Roadmap](../../README.md) · [1.21.0 development stage](../stages/1.21.0.md) · [Write contract](06-write.md) · [Codec preparation](52-encode-pipeline.md)

## Implemented behavior

**Experimental in 1.21.0**

Use [`Buffered::create_tuned` or `Buffered::open_tuned`](../../src/engine/buffered.rs) for adaptive FIFO grouping. The existing constructors retain fixed batching and unordered bypass. Strict writes are unchanged. The on-disk MPQ1 profile, retry identity and expiry rules work across both modes.

The [owner](../../src/engine/buffered/queue/worker.rs) closes a burst after `idle_delay` since the most recent admission. Another arrival can extend that idle window only until the oldest queued request reaches `max_delay`. Both intervals are positive and `idle_delay <= max_delay`. The bound covers intentional batching delay. Earlier preparation, I/O, scheduling and an active publication can delay completion.

The row threshold, byte saturation, a durability request, a registered cutoff or shutdown can close a group earlier. Input batches stay whole. An urgent request cannot bypass older groups in this mode. A barrier captures its ticket at invocation and separates pending groups at that boundary. Existing in-flight publications cannot be split. Stable sorting within a group remains optional.

The [admission charge](../../src/engine/buffered/queue.rs) covers queued, preparing and publishing requests until the durable acknowledgment. The tuned charge adds four individual frame sizes, space for the row permutation and a margin for one retained buffer. This is a conservative reservation for input and codec payloads. Allocator overhead, thread stacks, waiters, persistent retry metadata and application memory are outside that metric. A queue sized for fixed batching can return `Backpressure` sooner in tuned mode.

## Example

The [ingestion example](../../clients/rust/examples/ingestion.rs) compares sparse and burst traffic through the same terminal durable ticket. With a five millisecond deadline, the following owner can close an isolated burst after half a millisecond of inactivity.

```rust
let tuning = QueueTuning {
    idle_delay: Duration::from_micros(500),
    workers: 1,
};
let owner = Buffered::create_tuned(path, &options(), QueueOptions::default(), tuning)?;
let ticket = Writer::accept(&owner, batch)?;
Writer::barrier(&owner, ticket)?;
owner.shutdown()?;
```

## Acceptance checks

The [queue tests](../../src/engine/buffered/queue.pipeline.tests.rs) cover the oldest deadline, idle drain, FIFO cutoffs, saturation, shutdown, failed sync and restart with retry IDs. Run `make bench-ingestion` for sparse single requests and bursts. The benchmark polls status without promoting a ticket. Its observed p99 includes polling delay. Publication syncs are derived from two successful file barriers per commit, excluding creation and recovery.

Verified: local Rust tests | Assumptions: compatible local MPQ1 profile | Check before sharing: target workload and filesystem.
