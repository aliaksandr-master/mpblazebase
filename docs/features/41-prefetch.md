# Adaptive prefetch

[Rust contract](../../src/accelerators.rs) | [Roadmap](../../README.md)

## Design and usage

The scan tracks its direction, selected fields, useful prefetched bytes and unused reads. It increases the lookahead window for sequential access and shrinks it after scattered seeks or repeated misses. The budget counts outstanding requests and retained prefetched buffers. Required reads can proceed when speculative work is disabled.

With a budget of 12 KiB, two upcoming 8 KiB pages cannot both be prefetched in full. The reader can schedule the nearer page first and wait for capacity before submitting the other. A reverse scan chooses the preceding page in query order.

Validate extents against the pinned [storage directory](03-storage.md). Retain ownership until each request completes, including after cancellation. A speculative failure cannot establish end of input. Retry a needed extent through the ordinary read path or report its failure.

## Acceptance checks

- Track peak outstanding and retained bytes across forward, reverse and random access.
- Stop at a short limit and verify that late completions cannot modify buffers reused by another scan.

## Implemented behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.10.0](../stages/1.10.0.md) | Experimental | Read likely next extents ahead of demand within a byte limit. |

Rust [1.10.0](../stages/1.10.0.md) is experimental. Sequential physical runs grow a window within the worker and byte caps. Scattered positions suppress speculation. Repeated misses shrink the window. Reservations include page scratch and pending rows. `ScanMetrics` counts completed, useful and discarded reads separately. See [stalled consumer and error tests](../../src/engine/pipeline.tests.rs). See the [example](../../clients/rust/examples/parallel.rs) and [file tests](../../tests/parallel/mod.rs).

Verified: local Rust tests | Assumptions: cooperative local access | Check before sharing: target hardware.

## Scattered reads

**Experimental in Rust [1.22.0](../stages/managed-reads.md)**

The [job planner](../../src/engine/execution.rs) uses one worker if every follower is nonsequential. The pipeline can only submit those jobs on demand. A sequential follower preserves the normal worker cap and adaptive window. See the [scattered cursor test](../../src/engine/memory.tests.rs) and [paired measurements](../performance-plan.md#local-comparison).
