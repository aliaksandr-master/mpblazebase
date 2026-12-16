# Adaptive prefetch

[Rust contract](../../src/accelerators.rs) | [Roadmap](../../README.md)

## Planned behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.10.0](../stages/1.10.0.md) | Planned | Read likely next extents ahead of demand within a byte limit. |

The scan tracks its direction, selected fields, useful prefetched bytes and unused reads. It increases the lookahead window for sequential access and shrinks it after scattered seeks or repeated misses. The budget counts outstanding requests and retained prefetched buffers. Required reads can proceed when speculative work is disabled.

With a budget of 12 KiB, two upcoming 8 KiB pages cannot both be prefetched in full. The reader can schedule the nearer page first and wait for capacity before submitting the other. A reverse scan chooses the preceding page in query order.

Validate extents against the pinned [storage directory](03-storage.md). Retain ownership until each request completes, including after cancellation. A speculative failure cannot establish end of input. Retry a needed extent through the ordinary read path or report its failure.

## Acceptance checks

- Track peak outstanding and retained bytes across forward, reverse and random access.
- Stop at a short limit and verify that late completions cannot modify buffers reused by another scan.

## Implemented behavior

None yet.

Verified: design scope only | Assumptions: proposed behavior | Check before sharing: implementation status.
