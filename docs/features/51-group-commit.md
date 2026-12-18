# Bounded adaptive batching

[Roadmap](../../README.md) · [Performance backlog](../performance-plan.md#backlog) · [Underlying contract](06-write.md)

## Planned behavior

Coalesce small buffered writes within explicit latency and memory limits. Adapt the existing buffered owner within age, byte and row caps. Flush on the oldest deadline, barrier or shutdown. Preserve ordered tickets, backpressure, deduplication and the exact durable boundary. Keep strict writes unchanged.

## Example

Send a burst of singleton requests followed by a quiet interval and a barrier.

## Acceptance checks

Compare fixed and adaptive batches through the same durable ticket. Inject sync failures, shutdown, saturation and restart. Report p99 wait and sync count under sparse and burst traffic.

Verified: design only | Assumptions: compatible local profile | Check before sharing: implementation status.
