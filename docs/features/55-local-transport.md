# Negotiated buffer transport

[Roadmap](../../README.md) · [1.31.0 · Optional local transport](../stages/1.31.0.md) · [Underlying contract](21-bindings.md)

## Planned behavior

Evaluate shared memory only where transfer dominates measured client cost. Require measured benefit and a safe bounded ownership model before shipping. Negotiate support explicitly. Keep pipes for unsupported peers. Never reuse a leased buffer or replay an uncertain write.

## Example

Compare the same projected column batches over pipes and an opt-in local shared buffer.

## Acceptance checks

Measure copy counts, throughput, p99 and RSS across batch sizes. Exercise a crashed peer, stale lease, malformed length and cancellation. Defer the transport if safe isolation or repeatable gains cannot be shown.

Verified: design only | Assumptions: compatible local profile | Check before sharing: implementation status.
