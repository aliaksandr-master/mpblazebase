# Parallel codec preparation

[Roadmap](../../README.md) · [Performance backlog](../performance-plan.md#backlog) · [Underlying contract](04-layout.md)

## Planned behavior

Reuse bounded buffers and overlap column preparation with prior durable I/O. Reuse size-capped encode and decode buffers. Parallelize independent column encoding and checksums within the shared budget. Serialize commit order and discard unpublished work on failure. Keep the existing scalar and small-batch path.

## Example

Prepare a wide batch while its predecessor waits for sync. Repeat on a narrow batch with one worker.

## Acceptance checks

Compare decoded results and durable order with the serial writer. Inject allocation, encode and sync errors. Track allocations, RSS, CPU, throughput, queue depth and tail latency.

Verified: design only | Assumptions: compatible local profile | Check before sharing: implementation status.
