# Parallel codec preparation

[Roadmap](../../README.md) · [1.21.0 development stage](../stages/1.21.0.md) · [Layout contract](04-layout.md) · [Adaptive batching](51-group-commit.md)

## Implemented behavior

**Experimental in 1.21.0**

Set `QueueTuning::workers` from 1 to 64 per MPQ1 owner. One thread runs serially. With two, a [preparer and publisher](../../src/engine/buffered/queue/worker/pipeline.rs) exchange exactly one group at a time through unbuffered channels. Once the publisher assembles the current wire frame it returns the MPG1 allocation. The preparer can now encode the next group during the previous write and sync. It cannot start a third group while the second is waiting to publish.

With at least three workers, [column preparation](../../src/engine/data/pages/preparation.rs) splits groups of at least 256 rows and two fields into contiguous column ranges. Each worker transposes its own values and computes the ordinary MPG1 checksums using the full group header. The preparer handles one range itself and joins the rest in schema order. Smaller groups use the scalar encoder.

All stages share the [admission budget](51-group-commit.md). The owner keeps at most one MPG1 output allocation up to one eighth of `queue_bytes`. Tuned recovery uses the same retention ceiling to reuse fixed-width arrays and validity masks for matching row counts, after verifying the page integrity. Variable-length columns are decoded afresh. Recovery scratch is released before starting the publisher.

Only the publisher stamps receipt expiry, updates the root and completes tickets. Both [file syncs](../../src/engine/disk.rs) still apply to every successful publication. Preparation or publication failure fences the owner, discards uncommitted prepared work and reports `UnknownOutcome` for unresolved tickets. Reopen to establish which requests survived an uncertain sync.

## Example

Use `QueueTuning { workers: 4, idle_delay: Duration::from_micros(500) }` with the [tuned constructor](51-group-commit.md#example). Call `owner.pipeline_metrics()?` to sample prepared and parallel groups, output allocation reuse, peak pending rows and peak reserved bytes. Counters start fresh on open. Preparation counters can include unpublished work.

## Acceptance checks

The [codec tests](../../src/engine/data.tests.rs) compare bytes and decoded values for all physical types with one and multiple workers. They inject an impossible allocation, invalid input and a wrong size. The [pipeline tests](../../src/engine/buffered/queue.pipeline.tests.rs) pause immediately before data sync, exercise success, error and panic paths, and check restart and ordered acknowledgment.

Run `make bench-ingestion` to compare fixed and tuned owners on identical 16-column input with 1, 2, 4 and 8 tuned workers. The [example](../../clients/rust/examples/ingestion.rs) checks full decoded equality and reports throughput, queue peaks, observed wait p99 and MPG1 output allocations. The allocation count excludes temporary lane and typed buffers. Record process CPU and peak RSS with an external profiler. The wide run has only 16 requests, so its p99 is the sample maximum. Apply the [comparison protocol](../performance-plan.md#comparison-protocol) before choosing production limits.

Verified: local Rust tests | Assumptions: compatible local MPQ1 profile | Check before sharing: target workload and filesystem.
