# Snapshot-bound cursors

[Roadmap](../../README.md) · [1.25.0 · Streaming client pages](../stages/1.25.0.md) · [Underlying contract](32-batch-reader.md)

## Planned behavior

Deliver the first client page without materializing the full result. Hold one snapshot and bounded buffers through the final page. Surface late errors to the iterator, release guards on finish, cancellation and disconnect, and preserve complete-result semantics for collecting callers.

## Example

Read one page of a large scan, append, then resume or abandon the cursor.

## Acceptance checks

Measure first-page latency, peak RSS and retained pins for short and full consumption. Test stale cursors, mid-stream corruption and a writer blocked by a retained generation.

Verified: design only | Assumptions: compatible local profile | Check before sharing: implementation status.
