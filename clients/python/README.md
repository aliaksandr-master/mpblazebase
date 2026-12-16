# Python client

**Planned** · [First workflow](../../docs/stages/1.17.0.md) · [Client matrix](../README.md)

The package, native extension and examples will live here. Link the shared Rust core and expose supported plans through typed Python calls.

## Planned behavior

Open a partition using a context manager, bind exact decimal parameters and consume projected batches. Preserve arbitrary-width integer values, decimal scale, timestamp units and validity masks. Keep a strong reference to pinned data for as long as a consumer can access it, or copy into owned memory.

## Acceptance checks

Cross-check Python writes in Rust. Reject lossy conversions before admission. Confirm closing the client while a batch is borrowed does not invalidate accessible memory. Run the [shared cases](../conformance/README.md) on every supported version.

## Implemented behavior

None yet.

Verified: design scope only | Assumptions: planned client | Check before sharing: implementation evidence.
