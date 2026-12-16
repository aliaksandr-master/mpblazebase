# Node.js client

**Planned** · [First workflow](../../docs/stages/1.18.0.md) · [Client matrix](../README.md)

The package, native binding, type declarations and examples will live here. Keep blocking I/O off the event loop.

## Planned behavior

Open a partition, issue a named view with typed parameters and consume an asynchronous batch stream. Use BigInt for wide IDs, explicit decimal coefficients and scales, and exact nanosecond timestamps. A buffer must own its bytes or keep a native snapshot pin.

## Acceptance checks

Reject an unsafe Number before admission. Verify cancellation, delayed garbage collection, typed errors and precision against the same Rust and Python fixture. Run the [shared cases](../conformance/README.md) on every supported version.

## Implemented behavior

None yet.

Verified: design scope only | Assumptions: planned client | Check before sharing: implementation evidence.
