# Ordered client lookups

[Roadmap](../../README.md) · [1.19.0 · Client MultiGet](../stages/1.19.0.md) · [Underlying contract](36-multiget.md)

## Implemented behavior

**Experimental in 1.19.0**

The [worker](../../src/engine/host.rs) invokes [native MultiGet](36-multiget.md) once per message. The two Trade profiles support 0 to 8,192 IDs in read-only and writable modes. Larger requests fail with `Backpressure`. Neither adapter splits a request. Whole-request failures raise or reject. A per-key error occupies a result position.

Registry 1 advertises optional `multi_get`. Operation 14 carries a little-endian u32 count followed by that many u64 IDs. The reply repeats the count. Tag 0 denotes a miss, 1 through 12 denote the corresponding MPR2 status, and 255 precedes one nonempty `get` response (37 bytes for append, 57 for mutable). There is no padding. A malformed reply invalidates the session, including differing slots for the same key.

See the [Python calls](../../clients/python/conformance.py), [Node.js calls](../../clients/nodejs/conformance.mjs), [snapshot race](../../src/engine/host/multi_get.tests.rs) and [wire tests](../../tests/bridge.rs).

Read many Trade keys through one client request and one Rust snapshot. Return the same hit twice, a miss and a slot conflict in input order. Return the winning token on mutable files. An adapter connected to an older worker must reject the optional method locally without a loop of fresh snapshots.

## Example

Request [7, 8, 7, 9] from Python and Node. Key 7 exists, 8 is absent and 9 has two append-only rows.

## Acceptance checks

Compare 256 individual calls with a batch of 128 distinct IDs repeated twice. Exercise empty and oversized requests, corrupt replies, concurrent publication and integers above 2^53.

Verified: targeted local tests | Assumptions: compatible local profile | Check before sharing: implementation status.
