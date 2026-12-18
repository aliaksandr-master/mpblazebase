# Snapshot-bound cursors

[Roadmap](../../README.md) · [Development stage](../stages/1.21.0.md) · [Performance plan](../performance-plan.md#experimental-paths-in-1210) · [Batch reader](32-batch-reader.md)

## Implemented behavior

Experimental in the 1.21.0 development tree for the append-only Trade profile. The [Python](../../clients/python/README.md#ordered-streaming-on-the-development-worker) and [Node.js](../../clients/nodejs/README.md#ordered-streaming-on-the-development-worker) examples read the first projected page and release the cursor. Use `stream(size)` for row pages or [column batches](50-column-buffers.md) to avoid constructing individual trades.

One [worker cursor](../../src/engine/host/stream.rs) owns a single pinned prefix through the [physical frame reader](../../src/engine/streaming.rs). It checks frame integrity, ascending IDs and cross-frame ties while reading. Equal IDs keep physical order. A later inversion returns `ContractMismatch`. An integrity failure can arrive after successful pages. Exhaust the iterator to verify the whole snapshot. Use `scan()` for sorting and all-or-error collection. Existing scans, named views, mutable files and `batches()` retain their contracts.

A page holds up to the requested 1,024 to 8,192 rows. The worker keeps native batches intact and may stop early when another 1,024 rows would exceed the cap. The storage reader verifies an entire frame before lending data, with a 64 KiB read-ahead window. The largest frame and its fallback conversion buffers can exceed one client page. For a single-frame file the first page still requires verification of that entire frame. No full result, sort permutation or resident background producer is required.

## Session protocol

The optional operations in [MPB2](../../src/bin/mpblaze/host_io.rs) use little-endian fields. Check all three names before starting. An unavailable operation returns `Unsupported`.

| Opcode | Name | Request | Success |
| --- | --- | --- | --- |
| 15 | `stream` | u32 row cap, u8 include timestamps (0 or 1) | First column page, even when empty |
| 16 | `resume` | u64 continuation token | Next column page |
| 17 | `cancel` | u64 continuation token | Empty acknowledgement |

A nonzero single-use token is local to the current connection. It rotates at every continuation. Zero marks EOF. Replaying a spent token returns `InvalidSnapshot` without affecting another cursor. One cursor can be open at a time. Legacy page operations cannot take over an active stream. Appends remain available and invisible to the pinned reader. The worker drops the pin at EOF, cancellation, terminal read error or disconnect. No write is retried.

## Acceptance checks

The [native tests](../../src/engine/host/stream.tests.rs) count one disk reader pin after the first page and after continuation, and zero after cancellation, EOF, late corruption or inversion. Reopening for writing after dropping an unfinished bridge verifies descriptor release. The same frame pin on a compaction-enabled native partition blocks bank reuse until release. The Trade adapter itself uses append-only storage without bank recycling.

The [Python](../../clients/python/test_client.py) and [Node.js](../../clients/nodejs/index.test.mjs) suites compare pages to sorted scans, append during consumption and retain returned data across close. See [measurements](55-local-transport.md) for early exit, full reads and RSS limits.

Verified: development worker and local adapters | Assumptions: cooperative append-only Trade files | Check before sharing: release qualification.
