# Client conformance cases

[Client matrix](../README.md) · [Acceptance plan](../../docs/test-plan/TP-001-acceptance.md)

Keep the [unreleased revision 1 fixture](raw-v1.golden) as a rejection case. Current readers and writers must return `Unsupported` without modifying it.

The [raw 2.0 fixture](raw-v2.golden) was produced by `mpblaze-base` 1.0.0 with the [trade schema](../rust/examples/trades.rs) and [durable example](../rust/examples/durable.rs). Its SHA-256 is `488ee45d1eb6ffdbf0c84fe74c791bab9d1ef4beae9eb10903dfd1a9fe2a12bf`. Expect (3,92), (7,100), (7,105), (9,111) at generation 2 on partition 7. The [Rust tests](../../tests/durable.rs) append to a disposable copy, reopen and check for `Corrupt` on damaged data. Never regenerate old fixtures in place.

| Case | Expected observation |
| --- | --- |
| Two raw rows with key 7 | Both rows survive the 1.0 append-only round trip. |
| ID 9007199254740993 and decimal 12.3400 | Preserve every bit and a scale of four. |
| Null and zero | Retain distinct validity bits in both bulk and row paths. |
| Snapshot held during an append | The previous result remains unchanged until a new snapshot is opened. |
| Unknown optional prefetch hint | Same logical rows, with an ignored-hint diagnostic. |
| Required unsupported tombstone | Reject before returning rows or modifying the file. |

## Versioned fixture

Use a separate replacing partition containing one trade with ID 9007199254740993, price 12.3400, timestamp 1700000000000000001 ns and initial token `(revision=4, commit_seq=1, op_index=0)`. On a fresh fixture, patch the price to 12.3500 at revision 5 with that token. The single successful next commit yields `(5, 2, 0)`. Reusing the old token returns a conflict. An append-only fixture rejects conditional updates with `Unsupported` before any mutation.

For each case, record which producer, consumer and core versions ran it and which compatibility profile they negotiated. An unsupported test is distinct from a passing one.

## Trade exchange

Run `make test-python`. The [Rust reference](../rust/examples/conformance.rs) and [Python 1.1.0 suite](../python/conformance.py) alternate production, verification and mutation on fresh files with the local core. Both use `TradeBridge::options`, table ID [23; 16], partition 7 and registry 1. The first row has the values above. Rows two and three hold a null and zero with times -1 and 0. Both use ID 9007199254740994 for append-only. Mutable uses consecutive IDs, all initially at revision 4. Check the first token, stale retry, ordering, sum and reopened file. These fixtures have a different schema from the historical golden files.

The [three-client matrix](../nodejs/conformance.mjs) uses `make conformance` to run all producers and consumers with Python 1.1.0, Node.js 1.1.0 and the local Rust build. Each producer writes one append-only file and three fresh mutable files, one per editor. Every client verifies the initial values and the patched files. Readers compare the bytes before and after each verification, including stale updates and unsupported patches. The Node.js producer cancels an outstanding barrier after insertion and waits again before transferring ownership. Each fixture passes the native `check` command.

## Previous adapters

Use this historical forward-compatibility check with a trusted 1.x worker from 1.19 onward that advertises `multi_get`. The original adapters reject the 2.x major during negotiation. Before rebuilding, retain trusted 1.18 client packages and worker separately. Run `make previous-clients MPB_BIN=/absolute/path/worker-1.23.0 OLD_PYTHON=/absolute/path/old.zip OLD_NODE=/absolute/path/extracted-node-package`. The [Python](previous.py) and [Node](previous.mjs) probes execute those local adapters against that 1.x worker in both access modes and both Trade profiles. They require adapters without the batch method, check the original point API with the extra advertised operation, insert a new key, wait for its barrier and verify it after read-only reopen. Use only trusted artifacts.

Use `make conformance MPB_BIN=/absolute/path/old-worker` for the reverse direction. Both current adapters check that a missing `multi_get` capability returns `Unsupported` while `get` still works. With the new worker, the matrix compares repeated IDs, missing IDs, conflicts and mutable winners across clients.

Verified: Rust, Python and Node.js Trade profiles | Assumptions: trusted local executable | Check before sharing: compatible registry.
