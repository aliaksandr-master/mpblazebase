# Node.js client

**Experimental 1.1.0** · [Core 1.18.0](../../docs/stages/1.18.0.md) · [Client matrix](../README.md)

## Getting started

Use an existing Node.js 24.21.0 executable and the local Rust worker. Set `NODE` to the executable if necessary. From the repository root run `make example-node`. The [example](example.mjs) creates a disposable mutable file, inserts a trade, patches it and reopens it read-only.

Run `make package-node` for a standalone source archive at `target/mpblaze-node-1.1.0.tar.gz`. Extract into a fresh `mpblaze` directory in your application and import `./mpblaze/src/index.mjs`. Supply the trusted worker built by `make client-core`. This ESM package has [type declarations](src/index.d.mts) and no package dependencies.

```js
import { Client } from './mpblaze/src/index.mjs'

const db = await Client.open('new.mpart', {
  binary: 'target/dist/mpblaze', create: true, mutable: true
})
try {
  const id = 9007199254740993n
  const price = { coefficient: 123400n, scale: 4 }
  const timestampNs = 1700000000000000001n
  const first = await db.insert([{ id, price, timestampNs, revision: 4n }])
  await db.barrier(first)
  const { token } = await db.get(id)
  const ticket = await db.patch(id, token, 5n, { coefficient: 123500n, scale: 4 })
  await db.barrier(ticket)
  console.log(db.capabilities, await db.total())
} finally {
  await db.close()
}
```

## Implemented behavior

[Client](src/index.mjs) owns a local worker with asynchronous pipes. Use `create: true` only on a fresh path. Reopen with the same `mutable` flag. Set `readOnly: true` for a reader. Check `capabilities` for the core version, registry, operations, functions and profile. Close the client explicitly, including on failure. Worker I/O is asynchronous. Batch encoding and page conversion use the event loop.

The [codec](src/codec.mjs) requires BigInt for u64 IDs, revisions, commit sequences, signed i64 nanoseconds and signed i128 decimal coefficients. Use Number for scale 4 and the u32 operation index. Keep a null price distinct from zero. Floats, unsafe integers, wrong scales and out-of-range values fail before submission. `insert` takes 1 to 200,000 trades subject to engine limits. `sync` and `barrier(ticket)` report the durable prefix. `get` returns null for a missing ID. Append-only preserves duplicates, reports `Conflict` on ambiguous lookup and rejects `patch` with `Unsupported`. For mutable files, use a fresh complete token after every successful patch.

`scan()` returns an array. Iterate `for await (const batch of db.batches(1024))` for owned batches from one snapshot. The worker materializes the bounded result first and sends up to 8192 rows per page. Breaking the loop releases an unfinished cursor. If driving the iterator manually, call `return()` before starting another scan. Previously returned values remain valid after GC or shutdown. `above(price)` selects rows, `idsAbove(price)` projects IDs, and `total()` returns `{ count, sum }`. Thresholds require decimal(38,4). The shared [Trade profiles](../conformance/README.md#trade-exchange) and these fixed plans define the adapter scope.

Use `barrier(ticket, { signal })` to abort waiting. The accepted write remains in effect. Recheck with the same ticket. Handle `BridgeError.code` for typed failures. A lost response means `UnknownOutcome`. Reopen and reconcile before considering replay. The [transport](src/transport.mjs) never retries a write. The queue allows 64 ordinary requests (including the active one) and 32 MiB of request payloads, with a reserved cursor slot. Handle `Backpressure` by reducing concurrency. A pending filesystem operation may delay shutdown.

## Batch lookups with core 1.19.0 or later

`await db.multiGet([7n, 8n, 7n])` returns hits, `null` or per-slot `BridgeError` objects. Check the advertised `multi_get` capability first. One snapshot covers up to 8,192 IDs. An unsupported worker fails the whole request. See the [client contract](../../docs/features/43-client-multiget.md) and [example](conformance.mjs).

## Ordered streaming on the 1.21.0 worker

On an append-only file in ascending ID order, use [streaming pages](../../docs/features/49-stream-pages.md) for early exit. Equal IDs preserve physical order. Check for all three optional operations before starting. Use the existing `scan()` when the entire result must be verified before returning rows or physical order is unknown.

```js
if (['stream', 'resume', 'cancel'].every(name => db.capabilities.operations.includes(name))) {
  for await (const page of db.columnBatches(1024, false)) {
    console.log(page.ids[0], page.price(0))
    break
  }
}
```

`stream(size)` yields arrays of trades. `columnBatches(size, timestamps)` yields [typed views](../../docs/features/50-column-buffers.md) with no per-row allocation. Both default to a 1,024-row cap. Supply 1,024 to 8,192. Pages may be shorter at frame boundaries. Omit timestamps with `false`. Each page owns a separate reply. Keep its arrays or buffers across advances and shutdown. Treat the views as read-only because they alias their own reply.

An inversion raises `ContractMismatch` and a damaged frame can fail after earlier pages. Only successful exhaustion verifies the scan. Use `for await` or call `return()` when stopping early. Garbage collection offers no prompt cancellation guarantee. One eight-byte continuation token fits the reserved request slot in addition to the ordinary queue budget.

## Release notes

1.1.0 adds support for the 2.x worker with registry 1. Upgrade this adapter before switching to core 2.0.0. The Trade profiles and byte protocol are unchanged. Compatible 1.x workers from 1.17 onward remain supported.

1.0.0 introduces [the typed API](index.test.mjs), [checked conversions](codec.test.mjs), [transport tests](transport.test.mjs), [three-client matrix](conformance.mjs) and [benchmarks](bench.mjs). See [development commands](../../docs/development.md#nodejs-workflow).

Verified: local Node.js and Rust worker | Assumptions: trusted worker and supported filesystem | Check before sharing: runtime and negotiated capabilities.
