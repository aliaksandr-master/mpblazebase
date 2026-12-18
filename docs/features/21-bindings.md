# Language bindings

[Rust contract](../../src/bindings.rs) | [Roadmap](../../README.md)

## Extensions

See [1.19 ordered lookups](43-client-multiget.md) for the optional client operation.

## Design and usage

### Pass a record between hosts

Use the [Rust client](../../clients/rust/README.md) as the reference. Open the same compatible partition through the [Python client](../../clients/python/README.md) or [Node.js client](../../clients/nodejs/README.md). Check the advertised operations before requesting a scan or view. Compare the same snapshot and parameter values across adapters.

| Logical value | Python representation | Node.js representation |
| --- | --- | --- |
| Unsigned ID 9007199254740993 | Exact integer `9007199254740993` | BigInt `9007199254740993n` |
| Timestamp 1700000000000000001 ns | Integer nanoseconds with its unit | BigInt nanoseconds with its unit |
| Decimal 12.3400 | Coefficient `123400`, scale `4` | Coefficient `123400n`, scale `4` |

A [view](15-views.md) selecting the ID and amount must preserve the last integer bit and all four decimal places. Reject an unsafe JavaScript Number or out-of-range integer before admission. Preserve nulls independently of numeric zero.

### Retain ownership across the boundary

Adapters translate requests and responses through `Bridge::invoke`. The Rust core owns snapshot visibility, error classification and [write outcomes](06-write.md). Dropping an async wait cannot revoke an accepted write. Recover the outcome by ticket. Keep host runtimes outside the core.

Expose the Rust registry version and advertised functions through each adapter. New built-in operations become available together when adapters load compatible core versions. Preserve validity bitmaps, byte order and buffer lifetimes at the boundary. Copy when a host cannot hold the snapshot guard. Read-only consumers can use projected bulk batches without owning the writer runtime.

TSDB is an independent consumer of these primitives. It may add partition calendars, retention, late-arrival policy and query planning without changing the core file contract.

## Acceptance checks

- Round-trip the table values through each supported adapter and compare typed values with Rust. Reject lossy inputs without publishing a partial batch.
- Release a host iterator while a returned batch is still in use. Its storage must remain valid through a pin or an owned copy.
- Cancel a wait after admission and compare the final committed outcome across hosts. Reject an unavailable function before execution.

## Implemented behavior

The [Node.js example](../../clients/nodejs/example.mjs) and [three-client matrix](../../clients/nodejs/conformance.mjs) reuse the 1.17 protocol with BigInt fields and asynchronous delivery.

The [Python example](../../clients/python/example.py) and [cross-reader tests](../../clients/python/conformance.py) exercise the local [Rust bridge](../../src/engine/host.rs).

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.17.0](../stages/1.17.0.md) | Experimental | Exchange fixed Trade files between Python and Rust with owned batches. |
| [1.18.0](../stages/1.18.0.md) | Experimental | Exchange exact Trade values, tokens and barriers from Node.js. |

Verified: local cross-reader tests | Assumptions: cooperative local access | Check before sharing: storage qualification.
