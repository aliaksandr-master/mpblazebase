# Python client

**Experimental 1.1.0** · [Core 1.17.0](../../docs/stages/1.17.0.md) · [Client matrix](../README.md)

## Getting started

The package uses CPython 3.12 and the standard library. Run `make example-python` in a checkout with the [development prerequisites](../../docs/development.md#python-workflow). For an application, run `make package-python` and put `target/mpblaze-1.1.0.zip` on `PYTHONPATH`. Supply the trusted executable built by `make client-core`. This release distributes source with the Rust crate. No public Python registry is required.

```python
from decimal import Decimal
from mpblaze import Client, Trade

with Client("new.mpart", binary="target/dist/mpblaze", mutable=True, create=True) as db:
    key = 9007199254740993
    ticket = db.insert([Trade(key, Decimal("12.3400"), 1700000000000000001, 4)])
    assert db.barrier(ticket) >= ticket
    row, base = db.get(key)
    changed = db.patch(key, base, 5, Decimal("12.3500"))
    assert db.sync() >= changed
    assert db.ids_above(Decimal("12.34")) == [key]
    assert db.total() == (1, Decimal("12.3500"))
```

## Implemented behavior

[Client](mpblaze/__init__.py) starts one blocking Rust process per handle and serializes exchanges. Set `create=True` only for a new file. Reopen with the original `mutable` flag. Set `read_only=True` for read access. Default append-only preserves duplicates. A non-unique point lookup returns `Conflict`. The [Trade](mpblaze/_wire.py) schema uses a u64 key, nullable signed i128 coefficient at scale four, signed i64 nanoseconds and, on mutable files only, a u64 revision. Use `None` for null. A float, bool, fraction of a tick or out-of-range value raises `Error` with `code="InvalidSchema"` before admission.

Check `db.core_version`, `db.registry_version`, `db.operations` and `db.functions`. The handshake requires a compatible 1.x or 2.x worker with registry 1 and the requested profile. `insert` takes a nonempty list of up to 200,000 trades subject to engine limits. `sync` and `barrier(ticket)` return the durable prefix. `get` returns `None` for a missing ID or a row and its token (`None` on append-only). Use the entire token once for a conditional price patch. A stale base returns `Conflict`. Unsupported operations return `Unsupported`.

`scan()` returns a list. `batches(size=1024)` yields owned lists from a single snapshot. The Rust worker copies the bounded result before replying in pages of up to 8192 rows. Close a partially consumed iterator with `contextlib.closing` before starting another scan. Existing lists survive client shutdown. `above(minimum)` selects rows, `ids_above(minimum)` projects IDs in Rust and `total()` returns count and nullable sum. The two thresholds require decimal(38,4). These are fixed named plans.

When integrating with asyncio, run blocking calls via `asyncio.to_thread`. Cancelling an await leaves admitted writes in effect. Recheck a known ticket with `barrier`. On `UnknownOutcome`, reconcile by reopening and inspecting data before considering a retry. The bridge has no automatic replay or timeout on a stalled filesystem.

## Batch lookups with core 1.19.0 or later

`db.multi_get([7, 8, 7])` returns hits, `None` or per-slot `Error` objects. Check the advertised `multi_get` capability first. One snapshot covers up to 8,192 IDs. An unsupported worker fails the whole request. See the [client contract](../../docs/features/43-client-multiget.md) and [example](conformance.py).

## Ordered streaming on the 1.21.0 worker

On an append-only file in ascending ID order, use [streaming pages](../../docs/features/49-stream-pages.md) for early exit. Equal IDs preserve physical order. Check for all three optional operations before starting. Use the existing `scan()` when the entire result must be verified before returning rows or physical order is unknown.

```python
from contextlib import closing

if {"stream", "resume", "cancel"} <= db.operations:
    with closing(db.column_batches(1024, timestamps=False)) as pages:
        for page in pages:
            print(page.ids[0], page.price(0))
            break
```

`stream(size)` yields lists of trades. `column_batches(size, timestamps=True)` yields [typed views](../../docs/features/50-column-buffers.md) without a trade object per row. Both default to a 1,024-row cap. Supply 1,024 to 8,192. Pages may be shorter at frame boundaries. Each view retains the reply through further reads and shutdown.

An inversion raises `ContractMismatch` and a damaged frame can fail after earlier pages. Only successful exhaustion verifies the scan. Close the generator deterministically on early exit. Finalization during another request defers cancellation until the next exchange or shutdown.

## Release notes

1.1.0 adds support for the 2.x worker with registry 1. Upgrade this adapter before switching to core 2.0.0. The Trade profiles and byte protocol are unchanged. Compatible 1.x workers remain supported.

1.0.0 introduces [the example](example.py), [real-file and transport tests](test_client.py), [cross-reader cases](conformance.py) and [cost measurement](bench.py). See [shared cases](../conformance/README.md).

Verified: CPython 3.12.14 with local Rust worker | Assumptions: trusted executable and local storage | Check before sharing: filesystem qualification and version agreement.
