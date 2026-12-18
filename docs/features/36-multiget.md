# MultiGet

[Rust contract](../../src/accelerators.rs) | [Roadmap](../../README.md)

## Extensions

Read a batch through the [1.19 client protocol](43-client-multiget.md).

## Design and usage

`MultiGet::multi_get` uses one snapshot for the request. It groups repeated keys, reads matching rows by physical frame and puts each result back in its original request position. The result vector has the same length as the input. An empty request on a keyed partition produces an empty vector.

Suppose key 7 identifies one trade, key 8 is absent and key 9 identifies two append-only rows. Requesting `[7, 8, 7, 9]` yields the trade with its version, `None`, the same trade again and `Conflict`. A [range scan](09-scan.md) can return both rows for key 9.

Use `Partition::encode_key` for each identity tuple. Individual key errors occupy their own slots. A foreign snapshot or unsupported point lookup rejects the whole request.

## Acceptance checks

- Compare each slot with a separate point lookup on the pinned snapshot.
- Append another copy after taking the snapshot and verify identical results for both occurrences of a repeated key on the old guard.

## Implemented behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.2.0](../stages/1.2.0.md) | Experimental | Resolve many append-only point lookups against one snapshot in request order. |

The [Rust implementation](../../src/engine/index.rs) uses the same [snapshot index](34-page-index.md) as `Reader::get`. A unique match returns the full row and an append-only version with revision zero, the commit sequence and the zero-based operation index in that commit. Malformed keys and ambiguous identities return per-slot errors.

Failure to verify the prefix while building the index rejects the whole request. Once the index is available, a page read or checksum error affects the slots that need rows from that frame. Lookups in other frames can still succeed.

The batch admits at most 1,000,000 requested cells, counted as keys times schema width. Returned UTF-8 and binary bytes share a 256 MiB budget including repeated results. Exceeding either limit returns `Backpressure`.

Rust `mpblaze-base` 1.2.0, experimental local profile. See the [example](../../clients/rust/examples/selective.rs) and [snapshot and conflict tests](../../tests/selective/mod.rs). Use `make bench-selective` to compare against individual lookups.

For [1.5.0 versioned files](../stages/1.5.0.md), each result slot returns the winning row and token for that key at the pinned snapshot. See the [replacement tests](../../tests/replacement/mod.rs).

Verified: Rust lookup and result assembly paths | Assumptions: append-only identity semantics | Check before sharing: release qualification.
