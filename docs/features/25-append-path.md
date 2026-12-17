# Ordered append fast path

[Rust contract](../../src/accelerators.rs) | [Roadmap](../../README.md)

## Design and usage

`IngestOrder::OrderedAppend` accepts a [pre-sorted batch](23-sorted-insert.md) when its first tuple sorts strictly after the greatest committed sort tuple in the partition. An empty partition has no lower bound.

For ascending timestamps ending at 105, `[106, 109]` qualifies. Both `[104, 109]` and `[105, 110]` fail the strict boundary check with `ContractMismatch`. Ordinary insertion can still store overlapping data. The owner orders publication so later arrivals cannot invalidate an accepted boundary.

The writer adds new pages and directory entries inside the same file. Existing snapshots keep their old end position. A physical order guarantee alone cannot establish identity uniqueness or bypass version checks when the identity and sort keys differ.

## Acceptance checks

- Race two requests for the same tail and verify that both cannot claim the same exclusive interval.
- Reopen after synchronization and check the new boundary against the final committed tuple.

## Implemented behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.2.0](../stages/1.2.0.md) | Experimental | Validate the exclusive boundary against the current partition maximum. |

The [writer](../../src/engine.rs) validates the incoming fragments before taking the publication lock. Under the lock it checks the first tuple against the current maximum. Successful ordered publication caches the batch's final tuple. After reopening or a successful general or pre-sorted write, the next ordered append to a nonempty partition [recomputes the maximum](../../src/engine/ordered.rs) across the verified prefix.

For example, after appending 105 and then a general batch ending at 90, an ordered append starting at 100 still fails. The writer leaves earlier overlaps intact. `Partition::last_ingest_order()` reports the latest successful path on the handle and starts at `None` on reopen.

Rust `mpblaze-base` 1.2.0, experimental local profile. See the [example](../../clients/rust/examples/selective.rs) and [concurrent append and reopen tests](../../src/engine/ordered.tests.rs).

Verified: Rust publication and boundary checks | Assumptions: writers share the partition handle | Check before sharing: release qualification.
