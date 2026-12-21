# Embedded multi-model queries

**Experimental · 2.0.0** · [Roadmap](../../README.md#release-stages) · [Feature contract](../features/58-multi-model.md) · [Architecture](../architecture/ARCH-002-multi-model.md) · [Implementation plan](../plan/PLAN-0001-multi-model.md)

## Rust workflow in 2.0.0

The [Rust quick guide](../multi-model.md) and [runnable example](../../clients/rust/examples/multimodel.rs) cover the first implementation. Existing columnar files need no conversion. Upgrade [Trade adapters](../compatibility.md#trade-clients-in-200) to 1.1.0 before replacing the worker. Rebuild Rust applications with `mpblaze-base = "=2.0.0"`. Use a separate directory for each new store. The workspace vector prototype is a local re-export. Applications can import `mpblaze_base::vector` directly.

Keep live indexes and matrices within RAM. Writes commit independently per shard. Rebuild materialized results when their source coverage changes. See the [measured lookup comparison](../multi-model.md#local-comparison) and [recovery limits](../multi-model.md#placement-and-recovery). The broader design includes future planner diagnostics beyond the current per-operator statistics.

## Workflow

Start with one engine and a local path. Declare relationships when an application needs multiple sources. Query typed documents, vector and text indexes, time series, opaque values and existing columnar files through the same catalog. Inspect the chosen algorithm, estimated memory, selection reason and row count. File selection, join-order tracing and candidate counts are planned diagnostics.

## First usable workflow

Keep the existing columnar trade file on one local root. Open a KV dictionary of instruments on another. Declare `trades.instrument_id -> instruments.id` as many-to-one. The left input has distinct trade IDs and repeated instrument IDs.

| Trades (trade ID, instrument ID) | Instruments (ID, symbol) |
|---|---|
| (101, 7) | (7, BTC) |
| (102, 7) | (8, ETH) |
| (103, 9) | |

In trade ID order an inner join yields `(101, BTC)` and `(102, BTC)`. A left join adds `(103, null)`. Traversing from instruments with a left join yields `(7, 101)`, `(7, 102)` and `(8, null)` ordered by instrument then trade. A full outer join has four rows, including both unmatched records.

Read both directions from the same declared relationship. A reverse lookup must enumerate both trades for 7. A missing dictionary entry is a valid miss. A missing required dictionary file is a read error. The [native multi-get contract](../features/36-multiget.md) already distinguishes a unique hit, absence and conflict.

## Feature contracts

- [Catalog and engine settings](../features/58-multi-model.md#catalog-example) with [independent routing and scheduling](../architecture/ARCH-002-multi-model.md#placement-and-parallelism).
- [Typed documents and vector points](../features/58-multi-model.md#typed-documents-and-vector-points), [relationships](../features/58-multi-model.md#relations-and-joins) and [stream operations](../features/58-multi-model.md#combining-streams-and-writing-results).
- [Ranked search and time windows](../features/58-multi-model.md#ranked-query-example) with [derived results](../architecture/ARCH-002-multi-model.md#virtual-and-stored-results).

## Release checks

Follow the [milestone checks](../plan/PLAN-0001-multi-model.md#steps) and [shared release rules](../compatibility.md#release-checks). Run `cargo run --example multimodel` and check for one matched trade. Exercise the [recovery tests](../../src/vector/mod.tests.rs) and [materialization tests](../../src/denormalize.tests.rs) with `make check`. The [starting point](../plan/PLAN-0001-multi-model.md#starting-point) distinguishes core capabilities from development work and the vector prototype.

Verified: local Rust example, recovery and query tests | Assumptions: independently pinned local files | Check before sharing: target filesystem and working set.
