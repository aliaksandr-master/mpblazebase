# Embedded multi-model queries

**In progress · Unassigned** · [Roadmap](../../README.md#release-stages) · [Feature contract](../features/58-multi-model.md) · [Architecture](../architecture/ARCH-002-multi-model.md) · [Implementation plan](../plan/PLAN-0001-multi-model.md)

## Development build

The [Rust quick guide](../multi-model.md) and [runnable example](../../clients/rust/examples/multimodel.rs) cover the first implementation. The release designation remains open. The sections below describe the wider target, including planner diagnostics beyond the current per-operator statistics.

## Workflow

Start with one engine and a local path. Declare relationships when an application needs multiple sources. Query typed documents, vector and text indexes, time series, opaque values and existing columnar files through the same catalog. Inspect the chosen files, join order, candidate counts and resource limits.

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

Follow the [milestone checks](../plan/PLAN-0001-multi-model.md#steps) and [shared release rules](../compatibility.md#release-checks). Keep this stage in progress until the relevant examples, tests, limitations and supported profiles are recorded. The [starting point](../plan/PLAN-0001-multi-model.md#starting-point) distinguishes core capabilities from development work and the vector prototype.

Verified: worked examples and existing lookup semantics | Assumptions: independently pinned local files | Check before sharing: runnable multi-source evidence.
