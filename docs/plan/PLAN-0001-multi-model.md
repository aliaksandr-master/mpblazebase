---
id: PLAN-0001
type: plan
title: Multi-model database implementation plan
status: DRAFT
lang: en
template: plan@1
links: ARCH-002, BS-001, TP-001
rfc:
---

# PLAN-0001. Multi-model database implementation plan

<!-- codeit-doc:section scope -->
## Scope

**First Rust implementation in 2.0.0.** Further milestones remain unversioned. Deliver the [multi-model workflow](../stages/multi-model.md) in the existing workspace. The [architecture](../architecture/ARCH-002-multi-model.md) defines ownership and visibility. The [feature contract](../features/58-multi-model.md) defines query results. Each milestone below ends with an independently testable workflow. Several milestones may share a release.

The first useful result is a bidirectional lookup between a typed columnar file and a KV file on different roots. This exercises the common contract before optimizing multiple engines. A general transaction coordinator, distributed deployment, a SQL parser and approximate vector indexes are outside this plan.

<!-- codeit-doc:section prerequisites -->
## Prerequisites

### Starting point

| Evidence in the checkout | Preserve and reuse | Gap to close |
|---|---|---|
| [Core manifest](../../Cargo.toml), [1.21.0 workflows](../stages/1.21.0.md), [typed schema](../../src/schema.rs) | Experimental columnar partitions, field IDs, schema and contract hashes, strict and buffered writes | Register the existing reader as `analyst` without a file conversion or package rename |
| [Versioned rows](../stages/1.5.0.md), [mutations](../stages/1.6.0.md), [MultiGet](../features/36-multiget.md) | Resolve visibility before lookup. Preserve misses, repeated input slots and conflicts | A standalone KV API, typed key codecs and an enumerating lookup for non-unique relations |
| [Snapshot guards](../../src/concurrency.rs), [independent snapshots](../features/07-concurrency.md#publish-an-independent-snapshot) | Pin a partition. Independent snapshot files are a development path | Pin several sources under one catalog revision and expose their actual visibility |
| [Routing policies](../features/47-route-policies.md), [shard reads](../features/45-shard-reads.md), [candles](../features/46-shard-aggregates.md) | Daily roots, versioned routing, lane handoff, pruning, ordered merge and partial aggregates | Engine-independent placement and routing beyond daily keys, shared device limits and cross-layout execution |
| [Managed memory](../features/56-managed-reads.md) in 1.22.0 and [TTL](../features/57-ttl.md) in 1.23.0 | Opt-in reservations and expiry on supported profiles | Account for joins, live indexes and output. Propagate expiry to derived results. Neither development path is a required 1.21.0 capability |
| [Typed views](../features/17-codegen.md) and [saved aggregate states](../features/18-materialization.md) | Existing generator, plan validation and coverage checks | Multi-source plans and stored joined rows with dependencies on every input |
| Original vector prototype, now in [the core](../../src/vector/mod.rs) | Draft `mpblaze-base-vector` with automatic keys, separate partitions, dimension groups, exact ranking and worker controls | Qualify recovery and API semantics. Reconcile its private layout and publication protocol with the shared contracts. Add eligible-key search. Do not promise production support |

Use the [storage behavior baseline](../behavior/BS-001-storage-contracts.md) and [existing failure tests](../test-plan/TP-001-acceptance.md) as regression requirements. Record actual profiles, toolchain, fixture sizes, hardware and reference results before changing a path. Keep a single-threaded implementation as the correctness oracle.

<!-- codeit-doc:section steps -->
## Steps

### First Rust implementation

The [Rust guide](../multi-model.md) separates runnable behavior from the roadmap. The implementation uses one publishable crate and a workspace-only vector re-export. New dependencies on existing locked packages supply JSON, typed deserialization and the operating system random source. The analyst adapter reads the existing partition profile.

| Milestones | Evidence in this checkout | Remaining qualification |
|---|---|---|
| A-C | [Catalog and pinned adapters](../../src/catalog.tests.rs), [KV](../../src/kv.tests.rs), [device routing](../../src/routing.tests.rs) | Whole-catalog configuration, common resource reservations and measurements on independent devices |
| D-F | [Join and set operators](../../src/relations.tests.rs), [closed schemas](../../src/doc.tests.rs), [paired vector files](../../src/vector/mod.tests.rs) | Cross-engine optimizer beyond binary links, larger migration workloads and wider crash injection |
| G-H | [Series](../../src/timeseries.tests.rs), [text and rank fusion](../../src/fulltext.tests.rs) | Persistent rollup coverage and automatic invalidation across services |
| I-J | [Generated and dynamic execution](../../clients/rust/examples/multimodel.rs), [full refresh](../../src/denormalize.tests.rs) | Generated multi-operator pipelines, incremental refresh and verification on a release candidate |

### Dependency map

```text
A -> B -> C     Source contract, catalog, first KV join
          C -> D   General joins and stream operations
          C -> E   Strict documents
          C -> F   Exact vectors and companion KV
     B -> G        Time series and temporal reads
D + E + F -> H     Text and hybrid search
D + G + H -> I     Planning, code generation and performance
             I -> J   Stored joins and refresh
```

Letters identify work packages, not versions. After the catalog stabilizes the time-series work can proceed independently. After the first joined query, joins, documents and vectors can progress in parallel against the same source tests. The table defines the exact dependencies.

| Package and owner | Requires | Implementation and user-visible output | Exit evidence |
|---|---|---|---|
| **A. Core and analyst** | Current core | Add opt-in source descriptors, capability negotiation, stable key codecs, batch and cursor contracts. Adapt an existing partition. | Read a legacy file through both entry points with identical values and errors. Register a scan-only test engine without editing other engines. |
| **B. Catalog and runtime** | A | Bind TOML and Rust declarations to one descriptor. Validate source identity, relationship types, route and placement. Pin each input once. Share worker, I/O, file and memory limits. Expose effective settings and route inspection. | Reopen the same roots with one and four workers. Verify identical placement, reject a swapped root or codec, cancel under load and recover every reservation. |
| **C. KV and first relationship** | B | Create the dictionary with [`FileOptions::mutable`](../../src/engine/metadata.rs) for get, multi-get, upsert and delete. Join a trade file to the dictionary on a different root. Implement a serial inner and left join and reverse enumeration. | Open KV alone by path. Update, delete and reopen. Reject deletion on replacement-only files. Compare both directions with the [first fixture](../stages/multi-model.md#first-usable-workflow), including missing keys and repeated IDs. |
| **D. Query operators** | C | Validate cardinality, bridge traversal and output nullability. Implement [join and stream semantics](../features/58-multi-model.md#relations-and-joins), set operators and explicit keyed write merge. Add bounded hash, sorted and batched probe plans. | All join directions match the serial oracle. Force expansion beyond one batch, a failed input, conflicting merge keys and an insufficient budget. Check per-route write outcomes. |
| **E. Documents** | C | Add closed, nested schemas with required, optional and nullable fields, typed arrays, projections and path indexes. Version schema evolution and JSON conversion. | Reject invalid nested fields before a write. Reopen after compatible changes and compare indexed filters with a typed scan. Confirm KV still accepts opaque bytes. |
| **F. Vectors** | C | Keep standalone open and automatic JSON storage. Validate the existing prototype before sharing KV and placement. Add explicit embedding spaces, eligible-key scoring, per-dimension kernels and deterministic global top-k. | Compare three metrics to the reference. Crash between the two publications, rotate segments, retry generated keys and verify visibility after reopen. Repeat with external metadata. |
| **G. Time series** | B | Bind series identity, UTC time and sequence. Reuse daily shards and OHLCV. Add windows, late corrections, downsampling and rollup coverage. Specify gaps and expiry per profile. | Replay out-of-order and equal timestamps across midnight and shard boundaries. Compare raw and rolled-up results after corrections and expiry. |
| **H. Full text and hybrid search** | D, E, F | Build standalone text indexes and projections over typed document fields. Version analyzers, postings and corpus statistics. Support term and phrase queries, BM25 and explicit rank fusion with vector hits. | Rebuild after analyzer changes, updates and deletes. Compare global scores with a single corpus and deterministic fusion with a reference over the same lists. |
| **I. Integrated execution and codegen** | D, G, H | Implement ASOF over ordered series, partition-wise and cross-root plans, safe pushdown and the [ranked query](../features/58-multi-model.md#ranked-query-example). Extend generated views, explain and execution statistics. | Compare dynamic, compiled and hybrid paths. Reject stale strict plans. Show a measured decision between lookup, scan and merge at equal output and durability. |
| **J. Denormalization** | I | Ship virtual reads first. Then publish full immutable joined snapshots with explicit refresh. Add incremental refresh only for operators with provable coverage and invalidation. | Compare virtual and stored output after bridge edits, deletes, TTL and source replacement. Interrupt a refresh at every boundary. No partial result may become current. |

The serial reference for each operator precedes optimized execution. For ASOF, D supplies the join infrastructure and G supplies ordered series. Integrate their temporal semantics in I. A required feature that a source cannot supply must fail explicitly until an equivalent fallback is tested.

<!-- codeit-doc:section rollout -->
## Rollout

Implement on `dev` in coherent changes. Keep each new engine independently selectable and exercise a minimal consumer without a server. Ship adapters through [clients](../../clients/README.md) only after capability negotiation and cross-language fixtures exist. Keep new file profiles opt-in. Assign versions only when preparing a reviewed [release batch](../development.md#release-procedure). Update the roadmap, guides, examples and test evidence together. A completed step alone does not promote a feature or authorize publication.

<!-- codeit-doc:section rollback -->
## Rollback

Keep original files and direct APIs available. Disable an optimized plan in favor of its validated reference on the same pins. If no equivalent fallback exists, fail the query. Retain the previous verified index or materialization manifest while readers hold it. Abort a layout migration before cutover on any identity or result mismatch. After new writes, reconcile them before reverting to an older layout. Never open a newer required profile with a reader that cannot preserve its semantics.

<!-- codeit-doc:section verification -->
## Verification

- Run [storage acceptance](../test-plan/TP-001-acceptance.md) for identity, durability, visibility, compatibility and equivalent plans, plus the [cross-engine cases](../features/58-multi-model.md#acceptance-checks). Keep old files, single-engine use and multi-engine use in the same regression matrix.
- Test one and many workers, one and several roots, equal and incompatible layouts, cold and warm caches, missing and corrupt files, skew, ties, high fan-out and cancellation. Distinguish several directories on one disk from measured independent devices.
- Follow the [performance protocol](../performance-plan.md#comparison-protocol). Measure first row, full result, p50/p95/p99 latency, throughput, bytes read and written, peak RSS, reservations, open files, per-device queues and rows before and after each operator. Report compilation and index construction separately. Publish dimensions, selectivity and candidate depth with search measurements.
- Run `make check` and verify Markdown links. Before promotion, attach the actual version, runnable example, test paths, limitations and measurements under the [status rules](../compatibility.md#recording-progress).

<!-- codeit-doc:section risks -->
## Risks

| Condition | Consequence | Required response |
|---|---|---|
| Point lookup used for a non-unique key | Missing matches or a conflict | Require enumeration or a scan and assert output multiplicity |
| An eligibility filter runs after a restrictive top-k | Fewer or incorrect winners | Move eligibility ahead of the limit or use an equivalent proven plan |
| A derived result outlives its source coverage | Stale joins or rankings | Recompute, rebuild or report unavailable |
| A phased release changes the active writer profile | Older readers may reject new data | Gate activation on negotiated support and a verified migration path |

Verified: local source inventory and design references | Assumptions: staged opt-in delivery | Check before sharing: implementation evidence at each milestone.
