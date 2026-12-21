---
id: ARCH-002
type: architecture
title: Embedded multi-model database architecture
status: DRAFT
lang: en
template: architecture@1
links: PRD-001, ARCH-001, GLOSSARY
approved_by:
approved_on:
---

# ARCH-002. Embedded multi-model database architecture

<!-- codeit-doc:section overview -->
## Overview

**Design draft.** The [first Rust implementation](../multi-model.md) is available in this checkout. [Current capabilities](../plan/PLAN-0001-multi-model.md#starting-point) are tracked separately from this target. See the [workflow](../stages/multi-model.md), [query contract](../features/58-multi-model.md) and [implementation sequence](../plan/PLAN-0001-multi-model.md#steps).

Store each fact in a representation suited to its workload. An application can open a single embedded engine with a local path. When it needs several engines, a catalog describes their schemas, key relationships and placement. A single query can rank vectors, filter typed documents and aggregate matching trades without embedding trade history in every document.

```text
Rust application   |   optional client adapters
                   v
        typed query + catalog + parameters
                   |
     bind schema, relationships and capabilities
                   |
         logical plan and output contract
                   |
     dynamic planner / validated generated plan
                   |
          execution and shared budgets
                   |
       +-----------+----------------------+
       |           |                      |
  point reads   ordered batches     ranked candidates
       |           |                      |
  kv / doc    analyst / timeseries   vec / fulltext
       +-----------+----------------------+
                   |
        partition -> shard -> local root
                   |
         files, snapshots and indexes
```

<!-- codeit-doc:section context -->
## Context and scope

The [embedded storage requirements](../prd/PRD-001-embedded-storage.md) and [partition architecture](ARCH-001-partition-storage.md) remain the baseline. Keep the existing `mpblaze-base` package, file profiles and direct Rust APIs usable without a catalog. The first implementation exposes modules of `mpblaze-base` with a workspace-only vector re-export. Suffixes here name roles. Independent package names and release versions remain unassigned.

An application owns the local directories and selects a durability profile. Adapters in [clients](../../clients/README.md) negotiate supported operations. The core stays synchronous and independent of bindings and async runtimes. This design assumes local disks and cooperative owners. Distributed consensus, network storage, a SQL service and general cross-file transactions are outside the scope.

<!-- codeit-doc:section constraints -->
## Constraints

### A. Compatibility and composition

#### A499. Preserve independent access and the meaning of a query

- Constraint: Each engine must work on its own. An engine joins the framework by describing what it can read and write. A compatible change of access path, worker count or generated code must preserve the declared result, ordering and errors.
- Reason and source: The [compatibility contract](../compatibility.md#compatibility-contract) protects 1.x readers, and [equivalent plans](../test-plan/TP-001-acceptance.md) require the same semantics across execution modes.
- How it is checked: Reopen existing files with old and new consumers. Compare every supported plan with a serial reference over the same snapshots. Reject mismatched profiles and required operations without a valid implementation.

<!-- codeit-doc:section components -->
## Components

| Engine role | Authoritative content and access | Reuse or specialization |
|---|---|---|
| `-analyst` | Typed columnar records, projections, filters, grouped reductions and ordered scans | Expose existing partitions through a source adapter. Retain the native API and file format. |
| `-kv` | Binary key to opaque bytes. JSON is an optional value encoding. Point reads, ordered multi-get, replacement and deletion | Create mutable partitions for deletion. Existing replacement-only files retain their profile. A key read returns at most one visible value. |
| `-doc` | A versioned, closed schema for every document, including nested objects and arrays | Validate all fields on write. Support typed paths, projection and indexes. JSON is an interchange format. |
| `-vec` | Key to a dense vector in a declared embedding space. Exact search returns keys and scores. | Use dimension-specific storage and kernels. A standalone package provisions a private keyed JSON store by default. A linked deployment can use an existing source. |
| `-fulltext` | Searchable text keyed by record, or a derived index over declared source fields | Version the analyzer, token positions, postings and corpus statistics. Return ranked keys with a declared scoring method. |
| `-timeseries` | Series identity, event time, tie breaker and typed measurements | Reuse day routing, ordered scans and partial aggregates. Add windows, temporal lookup, rollups and explicit late-data rules. |

Each engine chooses its own physical layout. Two roles can share one storage implementation. A derived index must identify its authoritative source and coverage. Losing a rebuildable index must never cause loss of the underlying records.

**Extension contract.** Register a stable engine identifier, descriptor version, schema and key codecs, opener, snapshot lifetime, supported operators, ordering, resource estimates and diagnostics. Expose read and write capabilities independently. A new source that supplies only a typed batch scan can participate in a generic join. It must reject unsupported writes or a required index. Adding a source requires conformance tests against the common operators, without pairwise engine integrations.

<!-- codeit-doc:section interfaces -->
## Interfaces

| Boundary | Shared behavior | Engine-specific behavior |
|---|---|---|
| Lifecycle | Create, open, validate identity, inspect, close, reopen | File profiles, repair and rebuild options |
| Write | Validate a batch, declare durability and atomic scope, report per-route outcomes and unknown results | Append, upsert, patch, delete or rebuild as advertised |
| Read | Pin inputs, project fields, stream bounded batches, propagate cancellation, absence and errors | Point and multi-value lookups, ordered scans, rank, aggregate, pushdown |
| Operations | Report effective configuration, resource use, health and coverage | Compression, TTL, compaction, backup and restore support by profile |

A source must declare which predicates it evaluates exactly. Recheck residual predicates before any dependent limit. A missing key, a null value, a duplicate violating a unique lookup and an unreadable shard have separate outcomes. No operator can silently replace a failed input with an empty table.

**One schema model.** TOML declarations and typed Rust builders bind to the same validated descriptor. Resolve stable field IDs, types, nullability, logical keys, schema versions and output names before dispatch. Distinguish an optional field from a nullable field. Unknown fields, incompatible values and missing required fields fail before publication, including inside arrays. Add fields only under an explicit compatibility rule. Rebuild incompatible representations separately. Keep unrestricted object payloads in KV.

**One execution contract.** Bind the logical plan once. A dynamic plan chooses physical operators at runtime. A compiled plan uses generated Rust for selected queries. Hybrid execution may rebind a compatible typed plan when dependencies change. Validate the output signature, source contracts, relationships, key codecs, function and analyzer versions, ranking rules and any assumed ordering or placement. Reject stale strict artifacts. Never bake an unchecked live file path or a transient worker assignment into generated code.

<!-- codeit-doc:section data -->
## Data

### Keys and relations

A row identity selects one record within a source. A [relationship key](../glossary.md) groups records across sources. The first contract joins one declared logical field per endpoint by equality. Endpoints share a type and canonical encoding or an explicit lossless conversion. A composite physical identity may include additional fields. For example, a trade can use `(instrument_id, event_ns, sequence)` while joining by `instrument_id` alone. The 16-byte vector key limit does not narrow existing core identities.

Declare each relationship once, with named endpoints, direction-independent meaning, uniqueness constraints and optional bridge fields. Traversing the other way swaps the endpoints and cardinalities. Physical indexes depend on direction. A forward point lookup cannot enumerate all inverse matches. See [join semantics and examples](../features/58-multi-model.md#relations-and-joins).

### Visibility and recovery

A read pins one catalog revision and a [snapshot set](../glossary.md) for all participating sources, including bridge tables. Reuse those pins across batches and retries within that read. Local sequence numbers from different files are incomparable. Independent pins can represent different instants. Document that guarantee in the plan and reject a request for a common point in time unless a validated common publication exists.

For a coupled derived representation, identify the exact source revisions it covers. Recompute from the pinned source or report unavailable when coverage is insufficient. A standalone vector write publishes its key, vector and JSON as one visible point. Make the vector durable before publishing the metadata reference. Match key, revision and digest on recovery. Ignore unpublished vectors, reject dangling references and retain generated keys for reconciliation after an uncertain result. An ordinary link between independently owned tables supplies no atomic write or cascade guarantee.

### Virtual and stored results

| Form | Read and refresh contract |
|---|---|
| Virtual | Execute the relationship over the pinned sources. Keep no joined copy. |
| Materialized | Build a new immutable result from a snapshot set. Verify rows, dependency fingerprints and source coverage before atomically publishing its manifest. Keep the previous generation while pinned. |
| Incremental | Track changes on every side, including deletes, bridge edits and expiry. Rebuild affected keys or groups. If the change history is incomplete, refresh fully. |

A stored result records input identities, generations, logical visibility, schema and plan fingerprints. A read requesting current data can reuse it only for proven coverage. Otherwise execute the virtual plan or fail explicitly. A caller selecting an older named generation receives its provenance. Interrupted refresh must leave a complete previous or new result. Publish metadata on one qualified root after syncing all referenced files and directories. Never rely on an atomic rename across disks.

<!-- codeit-doc:section cross-cutting -->
## Cross-cutting concerns

### Placement and parallelism

| Decision | Example | Lifetime |
|---|---|---|
| Partition | UTC day of event time | Persisted layout |
| Route | Versioned hash of canonical instrument ID into 64 logical slots | Persisted layout |
| Place | Map each slot to an explicit root on either of two local disks | Persisted, validated mapping |
| Segment | Rotate a file pair at its configured logical size boundary | Engine-specific persisted policy |
| Schedule | Assign active slots to four lanes within per-device I/O limits | Runtime, independent of placement |

Persist the route version, field IDs, encoding, hash and seed or range cuts, slot count, root identities and mapping. Reject configuration drift. Change placement by copying to a new layout, verifying it and switching readers explicitly. Keep the original until rollback and pinned reads finish. Changing a worker limit must never move a key.

Partition-wise joins require proof that corresponding partitions contain every possible match. Equal shard counts alone are insufficient. Two roots on the same device share an I/O budget. Co-location is optional. When layouts differ, group candidate keys by the destination route or use a bounded repartition or scan. A single hot key may still dominate a lane.

Reserve workers, memory, open files and in-flight I/O across the complete plan. Include the caller, nested operators, pinned pages, index builds, sort runs, candidate sets, join expansion and output buffers. Stream to slow consumers with backpressure. Split work or use a declared bounded spill path when supported. Otherwise return a resource error. Cancel outstanding jobs and release reservations and pins on failure, cancellation or cursor drop.

### Planning and inspection

Start with deterministic rules and a serial reference. Push projections and safe predicates into sources, prune provably irrelevant partitions and choose operators from declared capabilities. Choose among indexed probes, hash tables, sorted streams and local joins using observed cardinality and available memory. Introduce cost-based choices only after measured workloads justify them. Explicit overrides require the same correctness checks.

`explain` should show logical order, ranking unit, pushed and residual filters, join algorithm, route decisions, snapshot guarantees, fallback reasons and budgets. `explain_analyze` should also report input and output rows per operator, bytes read, files skipped, peak reservations, time and skew. The latter runs the read. Neither form should print raw documents, vectors or key values by default.

<!-- codeit-doc:section quality -->
## Quality requirements

| Attribute | Target | Verification |
|---|---|---|
| Correctness | Same keys, multiplicity, defined order and errors as the reference | [Worked cases](../features/58-multi-model.md#acceptance-checks), including ties and missing rows |
| Isolation | No partially published point or stored result | Fail each write, sync and publication boundary, then reopen |
| Resource control | No dispatch above the declared reservations, no leaked pins | Competing reads, cancellation, skew and early cursor drop |
| Performance | Quantify each optimization at equal semantics and durability | [Comparison protocol](../performance-plan.md#comparison-protocol) and [plan verification](../plan/PLAN-0001-multi-model.md#verification) |

<!-- codeit-doc:section risks -->
## Risks and technical debt

If a join fans out, intermediate results can dwarf the inputs. Stream pairs and preserve the declared ranking unit. If an analyzer, embedding model or source schema changes, reject incompatible indexes even when dimensions match. If a single source can no longer be pinned, fail the dependent query and keep direct access to other sources independent.

<!-- codeit-doc:section open-questions -->
## Open questions

- OPEN: Before freezing the package API, the workspace maintainers must settle the mapping of engine suffixes to public crate names, including the existing vector prototype.
- OPEN: Before implementing a coordinated read across independently writable engines, the storage maintainers must define which publishers can participate in a shared generation. The initial contract permits independent pins only.

Verified: linked partition contracts and current source boundaries | Assumptions: cooperative local owners | Check before sharing: engine conformance and publication evidence.
