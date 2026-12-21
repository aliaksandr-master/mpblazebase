---
id: ARCH-001
type: architecture
title: Partition storage architecture
status: DRAFT
lang: en
template: architecture@1
links: PRD-001
approved_by:
approved_on:
---

# ARCH-001. Partition storage architecture

<!-- codeit-doc:section overview -->
## Overview

**Design draft.** Each partition has one file. Writers append independently decodable column pages. A per-partition publisher changes which pages readers see. A background merge writes replacements into reserved space in the same file and substitutes only the inputs it actually read.

```text
typed rows -> routing -> bounded queues -> encode -> reserve and write pages
                                                      |
                     root A or B <- publish <- validate descriptors
                           |                         ^
                     pin generation                  |
                           |                compact selected inputs
             prune -> resolve -> filter -> project or aggregate
```

Read the [feature roadmap](../../README.md) for implementation order and the [failure scenarios](../test-plan/TP-001-acceptance.md) for the corresponding checks.

<!-- codeit-doc:section context -->
## Context and scope

[1.0.0](../stages/1.0.0.md) opens a single file by path. [Table routing](../stages/1.1.0.md) adds directory management. The table directory contains one generated `mpblaze.toml` and a set of partition files. The file embeds the information required to interpret its rows independently. The TOML carries operational defaults and named queries. A future time-series engine consumes the same contracts as any other application.

<!-- codeit-doc:section constraints -->
## Constraints

### A. Table identity

#### A499. Stable routing

Define the routing expression over immutable key fields. Changing physical sort order cannot change key equality. Encode the partition ID reversibly in a path below the table root.

### B. Commit and recovery

#### B499. Durable publication

Serialize publication. Synchronize every newly reachable byte before replacing the older root slot, then synchronize the slot before confirming durability. Preserve the previous valid root.

### C. Concurrent ingestion

#### C499. Bounded producers

Assign tickets at admission and commit sequences at publication. Track holes separately. A maximum completed ticket cannot prove a contiguous prefix.

### D. Logical visibility

#### D499. Visible versions

In versioned mode, compare (revision, commit_seq, op_index) within the snapshot. Check patch bases at publication. Retain the winning version and deletion floors even after merging.

### E. Maintenance

#### E499. Online rewrite

Reserve disjoint output and append extents. Rebase against the latest root. Recycle space only after both slots, jobs, mappings and reader pins release it.

#### E749. Retention at compaction

The [TTL profile](../features/57-ttl.md) binds a policy revision and one UTC cutoff to a complete partition snapshot. Resolve visible rows before testing eligibility. Reject a stale candidate. Publish logical changes and dependent cache invalidations together under a new commit sequence. Purely physical rewrites preserve the sequence.

In 1.23.0 the daily owner sweeps day files and checks the settings generation under the configuration lock at publication. The MPT1 checkpoint and the new root share the existing bank switch. Commit TTL deletion provenance, rule deadlines and any retained row together. Keep [recovery data](../features/57-ttl.md#restore-deleted-rows) outside ordinary scans. Preserve explicit deletion evidence across compactions. Commit restored rows, consumed markers and protection together, independently of the current policy.

### F. Evolution

#### F499. Compatible readers

Bind projected field IDs, parameters and operation dependencies. Historical defaults are deterministic. Schema and contract hashes serve different purposes.

### G. Query execution

#### G499. Equivalent plans

Hash typed plan dependencies, including null and arithmetic semantics. Reuse an aggregate state only over disjoint proven coverage. Keep the scalar path authoritative.

### H. Deployment

#### H499. Qualified deployment

A single fenced authority owns file mutation. Bindings preserve width, time units, nulls and scale. Explicit strict requirements cannot be downgraded by auto selection.

<!-- codeit-doc:section components -->
## Components

| Boundary | Responsibility |
| --- | --- |
| [Schema](../features/01-schema.md) and [routing](../features/02-partition.md) | Validate field IDs, bind key functions and derive paths. |
| [Storage](../features/03-storage.md) and [layout](../features/04-layout.md) | Choose a qualified access method and describe independent pages. |
| [Publisher](../features/05-commit.md) and [admission](../features/06-write.md) | Separate admission, visibility and durability. |
| [Resolver](../features/08-mutations.md) and [scan](../features/09-scan.md) | Reconcile versions and evaluate queries against a pinned snapshot. |
| [Compactor](../features/10-compaction.md) and [finalizer](../features/11-seal.md) | Publish equivalent representations and reclaim safe extents. |
| [Views](../features/15-views.md) and [code generation](../features/17-codegen.md) | Share a typed plan between dynamic and compiled evaluation. |
| [Maintenance](../features/19-maintenance.md) and [bindings](../features/21-bindings.md) | Expose the same control and execution semantics to other hosts. |

<!-- codeit-doc:section interfaces -->
## Interfaces

The [file and accelerator interfaces](../../src/accelerators.rs) separate mandatory operations from advisory choices. A direct file handle is the first usable boundary. It can accept raw typed columns and lend a batch until its cursor advances. A newer reader may choose different physical paths while preserving the original profile. See [compatibility](../compatibility.md) and [client ownership](../../clients/README.md).

The [library root](../../src/lib.rs) exports declarations. A [table factory](../../src/query.rs) opens typed partitions. The partition supplies [snapshots](../../src/concurrency.rs) and [write tickets](../../src/write.rs). Runtime adapters own scheduling. Generated readers can specialize field access, projection, comparator and codec selection at compile time. Bind CPU features and runtime configuration once per plan or batch.

<!-- codeit-doc:section data -->
## Data

The following logical layout specifies ownership and validation boundaries. See the [experimental format](../stages/1.0.0.md#file-format-20) for the concrete raw layout. No Rust memory layout is part of the file contract.

```text
fixed area      format identity | root slot A | root slot B
variable arena  schema descriptors | immutable data and delta pages
                sparse indexes | version maps | aggregate states
                directory nodes | free extents | unpublished reservations
```

Each slot addresses a complete directory by offset, length and digest. Use separately aligned slots and a recoverable format identifier. The directory binds the table and partition IDs, schema and contract hashes, lifecycle, generation, commit sequence and allocation metadata. A directory can share immutable subtrees with older generations. Page headers carry a kind, encoding version, column and segment IDs, row count, encoded and decoded lengths, transform chain and checksum. Validate bounds before allocating or decoding.

**Example.** Generation 41 references runs A and B through sequence 100. A merge pins 41 and prepares C. The publisher commits D at sequence 101 as generation 42. A valid rebase publishes C and D as generation 43 with the same sequence 101. C covers only the inputs through 100. A change in D still invalidates affected clean ranges. Slot 42 and any reader of 41 protect A and B from reuse.

The baseline directory reserves space for a versioned extension directory. Each record identifies its kind, version, byte bounds, checksum and reader or writer requirements. Independent [page offsets](../features/34-page-index.md) locate payloads selected by [position](../features/33-selection.md). A [secondary projection](../features/35-projections.md) references immutable physical rows in one generation. A [range tombstone](../features/30-range-delete.md) is mandatory visibility metadata. Mark it as required before publication so a reader that only understands append-only files cannot return older data.

A [vertical merge](../features/42-vertical.md) first computes the surviving row order and then gathers column groups. Track patch origins per changed column. Bind temporary mappings to the same pinned inputs. Publish new indexes with the replacement or omit optional indexes until rebuilt. [Budget](../features/29-amplification.md) output and scratch independently of foreground admission.

See [recovery](../features/05-commit.md) for ordering. The tail contains actual data. Recovery needs no replay of a separate log. Adding concurrent clients does not by itself change the persistence protocol.

<!-- codeit-doc:section cross-cutting -->
## Cross-cutting concerns

Queue slots, pinned buffers, decode scratch, cached indexes and compaction reservations consume separate portions of a shared byte budget. Reserve forward progress for publication and shutdown. Memory atomics coordinate producers. Only the storage protocol provides durable publication.

<!-- codeit-doc:section quality -->
## Quality requirements

Measure logical rows per second, encoded bytes, CPU per row, scanned pages, sync latency, resident bytes and amplification under the [test plan](../test-plan/TP-001-acceptance.md). A workload with shared bandwidth B, physical bytes per row P and total I/O amplification A has a bandwidth ceiling B / (P × A). At 1 GiB/s, 64 bytes and 2× traffic this gives about 8.4 million rows/s before CPU, contention or barriers. A serialized durable group of 4,096 rows taking 2 ms caps that path near 2.05 million rows/s. These are illustrative ceilings under assumed inputs, not measurements.

<!-- codeit-doc:section risks -->
## Risks and technical debt

Long pins can prevent recycling. Heavy mutation can eliminate pruning opportunities. With no safe free space, a transactional rewrite must defer, grow the file or apply backpressure. Checksums cannot repair damaged media. Hardware and filesystem qualification are prerequisites for any durability claim.

The [local performance plan](../performance-plan.md) separates persistent logical shard identity from scheduling. The Rust owner controls snapshots and publication. Client transport and optional conversion stay outside the storage contract.

<!-- codeit-doc:section open-questions -->
## Open questions

- OPEN: Qualify the experimental framing, root geometry and persistence guarantees on deployment hardware before freezing the format.

Verified: design scope only | Assumptions: planned behavior | Check before sharing: implementation status.
