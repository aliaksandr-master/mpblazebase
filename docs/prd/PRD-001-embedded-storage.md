---
id: PRD-001
type: prd
title: Embedded storage requirements
status: DRAFT
lang: en
template: prd@1
links:
approved_by:
approved_on:
---

# PRD-001. Embedded storage requirements

<!-- codeit-doc:section metadata -->
## Metadata

Design draft for application and library developers. The [roadmap](../../README.md) groups usable releases above a feature catalog. The [first local workflow](../stages/1.0.0.md) is experimental.

<!-- codeit-doc:section declaration -->
## Declaration

MPBlazeBase provides the storage primitives for embedded applications. A time-series database can build retention, calendar partitioning, rollups and its own query language on these contracts.

<!-- codeit-doc:section description -->
## Description

An application declares a record type and partition rule. Producers append batches. Append-only readers see all rows. Replacing readers see one winner per key in a consistent snapshot. A maintenance worker can merge old segments while writes continue. An operator can stop automatic maintenance and invoke the same controls explicitly.

<!-- codeit-doc:section terms -->
## Terms and definitions

Use the [storage vocabulary](../glossary.md) for identity, visibility and durability boundaries.

<!-- codeit-doc:section goals -->
## Goals

Prioritize native Rust throughput, predictable memory and recoverability. Make common reads proportional to the relevant ranges and projected data. Preserve one definition of each view across host languages.

<!-- codeit-doc:section non-goals -->
## Non-goals

No SQL server, distributed consensus, cross-partition transaction, required standalone journal, or performance claim against a production database. The baseline file profile and public Rust contract must pass the [compatibility gate](../compatibility.md) before 1.0.0.

<!-- codeit-doc:section requirements -->
## Requirements

### A. Table identity

#### A499. Stable routing

- Requirement: Route every version of one logical key to one file. Reject lossy field conversions.
- Rationale: Independent partitions can publish without a global index.
- Priority: must
- Acceptance criterion: An immutable routing projection identifies exactly one file even after a schema reload.

### B. Commit and recovery

#### B499. Durable publication

- Requirement: Offer buffered visibility, grouped durability and an explicit strict commit per partition.
- Rationale: A separate WAL would duplicate the bytes of a directly readable append.
- Priority: must
- Acceptance criterion: An acknowledged durable batch survives a crash on a qualified profile.

### C. Concurrent ingestion

#### C499. Bounded producers

- Requirement: Accept individual and batched writes from sync and async producers within a byte budget.
- Rationale: Slow storage must exert backpressure without starving barriers.
- Priority: must
- Acceptance criterion: A force-sync covers every ticket accepted at the call boundary, including reordered work.

### D. Logical visibility

#### D499. Visible versions

- Requirement: Make point reads, scans and aggregates agree after replacements, patches and deletes.
- Rationale: A predicate pushed below conflict resolution can expose an obsolete version.
- Priority: must
- Acceptance criterion: A late lower revision cannot resurrect a deleted key.

### E. Maintenance

#### E499. Online rewrite

- Requirement: Compact automatically or on demand within the original file and support irreversible sealing.
- Rationale: Writers need a path forward while old readers pin previous generations.
- Priority: must
- Acceptance criterion: Every successful concurrent append remains visible through the appropriate snapshot after a merge.

#### E749. Retention at compaction

- Requirement: Declare [TTL rules](../features/57-ttl.md) once in table TOML or use typed Rust rules on standalone partitions. Select rows by one field, a compound condition, a deadline or both time and condition. Preview eligibility before compaction.
- Rationale: An application can retain exceptions and expire other rows without issuing one write per key.
- Priority: planned
- Acceptance criterion: Expire rows only on successful covering compaction. Allow a separate recovery period per delete rule. Restoring TTL deletions must preserve explicit deletions, newer writes and pinned readers.

### F. Evolution

#### F499. Compatible readers

- Requirement: Allow compatible column additions while old projections remain active.
- Rationale: Readers should pay schema adaptation costs once per generation.
- Priority: must
- Acceptance criterion: Old binaries supporting unknown optional fields can read their projection after an additive change.

### G. Query execution

#### G499. Equivalent plans

- Requirement: Execute typed ordinary and aggregate views dynamically or as generated Rust.
- Rationale: Shared semantics let applications specialize frequent plans without forking the engine.
- Priority: must
- Acceptance criterion: Dynamic, compiled and hybrid modes produce the same defined output or error.

### H. Deployment

#### H499. Qualified deployment

- Requirement: Expose one core to Rust, CLI, Python and Node.js. Require explicit permission and capabilities for multiple writing processes.
- Rationale: A filesystem name alone cannot qualify coordination or durability.
- Priority: must
- Acceptance criterion: Unverified profiles reject unsupported guarantees. Every adapter preserves supported logical values.

<!-- codeit-doc:section success-criteria -->
## Success criteria

The [first release](../stages/1.0.0.md) must deliver a usable Rust round trip without any external language client. Later stages extend that contract. Requirements below the milestone boundary apply when the corresponding feature is enabled. No stage can depend on a later one.

Each capability must satisfy its [observable behavior](../behavior/BS-001-storage-contracts.md) and [acceptance tests](../test-plan/TP-001-acceptance.md) before it can be marked implemented.

Support [batched reads and local sharding](../performance-plan.md) with stable placement across worker counts, bounded resource use and observable per-file outcomes. Preserve legacy access and equal durability.

<!-- codeit-doc:section open-questions -->
## Open questions

- OPEN: Select target hardware, latency budgets and representative workloads before setting performance thresholds.

Verified: design scope only | Assumptions: planned behavior | Check before sharing: implementation status.
