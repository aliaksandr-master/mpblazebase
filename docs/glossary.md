---
id: GLOSSARY
type: glossary
title: Storage vocabulary
status: DRAFT
lang: en
template: glossary@1
links:
approved_by:
approved_on:
---

# GLOSSARY. Storage vocabulary

<!-- codeit-doc:section terms -->
## Terms

### A. Table identity

#### A499. Identity

A tuple of immutable field values that groups all versions of a record. A partition groups identities, a sort key orders rows.

#### A749. Relationship key

A declared value used to match records across sources. It may repeat even when record identities are unique. For example, two distinct trades can reference the same instrument.

### B. Commit and recovery

#### B499. Root

A checksummed slot naming one coherent generation of partition metadata. A generation may advance without a new logical write.

#### B749. Snapshot set

The source identities, pinned generations and visibility boundaries used by one query under one catalog revision. Independent pins alone give no common commit instant.

### C. Concurrent ingestion

#### C499. Ticket

Admission identity within one partition owner epoch. Its rank need not match commit order.

### D. Logical visibility

#### D499. Watermark

A sequence through which all inputs for a specific range have been reconciled. Later overlapping changes still require resolution.

### E. Maintenance

#### E499. Seal

A durable terminal state that prohibits new data and permits static indexes and final statistics.

#### E749. Time to live (TTL)

A [retention rule](features/57-ttl.md) that makes data eligible for an action at compaction. A deadline or matching predicate alone does not change read visibility.

### F. Evolution

#### F499. Projection

The fields a reader requests plus any dependencies needed to resolve versions, evaluate filters and compute its result.

### G. Query execution

#### G499. Aggregate state

A versioned partial result with a merge operation and a finalizer. Reversible states may also support subtraction of earlier contributions.

#### G749. Ranking unit

The entity counted by a ranking limit. A top ten of instruments counts each instrument once even when a later join returns many trades per instrument.

### H. Deployment

#### H499. Fence

An enforceable exclusion boundary that prevents a stale owner from modifying storage after another owner takes over.

Verified: design scope only | Assumptions: planned behavior | Check before sharing: implementation status.
