---
id: BS-001
type: behavior-spec
title: Observable storage contracts
status: DRAFT
lang: en
template: behavior-spec@1
links: PRD-001, ARCH-001
approved_by:
approved_on:
---

# BS-001. Observable storage contracts

<!-- codeit-doc:section status -->
## Status

Draft acceptance contract. The [stage pages](../../README.md) set the first supported scope of each behavior. A later API declaration carries no availability guarantee. The [first stage](../stages/1.0.0.md) records the verified subset. The [architecture](../architecture/ARCH-001-partition-storage.md) explains how the engine could enforce these rules.

<!-- codeit-doc:section id-rules -->
## ID rules

Each area uses a stable letter and three digits. Insert new cases between their neighbors. Preserve identifiers when changing wording.

<!-- codeit-doc:section domains -->
## Behavior

## A. Table identity

### A499. Stable routing

- Given a table identifier and key, compute the partition before allocating space. Reject any filename collision or conflicting embedded identity.
- An immutable routing projection identifies exactly one file even after a schema reload.

## B. Commit and recovery

### B499. Durable publication

- After a durable acknowledgement a reopen includes the entire batch. An interrupted acknowledgement has an unknown outcome. A buffered acknowledgement alone permits loss.
- An acknowledged durable batch survives a crash on a qualified profile.

## C. Concurrent ingestion

### C499. Bounded producers

- Accept tickets 1 and 2, complete 2 first and issue a barrier. Ticket 3 arrives later. The barrier cannot skip 1 or depend on 3. Report any failed covered ticket.
- A force-sync covers every ticket accepted at the call boundary, including reordered work.

## D. Logical visibility

### D499. Visible versions

- An append-only scan keeps duplicate keys. Once point lookups are available an ambiguous single-key read reports a conflict. The following correction case requires versioned mode.

- Write price 120, conditionally patch it to 90 and delete it at a higher revision. An earlier snapshot sees 120. The next fails the predicate price > 100. The last contains no row.
- A late lower revision cannot resurrect a deleted key.

## E. Maintenance

### E499. Online rewrite

- Start with segments A and B. Append D while C replaces their contents. Publication exposes C and D or abandons C. A pinned earlier reader continues to use A and B.
- Every successful concurrent append remains visible through the appropriate snapshot after a merge.

### E749. Retention at compaction

- An opt-in [TTL policy](../features/57-ttl.md) marks a visible row as eligible when its condition is true and any deadline has been reached. Preview has no side effects.
- At the seventh anniversary, a seven-year deadline matches but a strict older-than condition does not. Bind the same cutoff for every row of the attempt. A table policy applies to existing and future writable partitions.
- Leave an eligible row readable until publication. If a correction clears the flag before publication, discard the stale rewrite and evaluate the new winner on retry.
- The [recovery window](../features/57-ttl.md#configure-recovery-per-rule) starts at deletion publication and excludes its end. Restore a deleted occurrence once. Skip a superseding write or explicit point or range deletion. Protect restored rows from the matching rules until release or replacement.

## F. Evolution

### F499. Compatible readers

- Preserve the [negotiated 1.x profile](../compatibility.md) across reopen, append and compaction. Ignore optional hints only if the result and durability are identical. Report unsupported required features before side effects.

- D publishes an optional field while A and B read. Their active queries keep the previous plan. New snapshots check the descriptor and bind compatible projections or fail explicitly.
- Old binaries supporting unknown optional fields can read their projection after an additive change.

## G. Query execution

### G499. Equivalent plans

- A function version changes. Compiled mode rejects an incompatible plan. Hybrid mode rebinds against the current registry. Any stale aggregate state loses eligibility.
- Dynamic, compiled and hybrid modes produce the same defined output or error.

## H. Deployment

### H499. Qualified deployment

- A second default writer fails. In coordinated mode, an owner takeover fences the previous publisher. An old owner cannot modify even a reserved extent after takeover.
- Unverified profiles reject unsupported guarantees. Every adapter preserves supported logical values.

- [Batched lookups and routed operations](../performance-plan.md) preserve request slots and per-route row order. A missing routing predicate cannot eliminate a possible match. Successful routes are never replayed implicitly.

<!-- codeit-doc:section open -->
## Open questions

- OPEN: Define the typed error catalog, retry window and cancellation boundary before freezing the public API.

Verified: design scope only | Assumptions: planned behavior | Check before sharing: implementation status.
