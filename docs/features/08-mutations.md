# Versioned updates and deletes

[Rust contract](../../src/mutation.rs) | [Roadmap](../../README.md)

## Design and usage

### Correct a trade

Select replacing mode (`FileMode::Versioned`) explicitly for the partition contract. Append-only files retain repeated rows and reject mutation requests with `Unsupported`. Opening one with a newer engine does not change its semantics.

For each key, the visible winner is the maximum `(revision, commit_seq, op_index)` in the snapshot. A delete at revision 8 suppresses a late revision 7. A later valid winner must remain visible. Deletion barriers remain until late arrivals can no longer violate the contract.

A point read returns the winning row and complete version token or absence for a missing or deleted key. Pass that token back unchanged to perform an optimistic update.

| Operation on key 42 | Result in a new snapshot |
| --- | --- |
| PUT revision 6, price 120, size 3 | `get` returns the row and token T. |
| Patch price to 90 at revision 7 using T | Price becomes 90, size remains 3 and the token changes. |
| Patch size using T again | `Conflict`. Neither field changes. |
| DELETE at revision 8, then a late PUT at revision 7 | `get` returns `None`. |
| PUT a complete row at revision 9 | The new row is visible. |

### Apply one atomic change

A PUT supplies a complete replacement. An UPDATE supplies a base version and a field mask. Validate against the logical winner at publication, including earlier operations in the same batch. Reject missing bases, changes to identity and stale preconditions atomically. DELETE appends a versioned tombstone. A later higher-version PUT can recreate the key. An equal revision uses publication order, then operation index. Never relocate a patch without retaining its base or materializing the resulting row.

For a range deletion, call [RangeWriter::delete_ranges](../../src/accelerators.rs) with a `RangeDelete` batch. Supply the half-open identity interval `[42, 45)` and a revision. Apply the deletion barrier to 42, 43 and 44, including keys without a current row. Leave key 45 alone. A later arrival below the barrier cannot restore a suppressed key. Restrict each atomic range to one partition.

Track changes by group and column and maintain per-range watermarks. Append invalidates affected filters and aggregates, including after compaction. See [scan](09-scan.md).

A per-group mutation summary distinguishes possible replacements, patches and deletes. Absent or stale metadata forces resolution. Preserve original logical versions through physical rewrites.

## Acceptance checks

- Pin a snapshot after each operation in the example and reread all five after compaction. Compare values and full version tokens.
- Write two PUTs with equal revision in one batch. The higher operation index wins. A subsequent equal-revision commit wins over both.
- Mix one stale conditional patch with a valid PUT. Verify that neither publishes. Check both endpoints of a range delete and a late insert into a previously empty gap.

## Implemented behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.5.0](../stages/1.5.0.md) | Experimental | Choose replacing semantics and resolve full rows by logical version. |
| [1.6.0](../stages/1.6.0.md) | Experimental | Check expected versions, apply masked patches and delete points or key ranges. |
| [1.7.0](../stages/1.7.0.md) | Experimental | Preserve logical tokens and deletion barriers through physical rewrites. |

MPC1 preserves each winning (commit, operation) pair and all point and range deletion markers. Physical coverage after a rewrite cannot reconstruct discarded versions. See the [example](../../clients/rust/examples/compaction.rs) and [tests](../../tests/compaction/mod.rs).

For full replacements the greatest revision wins, with ties broken by commit sequence then original operation position. Reopening retains the same token. Enable the separate mutation profile to add conditional operations.

Rust `mpblaze-base` 1.5.0 on the experimental local profile. See the [example](../../clients/rust/examples/replacement.rs), [reference tests](../../tests/replacement/mod.rs) and [usage guide](../user-guide.md#replace-rows-by-revision).

A patch is materialized during publication. Stale, absent and decreasing conditional versions return `Conflict`. Earlier operations in a successful batch are visible to later ones. Unconditional late arrivals participate in normal winner selection.

Rust `mpblaze-base` 1.6.0 on the experimental strict local mutation profile. See the [example](../../clients/rust/examples/mutations.rs), [tests](../../tests/mutations/mod.rs) and [operating limits](../user-guide.md#correct-and-delete-records).

Verified: local Rust tests | Assumptions: cooperative local access | Check before sharing: device qualification.
