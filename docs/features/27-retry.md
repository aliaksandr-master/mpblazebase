# Batch deduplication

[Rust contract](../../src/accelerators.rs) | [Roadmap](../../README.md)

## Design and usage

`RetryPolicy::Deduplicate` requires a `retry_id`. `Disabled` rejects supplied IDs. The partition owner reserves that ID before enqueueing work. It compares canonical fingerprints covering all operations in order. A matching retry joins pending work or returns the recorded outcome. A different payload under the same retained ID fails.

For example, a producer loses the reply for ID `A` carrying two trades. After recovery, the durable root contains the trades and their retry record together. Submitting `A` again leaves two trades. Submitting the same rows under a fresh ID in append-only mode produces four.

The retry record shares the [commit boundary](05-commit.md) with its rows inside the partition file. After retention expires, a retry can append the same rows again.

## Acceptance checks

- Race identical submissions and verify a single publication.
- Inject a crash during publication and retry against the recovered root.
- Change one field under a retained ID and verify rejection without new rows.

## Implemented behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.4.0](../stages/1.4.0.md) | Experimental | Recognize repeated submissions by retry ID within the partition retention window. |

Set `QueueOptions::retention` to a positive duration. ID and canonical content hash share the commit with the rows. The window starts at group encoding and uses Unix time. Matching retries recover the original ticket. Reconcile outcomes after expiry or clock jumps.

Rust `mpblaze-base` 1.4.0 on the experimental local profile. See the [example](../../clients/rust/examples/ingestion.rs), [tests](../../tests/ingestion/mod.rs) and [operating limits](../user-guide.md#share-a-buffered-owner).

For [1.5.0 versioned files](../stages/1.5.0.md), replaying the same identified batch within retention preserves the original winner token. After expiry the same ID can produce a new commit sequence and break a revision tie. See the [replacement tests](../../tests/replacement/mod.rs).

Verified: local Rust tests | Assumptions: cooperative local access | Check before sharing: device qualification.
