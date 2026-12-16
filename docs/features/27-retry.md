# Batch deduplication

[Rust contract](../../src/accelerators.rs) | [Roadmap](../../README.md)

## Planned behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.4.0](../stages/1.4.0.md) | Planned | Recognize repeated submissions by retry ID within the partition retention window. |

`RetryPolicy::Deduplicate` requires a `retry_id`. `Disabled` rejects supplied IDs. The partition owner reserves that ID before enqueueing work. It compares canonical fingerprints covering all operations in order. A matching retry joins pending work or returns the recorded outcome. A different payload under the same retained ID fails.

For example, a producer loses the reply for ID `A` carrying two trades. After recovery, the durable root contains the trades and their retry record together. Submitting `A` again leaves two trades. Submitting the same rows under a fresh ID in append-only mode produces four.

The retry record shares the [commit boundary](05-commit.md) with its rows inside the partition file. After retention expires, a retry can append the same rows again.

## Acceptance checks

- Race identical submissions and verify a single publication.
- Inject a crash during publication and retry against the recovered root.
- Change one field under a retained ID and verify rejection without new rows.

## Implemented behavior

None yet.

Verified: design scope only | Assumptions: proposed behavior | Check before sharing: implementation status.
