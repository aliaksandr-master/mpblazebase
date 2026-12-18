# Versioned route policies

[Roadmap](../../README.md) · [1.21.0 development stage](../stages/1.21.0.md) · [Daily partitions](02-partition.md) · [V1 hash shards](44-shard-writes.md)

## Implemented behavior

**Experimental in 1.21.0** for local Rust, strict append-only daily roots. The original constructor and routing vectors remain available. Use [`ShardLayout::with_policy`](../../src/engine/table/shards.rs) on one to 64 fresh directories. Every field must be part of the immutable key. The timestamp is still a non-null signed UTC nanosecond value.

| [Policy](../../src/engine/table/shards/policy.rs) | Input and routing |
| --- | --- |
| `Hash { seed }` | BLAKE3 over the seed followed by one or more ordered u64 fields, all little-endian. Reduce the first eight bytes as a little-endian u64 modulo slot count. |
| `Values` | One u64 field. The position of its value in the distinct list is its slot. Reject unmapped values. |
| `Range` | One u64 field, N-1 strictly increasing nonzero cuts. A value equal to a cut goes to the higher slot. |
| `Time` | Empty field list. Split nanoseconds since UTC midnight at N-1 increasing cuts strictly inside the day. This also handles timestamps before 1970. |
| `Custom` | Register a trusted deterministic function of 1..64 u64 keys under a stable nonzero 16-byte identity. Reject missing or out-of-range results. The application must change the identity whenever behavior changes. |

The mandatory `[shards]` section of each `mpblaze.toml` records the slot and the v2 descriptor including fields, rule and parameters. Its digest participates in the table identity. Opening requires an exact match to the supplied layout. A legacy daily opener rejects the new config. Use a separate layout and validate a data copy for changes to placement. Never replace a config or write to individual files behind the owner. Each `provision` operation creates missing configs independently and can resume after interruption with the same layout. A retry and an exclusive claim both sync the directory before accepting a matching configuration.

## Example

Run [the scale example](../../clients/rust/examples/shard_queries/scale.rs) with `make bench-scale`. To place four virtual slots on two lanes and then three, use existing dedicated directories and a schema with timestamp field 2 and symbol field 1.

```rust
let layout = ShardLayout::with_policy(&roots, table_id, &schema, 2, &[1],
    ShardPolicy::Range(vec![32, 64, 96]))?;
layout.provision()?;
let mut owner = layout.claim()?;
// Reconcile outstanding operations against the application log before admission.
let first = owner.resume_after_recovery(&[0, 0, 1, 1])?;
let next = owner.handoff(&first, &[0, 1, 2, 2])?;
for outcome in owner.append(&next, Batch::durable(rows))? {
    record_result(outcome.route, outcome.result);
}
```

The [writer](../../src/engine/table/shards/owner.rs) locks all pinned root directories without waiting. A lane (0 through 7) serializes its slots within a call. No thread affinity is implied. Scoped workers join before handoff can replace the map. The old lease and all clones expire together. Reopening always starts without a lease. An I/O or uncertain per-file result fences further work until the caller explicitly reconciles and resumes. Do not retry a successful route. The strict profile rejects retry IDs, and a numeric ticket is meaningful only in its original file.

Use `layout.open()` for reads. Exact complete tuples select one slot per day. Partial tuples and time-only policies search all slots. A hot single tuple stays on one slot. The mapping affects scheduling only. There is no global commit point, distributed ownership or automatic replay.

## Acceptance checks

[Filesystem tests](../../src/engine/table/shards/policy.tests.rs) cover interrupted provisioning, concurrent claims, stale leases after transfer and restart, failed mappings, time and range boundaries, partial failures and recovery. Sealing and compaction profiles are incompatible and are rejected on restart. See the [scale measurements](../performance-plan.md#shard-scale-run).

Verified: local Rust tests and scale example | Assumptions: cooperative local owners and a deterministic resolver | Check before sharing: target storage and skew.
