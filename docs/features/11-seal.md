# Partition sealing

[Rust contract](../../src/partition.rs) | [Roadmap](../../README.md)

## Design and usage

### Finish one trading day

Call `Control::seal` for the partition after admitting the final trade. If the accepted tickets end at 37, the finalizer must account for every ticket through 37. A new write during draining is refused. After success, reopen through `Table::sealed_partition`, check the content hash and scan using a read-only guard.

Sealing transitions OPEN to SEALING, rejects new writes and waits for the accepted ticket prefix. The durable root records progress so finalization can resume after interruption. Stale writers must not reopen an already sealed generation.

Build sorted non-overlapping ranges. Preserve all append-only rows, including duplicates. In replacing mode keep the single visible winner per key and discard deletion barriers only when finality makes this safe. Compute exact statistics, verify canonical contents and publish SEALED. See [mutations](08-mutations.md) and [materialization](18-materialization.md).

### Resume after interruption

Store the closed bit in the checksummed root together with lifecycle state. A stale writer must recheck generation and state at publication. Publish SEALING only after all accepted work is durable, or include durable evidence sufficient to resume it. A failure before that transition can leave OPEN.

The final pass can choose larger pages, stronger compression, dense static indexes and precomputed aggregates. Verify a content digest over canonical logical rows separately from structural checksums. The sealed fast path still validates the file identity and format. Late arrivals require an application policy outside the sealed file.

## Acceptance checks

- Seal two append-only copies of key 42. The exact count remains two. For two versions under replacing mode, the count is one.
- Crash before durable SEALING, while building output and after durable SEALED. Verify OPEN where no transition persisted, resumable SEALING or verified SEALED respectively.
- Attempt a stale publication, a late append and a writable reopen. None may modify the sealed generation. Recompute the digest independently.

## Implemented behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.8.0](../stages/1.8.0.md) | Experimental | Close admission, drain writes and durably publish a verified immutable partition. |
| [1.14.0](../stages/1.14.0.md) | Experimental | Build selected aggregate states during finalization. |

Use `FileOptions::enable_sealing` before creation. `Control::seal` closes admission permanently once SEALING is durable. `Partition::seal_file` resumes after interruption. The [interruption tests](../../src/engine/disk/seal.tests.rs) cover both transitions. See the [example](../../clients/rust/examples/sealing.rs) and [tests](../../tests/sealing/mod.rs).

Use the [materialization guide](../user-guide.md#reuse-saved-aggregates), [venue example](../../clients/rust/examples/materialized.rs) and [snapshot tests](../../tests/materialized/mod.rs) for the explicit refresh workflow.

Verified: local Rust tests | Assumptions: cooperative local access | Check before sharing: device qualification.
