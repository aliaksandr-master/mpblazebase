# Multi-process coordination

[Rust contract](../../src/process.rs) | [Roadmap](../../README.md)

## Design and usage

### Choose the ownership policy

The baseline has one writing process per partition file and an internal owner registry. A CLI can communicate with that owner through local IPC. Independent readers of an open partition require a shared pinning protocol before pages may be reused. An in-process reference count alone cannot protect another process.

Keep `Profile::SingleProcess` unless the deployment has a qualified coordinator. For coordinated access select `Profile::MultiProcess` with the coordinator name and require `CoordinatedWrites` from the storage profile. Reject the request if either side lacks support. Never grant a second direct publisher access to the file.

### Transfer ownership

Suppose owner A holds epoch 7 and serves two producer processes. Reader R pins generation 12. Before B can publish under epoch 8, fence A's outstanding I/O, recover the last complete root and establish which reader pins remain live. A late write from A must fail even if it targets previously reserved space. B cannot recycle generation 12 while R holds its pin.

The owner assigns tickets and serializes [publication](05-commit.md) across clients. Validate the acquired fence and release it during handoff. A failed validation or lost coordinator must stop unsafe publication. A timeout alone cannot fence late completions.

### Deployment limits

Qualify locking, durability, shared pins and fencing for the actual filesystem and device. Use published immutable snapshots for unverified network storage. Independent direct publishers, distributed consensus and automatic cross-host failover are outside this profile.

## Acceptance checks

- Open a competing writer with default settings. The second open must fail before any reservation.
- Remove coordination capability or the table opt-in. Neither configuration can admit coordinated writers or claim unsupported durability.
- Delay a write from A across takeover. Confirm no bytes change under the old epoch and R still reads its original values.
- Submit interleaved batches through two clients. Compare the owner's barrier against every ticket in the captured partition prefix.

## Implemented behavior

The [1.16.0 Rust example](../../clients/rust/examples/coordinated.rs) selects `local-mpq1` in the application. One local authority owns an existing MPQ1 profile. [Process tests](../../tests/coordinated.rs) exercise alias rejection, handoff and recovery. See the [operating guide](../user-guide.md#coordinate-local-processes).

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.16.0](../stages/1.16.0.md) | Experimental | Fence producers and drain a journal on handoff. |


Verified: local generation tests | Assumptions: cooperative local access | Check before sharing: storage qualification.
