# Storage profiles

[Rust contract](../../src/storage.rs) | [Roadmap](../../README.md)

## Planned behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [Unassigned](../stages/managed-reads.md) | Planned | Permit read-only mappings of sealed files on qualified profiles. |

## Design and usage

### Select a backend

Request `FilesystemFactory::capabilities` for `trades.mpart`, then open with `Access::Positioned` or `Access::Auto`. For a backend qualified only for positioned reads, automatic read-only open reports `Positioned` and its reason. An explicit `Direct` request returns `Unsupported`. Refuse a strict writer if its publication barriers are unavailable.

To fetch a 64-byte block at offset 4096, a first `read_at` returning 40 bytes leaves 24 bytes at offset 4136. Continue until complete. A zero-byte read before the end of the declared block is an error. Check offset arithmetic and file bounds before allocating.

A partition file holds schema metadata, data and index pages, a segment directory, free space information and two root slots. Pages use an explicit versioned little-endian encoding with lengths and offsets. Raw Rust structure layouts are not an on-disk format.

New data is written directly as readable blocks. Normal operation has no separate WAL and ordinary compaction does not require a second data file. Page allocation must avoid live snapshots, background jobs and valid recovery roots. A free suffix may be truncated only when safe.

Checksums detect corruption. They do not reconstruct lost data. Recovery selects a valid durable root and rejects ambiguous corruption with an explicit error. See [commit](05-commit.md).

### Access policy

Mapped and direct modes are conditional design options. Their presence in the enum does not imply support in the first release.

| Request | Proposed behavior |
| --- | --- |
| Auto | Start with buffered positioned reads. Consider a faster qualified path per file and workload. |
| Mmap | Pin immutable extents and forbid truncation or reuse under a mapping. Prefer sealed files. |
| Direct | Check alignment, sizes and cache coherence. Reject unsupported explicit requests. |
| Positioned | Read exact offsets, handle short reads and bound prefetch. Use a portable backend for unknown filesystems. |

Qualify APFS, NTFS and ext4 separately for locking, ordering, metadata persistence and truncation. NFS does not imply a universal ban on mapping. Mapping availability alone says little about cross-client coherence. Default unqualified network storage to validated immutable reads. Report the selected mode and reason. Auto tuning may change buffering and group sizes without weakening requested durability.

## Acceptance checks

- Simulate short reads followed by completion and by premature EOF. Return the exact block in the first case and an error in the second.
- Remove a required sync capability. Verify that strict creation fails without downgrading the request.
- Interrupt a root update and reopen the previous valid generation. Verify that read-only inspection never changes file length.

## Implemented behavior

The [1.16.0 Rust example](../../clients/rust/examples/coordinated.rs) selects `local-mpq1` in the application. One local authority owns an existing MPQ1 profile. [Process tests](../../tests/coordinated.rs) exercise alias rejection, handoff and recovery. See the [operating guide](../user-guide.md#coordinate-local-processes).

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.16.0](../stages/1.16.0.md) | Experimental | Qualify a local MPQ1 owner for coordinated writes. |
| [1.0.0](../stages/1.0.0.md) | Experimental | Read and write by offset and report available persistence guarantees. |
| [1.10.0](../stages/1.10.0.md) | Experimental | Bound prefetch on positioned reads. Direct reads remain planned. |

[LocalFs](../../src/engine/disk/local.rs) selects positioned I/O for Auto and Positioned. A strict writable handle checks the parent and file, takes an exclusive lock and requires local APFS or Linux ext4. Only macOS/APFS was exercised. The [failure tests](../../src/engine/disk.tests.rs) include partial I/O.

Rust `mpblaze-base` 1.0.0 on the [experimental local profile](../stages/1.0.0.md). See the [running example](../../clients/rust/examples/durable.rs) and [round-trip tests](../../tests/durable.rs).

The [1.8.0 archive](../stages/1.8.0.md) uses positioned reads and a verified directory shared by immutable snapshots. No mapped backend is qualified. Explicit mapping requests return `Unsupported`. See the [profile tests](../../tests/sealing/mod.rs).

Rust [1.10.0](../stages/1.10.0.md) is experimental. The worker path uses checked positioned reads from a pinned directory. No direct or mapped backend is qualified. See the [example](../../clients/rust/examples/parallel.rs) and [file tests](../../tests/parallel/mod.rs).

Verified: local Rust tests | Assumptions: cooperative local access | Check before sharing: device qualification.

## Sealed access decision

The [managed batch](../stages/managed-reads.md) keeps `Access::Auto` on checked positioned reads. The [workspace](../../Cargo.toml) forbids unsafe code. The pinned [rustix mapping API](https://docs.rs/rustix/1.1.6/rustix/mm/fn.mmap.html) requires an unsafe call and the optional mm feature. Sealing prevents engine rewrites. A cooperative file lock cannot prevent an unrelated descriptor from truncating the mapped extent. Neither the engine nor a safe mapping owner currently enforces that lifetime requirement. Explicit `Mmap` therefore remains unsupported. The [sealed test](../../tests/sealing/mod.rs) compares automatic and positioned opens, exercises page reuse and rejects forced mapping on the same finalized file.
