# Shipping compatible releases

[Release stages and features](../README.md) · [Client contracts](../clients/README.md) · [Acceptance plan](test-plan/TP-001-acceptance.md)

## First production contract

The first working Rust release is [1.0.0](stages/1.0.0.md). Its acceptance boundary is a complete synchronous round trip on a qualified local backend. The Rust application owns a typed append-only partition, can acknowledge durable batches, recover it and read the original data. A standalone diagnostic tool must be able to inspect it. Additional languages, automatic routing, indexing, compression and replacement can ship later. The experimental package implements the local workflow. Production qualification and release are separate steps.

A release can include several workflows. Develop them on `dev` and assign a shared version when preparing a [release batch](development.md#release-procedure). Planned work can remain unversioned. Package versions, file revisions, schema generations and the active reader and writer profiles are separate values. Client releases can move independently. Publishing a core patch never depends on waiting for a future client.

## Compatibility contract

- **Applications.** Retain released public signatures, defaults, errors and semantics throughout 1.x. Add optional traits, configuration keys and versioned descriptors. Do not add required methods to a released trait, required fields to a public struct literal or cases to a released exhaustive enum. Rebuild and test existing Rust consumers against the new library. No stable Rust dynamic ABI is assumed.
- **Files.** New cores must read existing 1.x files and append to writable ones without a mandatory rewrite. A 1.0 append-only file continues to return repeated keys after replacement is available. Reopening or compacting it must not change its mode, schema, sort order or compatibility floor.
- **Older binaries.** An application compiled against an older core keeps working on its original profile. To keep several versions active, pin the common set of reader and writer capabilities. A writer must never emit a new required encoding or semantic change outside that set. Raising the floor is explicit, never a side effect of a library update. Create a separate target and verify it before any incompatible cutover.
- **Clients.** A client declares the result and durability guarantees it needs. Each published adapter must continue to run its existing workflows at each stage. The same operation against the same snapshot must produce equivalent values or equivalent typed errors in every supporting client. A client may fall back to a slower equivalent path. It must surface unavailable operations.

## Trade clients in 2.0.0

Upgrade the [Python](../clients/python/README.md) and [Node.js](../clients/nodejs/README.md) adapters to 1.1.0 before switching to the 2.x worker. The 1.0.0 adapters reject its major version before opening a file. The new adapters retain support for compatible 1.x workers. Registry 1, operation checks and both Trade file profiles remain unchanged. The new [multi-model APIs](multi-model.md) are Rust-only.

## Retention profiles in 1.23.0

[TTL](features/57-ttl.md) adds mandatory MPT1 reader and writer support to a raw compactable file. Table ownership additionally requires MPW1, even when the effective policy is empty. The first MPT1 frame contains length-delimited metadata and a checkpoint with original operation positions. A reserved row count identifies an empty checkpoint in these profiles. Replacing the bank can advance the logical commit for expiry or restoration. An older reader or writer must reject these files. Existing profiles preserve their interpretation of both root slots.

## Opening a file

The experimental 1.0.0 build uses [file revision 2.0](stages/1.0.0.md#file-format-20). It rejects the unreleased revision 1 prototype with `Unsupported` and never migrates it in place. The prototype's serialization traits have been removed and the concrete row iterator is now `Rows`. The release guarantee starts with published files.

Opening via `Local` validates the header and selected root, including the extent and usage counters. Opening a strict writer or appending does not certify old pages. Run `check` to verify the committed chain before relying on its contents. Default append-only scans verify their pinned prefix before yielding any values. Versioned scans can reuse a verified directory on the same snapshot. Set `query.index = Some("full".into())` to force a new full decode. The opt-in [streaming cursor](features/32-batch-reader.md) validates each frame before lending its batches and can fail later in the scan.

The opt-in [MPQ1 profile](stages/1.4.0.md#compatibility-and-limits) adds required reader and writer features at creation. Only `Buffered::open` can resume publication. It verifies all committed groups to reconstruct retries before admitting new work. Read-only `Local` and `Inspector` retain fast open.

The [versioned profile](stages/1.5.0.md#compatibility-and-limits) adds an explicit mode, revision field and required MPV1 feature. A schema with identity fields remains append-only unless the application explicitly selects versioning. Use separate files for different winner rules.

The [1.6.0 mutation profile](stages/1.6.0.md#compatibility-and-limits) adds layout bit 2 and a required MPM1 feature. Opening a full-replacement file with mutation options fails even if the schema matches. Readers that do not support deletion markers must reject the file before returning rows.

The [1.7.0 profile](stages/1.7.0.md#compatibility-and-limits) sets layout bit 3 and requires MPC1 on both sides before the first rewrite. A snapshot generation identifies a physical publication. Use `visible_through()` for the logical commit sequence. Older readers must reject this profile, including empty files.

The [1.8.0 archive profile](stages/1.8.0.md#compatibility-and-limits) adds layout bit 4 and mandatory MPS1 reader and writer features at creation. The first publication of SEALING closes admission across restarts. A sealed typed open checks the logical digest. Use `inspect` for metadata alone. The new `ArchiveTable` retains the original `DailyTable` associated types by providing a separate table implementation.

The [1.9.0 price projection](stages/1.9.0.md#projection-format) is an optional cache outside both MPC1 banks. It changes no root or mandatory descriptor. A prior MPC1 writer can ignore, invalidate or trim the projection. Readers use the base whenever the projection cannot prove complete coverage. A query using `Order::By` needs a 1.9 or newer reader.

[1.10.0 scans](stages/1.10.0.md) use existing files without rewriting them. Requesting the [MPD1 dictionary profile](stages/1.10.0.md#dictionary-format) requires both readers and writers from 1.10.0 or later, even when individual pages fall back to raw. Omit `dictionary` to keep the previous MPG2 contract.

[1.11.0 views](stages/1.11.0.md) are separate TOML documents. No partition bytes or daily settings change. A plan depends on its schema, contract, function versions and typed expressions. Unknown names fail before execution.

[1.12.0 aggregates](stages/1.12.0.md) use a separate function registry fingerprint. Existing row views keep their 1.11 fingerprints. Older parsers reject aggregate definitions. Keep documents separate when sharing the same partitions with readers that only understand row views.

[1.13.0 generated views](stages/1.13.0.md) store Rust source outside the partition. The strict mode requires an exact match of schema, contract, function registry and plan. Hybrid and dynamic calls check the typed interface of the active view. Keep the matching generator and runtime in the same build.

[1.14.0 aggregate states](stages/1.14.0.md#optional-records) use the optional tail of an MPC1 file. A file can hold either MPA1 states or an MPP1 sort projection. Each builder refuses the other format. A prior reader can ignore the cache, report an invalid projection or trim the tail during defragmentation. No authoritative bytes depend on these records.

[1.15.0 day generations](stages/1.15.0.md) keep each earlier descriptor and data file intact. The optional MPE1 head selects a separate MPC1 append-only or MPV1 versioned file. Use the new owner exclusively. Older inspectors understand the underlying files. Older typed callers must keep their original descriptor and matching generation or explicitly validate the extension with `ViewCatalog::projected` on the new core.

Use a length-delimited versioned header, page directory and checksum coverage. Store the format major and minor, table and partition IDs, schema and contract fingerprints, mode, lifecycle, required reader features and required writer features in the validated metadata. Optional records have bounded lengths so old readers can skip them without parsing the payload. Unknown mandatory flags and unsupported major versions fail before data access. Check the newest valid generation for compatibility. Never select an older root merely because the latest one needs a newer decoder.

At open, intersect the application's declared profile, the file requirements, the capabilities provided by this core and the storage backend. Recheck after a generation or ownership change. If a reader can interpret a file but a writer cannot preserve an unknown extension, deny writing. Preserve unknown optional metadata across rewrites or refuse the rewrite. Verify the file's identity independently of its path.

The [1.3.0 grouped profile](stages/1.3.0.md) uses layout bit 0 of the original reserved word. Earlier binaries reject the descriptor before parsing per-field codec flags. The default raw profile still has both bytes zero. A grouped file requires its declared decoder even when every stored page chose raw.

[1.16.0 coordination](stages/1.16.0.md) uses the existing MPQ1 profile. Its socket frames, session and fencing tokens are transient. Earlier journal inspectors can check the same file after the owner exits. Use the same retry window across restarts. A new endpoint cannot extend expired retry protection.

[Core 1.17.0](stages/1.17.0.md) adds an experimental local bridge for the exact append-only and mutable Trade profiles. Registry 1 and the operation list are negotiated before opening a file. The adapter version is independent. No disk feature is added. A host without a matching worker cannot use this API.

[Core 1.18.0](stages/1.18.0.md) retains the 1.17 worker protocol and storage profiles. The [Node.js 1.0.0 client](../clients/nodejs/README.md) requires compatible 1.x capabilities from 1.17 onward. A host must preserve all integer bits, scale and nulls. Shared users transfer ownership by closing the previous worker.

## Which properties may be ignored?

| Input | Older application or core | Required outcome |
| --- | --- | --- |
| Optional prefetch distance, worker count or SIMD hint | Use positioned reads or a scalar worker. | Report the unused hint and preserve results. |
| Optional index or saved aggregate | Use authoritative pages and version resolution. | Match the optimized plan exactly. |
| Unknown optional metadata | Skip its checked length on read. | Preserve it on write or refuse mutation. |
| Unknown spelling in a required setting | Reject configuration. | Keep the prior valid binding and issue a diagnostic. |
| Explicit strict sync, new required codec, replacement rule or delete marker | Reject an unsupported operation or file. | Never weaken durability or expose a hidden row. |
| New nullable field | Bind only if the projection is proven compatible. | Otherwise reject before scanning. |

**Example.** A 1.10.0 writer targeting a 1.0.0 reader can prefetch, vectorize and build optional indexes while retaining raw authoritative pages in the original profile. If the requested encoding would require a decoder that reader lacks, an adaptive policy chooses raw pages. An explicit requirement for that encoding fails. A 1.0.0 reader must not read a replacing table as an append-only log.

## Experimental extensions

[Client MultiGet](stages/1.19.0.md) uses an optional operation under registry 1. Both sides retain the previous handshake. Capability negotiation determines availability even when package versions match. [Local sharding](stages/1.20.0.md) uses separate configured daily roots. Each retains the earlier storage profile. Legacy daily writers do not enforce shard placement and must stay outside the owner boundary.

[Parallel shard reads](stages/1.21.0.md) and [shard OHLCV](stages/1.21.0.md#shard-ohlcv) are local Rust operations on that same layout. They add no file features or bridge operations. Missing paths are treated as empty under the dedicated-root contract. Selected files must open read-only and pass validation through the end of their pinned prefixes.

[Versioned routing](features/47-route-policies.md) uses new root configuration. A legacy daily opener rejects those roots. Existing hash layouts retain their original mapping. [Tuned ingestion](features/51-group-commit.md) keeps the buffered storage profile. [Saved orders](features/54-cold-index.md) are disposable application files outside the partition.

[Client cursors](features/49-stream-pages.md) add optional registry 1 operations. Require all three names before use. Old peers keep their existing scan semantics. [Column replies](features/50-column-buffers.md) travel over the same private pipes.

## Recording progress

| Status | Meaning | Evidence required |
| --- | --- | --- |
| ⚪ Planned | The behavior is specified. | Scope, example, error path and acceptance checks. |
| 🔵 In progress | Work has begun. | Implementation change linked from the chapter. |
| 🟡 Experimental | An opt-in path runs under documented constraints. | Reproducible example, tests and a list of limits. |
| 🟢 Ready | The stated workflow passes its release checks. | Released version, platforms, runnable example and acceptance results. |
| 🟣 Stable | Compatibility is verified across supported versions. | Published contract, prior fixtures and regression results. |

Keep a separate status for each dated capability in a feature chapter. When behavior is present, move the corresponding row and its description from **Planned behavior** to **Implemented behavior**. Record the actual package and version, supported clients and profiles, limitations, and links to the executable example and tests. Leave later changes in the planned section. A declaration, benchmark target or merged stub never counts as an implementation.

The stage status covers its full promised workflow. The feature status in the README covers its first usable scope. Link each later extension to its own stage and record its status locally. Update the roadmap, chapter and release evidence in the same change. A new experiment cannot downgrade a previously supported contract.

## Release checks

Every stage must provide all of the following before it can be marked Ready.

- Build a minimal program using the released API and run the complete workflow described on the stage page. Verify the same behavior through every available client that advertises it.
- Run all previously released examples against the new core. Open golden files from every supported minor release, append where permitted and reopen with the original reader under the pinned profile.
- Include negative cases for unsupported options, old writers, malformed metadata, rejection before side effects and explicit downgrade attempts. Confirm ignored hints are observable through diagnostics.
- Test restart and failure boundaries for changes that affect persistent data. Verify logical results, version tokens and durable acknowledgements. Compare optimized reads with a full reference scan.
- Ship matching CLI diagnostics, documentation and benchmarks. Record CPU, memory, I/O, latency and any regression against a comparable baseline. Document the qualified OS, filesystem and device combinations.
- Build the Rust core on its own. Run client conformance separately. Only the stage introducing a given adapter requires its first release.

Verified: local release checks for experimental profiles | Assumptions: cooperative clients | Check before sharing: target storage and client versions.

## Managed reads in 1.22.0

[Admission and cache](features/56-managed-reads.md), [external runs](features/45-shard-reads.md#bounded-shard-pages) and [snapshot copies](features/07-concurrency.md#publish-an-independent-snapshot) use [experimental Rust entry points in 1.22.0](stages/managed-reads.md). The existing public option literals, client operation registry, storage profiles and file format stay unchanged. Scratch files are private to a query. An exported snapshot uses the source profile and a separate inode. The [comparison](performance-plan.md#local-comparison) cross-reads and appends the strict fixture with both cores.
