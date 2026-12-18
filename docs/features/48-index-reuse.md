# Generation-aware indexes

[Roadmap](../../README.md) · [Development batch](../stages/1.21.0.md) · [Page directory](34-page-index.md)

## Implemented behavior

Rust `mpblaze-base` 1.21.0 development, experimental. [Partition::indexed_snapshot](../../src/engine/index/reuse.rs) pins a fresh guard and eagerly verifies the entire frame chain. The handle retains one immutable directory. Another indexed snapshot can share that directory only on the same handle, with the same physical epoch, logical generation, root digest, extent, usage and filter budget. The immutable descriptor belongs to the handle. Each guard has its own pin and condition cache. The handle's retained directory holds no bank lease.

On an ordinary append-only file, the reader hashes through the old frame boundary and compares the resulting prefix with the verified one. It copies metadata and key columns, decodes only the suffix and orders the combined rows using physical position as the final tie breaker. Overlapping keys remain visible. Replacement and mutation files and files with recyclable banks rebuild on a generation change. A different budget or uncertain ancestry also starts a fresh build. A failed frame check returns the storage error.

## Example

Run `make bench-selective` using the [Rust example](../../clients/rust/examples/selective.rs).

```rust
let (old, _) = file.indexed_snapshot(0, None)?;
let (same, stats) = file.indexed_snapshot(0, None)?;
assert_eq!(file.indexes(&old)?.pages.len(), file.indexes(&same)?.pages.len());
println!("reused rows={} verified payload={}", stats.reused_rows, stats.verified_bytes);
```

Zero disables [page filters](53-page-pruning.md). The optional reader supplies [saved orders](54-cold-index.md). Ordinary snapshots keep lazy indexing and existing archive behavior. Full scans and the inspector's full check still read authoritative data. Each live guard can retain an earlier directory under the existing per-partition cell and payload limits. Drop old guards to release them. The handle serializes index preparation separately from publication.

## Acceptance checks

[Reuse tests](../../src/engine/index/reuse.tests.rs) compare old and new guards against full scans, race first use with append, switch banks, inject an unrelated prefix and damage authoritative bytes. [Mutation tests](../../src/engine/index.mutations.tests.rs) cover winner changes, deletes and repeated reads.

Verified: targeted Rust tests | Assumptions: cooperative local owners | Check before sharing: release qualification and workload-specific gains.
