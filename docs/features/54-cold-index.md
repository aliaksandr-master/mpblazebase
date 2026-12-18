# Persisted index hints

[Roadmap](../../README.md) · [Development batch](../stages/1.21.0.md) · [Page directory](34-page-index.md)

## Implemented behavior

Rust `mpblaze-base` 1.21.0 development, experimental. [Partition::index_hint](../../src/engine/index/reuse.rs) returns optional MPI1 bytes for an append-only guard. Save them separately under application ownership. The core leaves the partition, root format, normal open and full check unchanged. Old readers can ignore the separate file. Versioned and mutable profiles rebuild visibility from authoritative rows and reject exporting MPI1.

## Example

The [selective benchmark](../../clients/rust/examples/selective/bench.rs) measures open, first query, hint writes and full check separately. After saving a hint and reopening the partition, use a local reader.

```rust
let mut saved = std::fs::File::open(hint_path).ok();
let reader = saved.as_mut().map(|f| f as &mut dyn std::io::Read);
let (guard, stats) = file.indexed_snapshot(0, reader)?;
println!("saved orders accepted={}", stats.hint_used);
```

Use a dedicated cache location. To retain the last complete hint during replacement, write a new regular file in the same directory, sync it and rename it over the previous hint. Losing either copy has no effect on acknowledged rows. A truncated, oversized, unreadable, stale or invalid hint falls back to local indexing. An invalid authoritative frame still fails the query.

## MPI1 record

The exact size is 68 + 8 times the physical row count in bytes. Each save writes one such record outside the database. The fixed four-byte magic is followed by a 32-byte scope digest, two arrays of little-endian u32 physical positions in identity and sort order, and a 32-byte BLAKE3 digest of the preceding bytes. [Scope evidence](../../src/engine/disk/frames/index_evidence.rs) includes local device and inode, physical epoch, checkpoint count, descriptor digest, initial and final generation, bounds and frame chain. There are no disk offsets or lengths supplied by the hint.

The reader bounds input using the validated root count, checks every position before indexing and validates both permutations against freshly decoded keys. Exactly N in-range positions strictly increasing by typed key and physical tie breaker prove complete coverage. A valid hint avoids sorting. It does not eliminate the full frame read or the key comparisons. For sorted data the extra I/O can cost more than rebuilding. An existing reusable directory takes precedence.

## Acceptance checks

[Filesystem tests](../../src/engine/index/reuse.tests.rs) reopen saved hints, substitute an identical file with a different inode, simulate interrupted replacement before and after rename, mutate offsets with recomputed checksums, append and compact, and check authoritative corruption. Run `make bench-selective` for logical byte counts and timings. Physical device amplification and actual power-loss recovery require target-system qualification.

Verified: targeted Rust tests | Assumptions: application-owned local sidecar | Check before sharing: old binary matrix and release hardware.
