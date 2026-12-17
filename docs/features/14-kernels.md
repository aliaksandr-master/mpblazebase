# SIMD kernels

[Rust contract](../../src/kernels.rs) | [Roadmap](../../README.md)

## Design and usage

### Compare scan strategies

Run a scalar scan with `price > 100` on `[NULL, 100, 101, 99, 120]`. Filtering retains positions 2 and 4 (zero-based), giving `[101, 120]`. Repeat with vector execution enabled and split after the third element. Both the combined selection and the ordered result must match.

Use `Kernel::execute` with the scalar mode as the reference for each supported operation. Automatic dispatch chooses an available implementation at a batch or group boundary. If the caller requires a specific unsupported operation, return `Unsupported` before attempting it.

### Dispatch and merge safely

Consider ISA-specific checksumming, bit unpacking, null masks, dictionary comparisons, selection, reductions and merge comparisons. Candidate families include SSE, AVX2, AVX-512 and NEON. Feature detection must include OS support. Retain safe scalar tails and handle unaligned slices. Prefer scalar execution for tiny inputs when measured faster. Stored bytes are CPU-independent.

Null handling, integer overflow, decimal scale and floating-point edge cases require explicit equivalent semantics. Unsupported instructions fall back safely. A faster kernel cannot change snapshot or mutation rules.

Partition independent [scan](09-scan.md) tasks within the scratch-memory budget. Merge in query order before imposing a global limit. Overlapping versions require resolution across task boundaries. Use a defined reduction order for [aggregates](16-aggregates.md). Future instruction sets can reuse the same file format.

## Acceptance checks

- Compare scalar and available vector paths at lengths zero, one less than a vector, one vector and one more. Repeat on unaligned slices.
- Disable an ISA in the capability probe. Automatic selection must avoid it and return the reference result.
- Shuffle task completion order and include duplicate keys, overflow and nulls. Compare ordered rows and errors. Measure each kernel before claiming a speedup.

## Implemented behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.10.0](../stages/1.10.0.md) | Experimental | Select vector kernels and parallel scan tasks while retaining scalar semantics. |
| [1.12.0](../stages/1.12.0.md) | Experimental | Compare ordered partial reductions against the full scalar scan. |

Readers can vectorize a supported predicate before feeding dense batches to checked scalar accumulators. See the [example](../../clients/rust/examples/aggregates.rs) and [boundary tests](../../tests/aggregates/mod.rs).

Rust [1.10.0](../stages/1.10.0.md) is experimental. `engine::PriceFilter` compares packed little-endian i64 values against an exclusive bound. It appends bytes 0 and 1. The SIMD mode requires little-endian AArch64 with NEON. The safe loop relies on LLVM vectorization. A partial input word fails before output changes. Automatic dispatch uses scalar comparisons for groups below 16 rows or an unavailable ISA. See [boundary tests](../../src/engine/vector.tests.rs). See the [example](../../clients/rust/examples/parallel.rs) and [file tests](../../tests/parallel/mod.rs).

Verified: local Rust tests | Assumptions: cooperative local access | Check before sharing: target hardware.
