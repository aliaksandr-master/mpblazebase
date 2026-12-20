# Managed read memory

[Roadmap](../../README.md#features) · [1.22.0](../stages/managed-reads.md) · [Parallel scans](39-parallel.md)

## Acceptance checks

Share a budget between two active cursors and a shard query. Reject excess work before dispatch. Release reservations on failure and drop. Exercise page reuse, eviction, independent generations and input damage. Check identical values with a zero-byte cache.

## Implemented behavior

**Experimental in Rust 1.22.0**

The Rust [admission pool](../../src/engine/memory.rs) is opt-in. Share one `MemoryBudget` or its clones. Independent pools do not coordinate. The scope is a process. Old entry points retain their limits. The unit is bytes of reserved work. This is an estimate, with no control over allocator fragmentation, OS cache, stacks, handles, schema and recovery metadata, caller-owned results or other allocations in the process.

| Consumer | Lifetime and charge |
| --- | --- |
| `Partition::managed_snapshot` | One directory estimate for the pinned generation, held until snapshot drop. |
| `ManagedSnapshot::cursor` | A second estimate per live cursor, including while stalled. Accelerated readers also reserve the largest job estimate times the number of active lanes. Worker joins precede release. |
| `ManagedSnapshot::aggregate` | Scan estimate plus a caller-supplied group allowance. The cap includes weighted map overhead, keys, state vectors, encoded states and result cells. Existing count and state limits still apply. |
| `Buffered::create_managed` and `open_managed` | Full tuned queue capacity, including codec reservations. Reserve before creating or reopening. Release when the shared queue is dropped. |
| [Shard scans](45-shard-reads.md#bounded-shard-pages) | Sum the largest active file estimates and charge sort, output, merge buffers or [partial states](46-shard-aggregates.md#bounded-candles) through completion. |

A file estimate is 64 KiB plus four times encoded payload bytes and, per physical row, 128 bytes and two cell slots per field. Small projections also pay for full input. File selection and metadata open use the existing file-count limits before scan admission. Charges can exceed actual use. They can also underestimate allocations for very wide, compressed or variable-width data. Keep headroom and measure RSS. A denied reservation returns `Backpressure` without waiting or revoking a live cursor.

### Resident pages

Each managed guard has a private identity and byte ceiling. The shared pool keeps at most 256 encoded pages in least-recently-used order. Demand evicts pages before rejecting work. Page charges include the entry and payload. The cursor's own reservation covers copies used for decoding. A miss reads through the pinned descriptor outside the pool lock. Concurrent misses can issue redundant reads. Only one entry survives for that extent and change stamp.

Hits require the same guard, offset, length, file change time and size. They pass through the same page checksum and decoding logic. Metadata failure bypasses caching. An append can invalidate earlier hits without changing the guard's visible prefix. No entry crosses a reopen, bank reuse or new snapshot. Dropping the guard releases its pages. Keep the existing cooperative file ownership rules. A cache hit cannot certify current media health. Use a fresh full check for that purpose.

See the [guide example](../user-guide.md#share-a-memory-budget), [memory tests](../../src/engine/memory.tests.rs), [aggregate tests](../../tests/aggregates/mod.rs) and [sealed fallback tests](../../tests/sealing/mod.rs).

Verified: local Rust tests | Assumptions: cooperative local files | Check before sharing: target memory headroom.
