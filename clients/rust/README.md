# Rust client

[Getting Started](../../docs/getting-started.md) walks through a complete program. The [User Guide](../../docs/user-guide.md) covers schema design, writes, reads, durability and troubleshooting.

**Experimental** · [First workflow](../../docs/stages/1.0.0.md) · [Client matrix](../README.md)

## Implemented behavior

Use the [root Cargo package](../../Cargo.toml), version 1.0.0. The [durable example](examples/durable.rs) and [trade descriptor](examples/trades.rs) show a complete workflow. Run these commands from the repository root with a fresh local path.

```sh
cargo run --locked --example durable -- trades.mpart
cargo run --locked --bin mpblaze -- check trades.mpart
```

Open through `engine::Local` and `FileOptions::append_only`. Pass `Batch::durable` to `Writer::accept` for rows or `ColumnarWriter::insert_columns` for typed columns. The implementation borrows the input only for the call. Check `Writer::status` and the ticket prefix from `force_sync`. Failed publication may require reconciliation on reopen.

Open checks the file descriptor and active root. Run `mpblaze check FILE` for full verification. A default scan verifies its pinned prefix before returning the iterator. `engine::Rows` builds individual output rows on demand for fixed-width snapshots.

For bounded-memory reads of physically ordered data, call `file.prepare_ordered(&guard)?` and then `file.stream_batches(&guard, &query)?`. Keep the same guard for repeated scans. The initial proof may require one full pass. [Streaming](../../docs/features/32-batch-reader.md) can return an error after yielding batches.

Use `Query::all` and retain the handle and snapshot for the full iteration. Each call to `BatchCursor::next_batch` borrows the output from the cursor. The [tests](../../tests/durable.rs) cover stable ties, nulls, numeric precision, pinned reads and reopen. See the [limits and measured profile](../../docs/stages/1.0.0.md#limits-and-failure-semantics).

## Planned behavior

From [1.4.0](../../docs/stages/1.4.0.md), exercise the same workflow with a runtime-neutral async producer. Run the [shared cases](../conformance/README.md) on every supported version.

Verified: Rust native client | Assumptions: cooperative local access | Check before sharing: target hardware.
