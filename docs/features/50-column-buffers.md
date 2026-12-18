# Borrowed and owned columns

[Roadmap](../../README.md) · [Performance backlog](../performance-plan.md#backlog) · [Underlying contract](22-columnar-insert.md)

## Planned behavior

Expose typed column batches without allocating an object for every row. Use direct views for compatible immutable layouts and bounded decoding otherwise. Retain owners for validity, offsets, scale and endian conversion. Keep NumPy and Arrow integration optional. Reject invalid strides or lengths.

## Example

Read only IDs and nullable prices. Pass a borrowed Rust slice, a Python memoryview or a Node Buffer to a consumer.

## Acceptance checks

Compare values, tokens, nulls, offsets, allocations and throughput with rows. Hold results across GC, cursor advancement and close. Count all transport copies separately.

Verified: design only | Assumptions: compatible local profile | Check before sharing: implementation status.
