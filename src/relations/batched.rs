use super::plan::{charge, input_bytes};
use super::{Error, JoinKind, JoinedRow, Keys, Limits, Output, Result};

fn batch_capacity(
    left: Keys<'_>,
    kind: JoinKind,
    limits: Limits<'_>,
    batch_rows: usize,
) -> Result<usize> {
    if batch_rows == 0 || matches!(kind, JoinKind::Right | JoinKind::Full | JoinKind::Cross) {
        return Err(Error::ContractMismatch);
    }
    let bytes = input_bytes(left, &[], limits)?;
    let capacity = left.len().min(batch_rows).min(limits.max_rows);
    limits.reserve(charge(bytes, capacity * size_of::<Option<usize>>())?)?;
    Ok(capacity)
}

/// Stream a many-to-one traversal against a pinned, unique right index.
///
/// `lookup` receives up to `batch_rows` input keys and equally many initially
/// empty output slots. For each non-null hit, write its original right row
/// position to the corresponding slot. Keep misses and null keys empty.
/// The index provider must guarantee uniqueness, preserve repeated requests
/// and propagate read errors. It accounts for its own storage and I/O buffers.
/// Only left-driven operations are possible without enumerating the index.
/// The byte limit covers left input and reusable result slots.
///
/// # Errors
/// Returns an error on unsupported join kinds, a zero batch size, a match
/// for a null key, insufficient memory, cancellation or callback failure.
pub fn join_batched(
    left: Keys<'_>,
    kind: JoinKind,
    limits: Limits<'_>,
    batch_rows: usize,
    mut lookup: impl FnMut(&[Option<&[u8]>], &mut [Option<usize>]) -> Result<()>,
    emit: impl FnMut(JoinedRow) -> Result<()>,
) -> Result<usize> {
    let capacity = batch_capacity(left, kind, limits, batch_rows)?;
    let mut hits = vec![None; capacity];
    let mut output = Output::new(limits, emit);
    let mut offset = 0;
    while offset < left.len() && !output.full() {
        limits.check()?;
        let count = capacity
            .min(left.len() - offset)
            .min(limits.max_rows - output.rows);
        let batch = &left[offset..offset + count];
        let slots = &mut hits[..count];
        slots.fill(None);
        lookup(batch, slots)?;
        for (i, &hit) in slots.iter().enumerate() {
            limits.check()?;
            if hit.is_some() && batch[i].is_none() {
                return Err(Error::ContractMismatch);
            }
            if kind == JoinKind::Left || (hit.is_some() != (kind == JoinKind::Anti)) {
                output.push(JoinedRow {
                    left: Some(offset + i),
                    right: if kind == JoinKind::Semi { None } else { hit },
                })?;
            }
        }
        offset += count;
    }
    Ok(output.rows)
}
