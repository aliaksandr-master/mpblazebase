//! Assemble one bounded, private rewrite from an immutable snapshot. The
//! publisher owns the reservation and rechecks the budget and input epoch.
use super::{
    Guard, Partition, checkpoint,
    data::{MAX_BYTES, pages},
    delta::{self, Mark},
    disk::REWRITE_OVERHEAD,
};
use crate::{
    Error, Result,
    accelerators::{CompactionStrategy, RewriteBudget},
};

#[cfg(test)]
#[path = "pack.tests.rs"]
mod tests;

pub(super) struct Packed {
    pub(super) payload: Vec<u8>,
    pub(super) rows: usize,
    pub(super) live_bytes: u64,
    pub(super) output_bytes: u64,
    pub(super) delta_groups: usize,
}

pub(super) fn check_budget(live: u64, output: u64, budget: &RewriteBudget) -> Result<()> {
    if u128::from(output) > budget.max_output_bytes.get() as u128
        || u128::from(output) * 1000
            > u128::from(live) * u128::from(budget.max_amplification_milli.get())
    {
        return Err(Error::Backpressure);
    }
    Ok(())
}

// Raw MPG1 groups have an implicit Put at each position. Mutations store
// materialized values, so the exact same permutation works for every pass.
fn markers(
    file: &Partition,
    guard: &Guard<'_>,
    positions: &[usize],
    limit: usize,
) -> Result<(Vec<u8>, usize)> {
    if !file.header.mutations() {
        return Ok((Vec::new(), 0));
    }
    let mut frames = file.frames(guard)?;
    let mut stream = checkpoint::Stream::new(&frames);
    let mut selected = Vec::with_capacity(positions.len());
    let mut base = 0;
    let mut delta_groups = 0;
    while let Some((_, payload)) = frames.next_payload()? {
        let (pages, mut marks, _) = stream.next(&file.header, payload, None)?;
        let end = base + checkpoint::rows(pages)?;
        delta_groups += usize::from(marks.iter().any(|m| !matches!(m, Mark::Put)));
        while let Some(&row) = positions.get(selected.len()).filter(|&&row| row < end) {
            selected.push(if marks.is_empty() {
                Mark::Put
            } else {
                std::mem::replace(&mut marks[row - base], Mark::Put)
            });
        }
        base = end;
    }
    let prefix = delta::prefix(file.schema(), &selected, limit)?;
    Ok((prefix, delta_groups))
}

pub(super) fn build(
    file: &Partition,
    guard: &Guard<'_>,
    strategy: CompactionStrategy,
    budget: &RewriteBudget,
) -> Result<Packed> {
    let catalog = file.catalog(guard)?;
    let positions = catalog.rewrite_rows();
    let rows = positions.len();
    let schema = file.schema();
    let width = schema.fields.len();
    let minimum = MAX_BYTES - pages::budget(schema, rows).map_err(|_| Error::Backpressure)?;
    let checkpoint_bytes = checkpoint::prefix_size(rows);
    let limit = budget
        .max_output_bytes
        .get()
        .saturating_sub(usize::try_from(REWRITE_OVERHEAD).map_err(|_| Error::Backpressure)?)
        .min(MAX_BYTES);
    let marker_limit = limit
        .checked_sub(checkpoint_bytes + minimum)
        .ok_or(Error::Backpressure)?;
    let mut metadata = checkpoint_bytes + pages::pack::overhead(width);
    if file.header.mutations() {
        if marker_limit < delta::HEADER_BYTES + rows {
            return Err(Error::Backpressure);
        }
        metadata += delta::HEADER_BYTES;
    }
    // At fixed metadata cost the largest permitted frame has the best
    // possible ratio. Reject impossible caps before gathering any payloads.
    check_budget(
        (limit - metadata) as u64,
        limit as u64 + REWRITE_OVERHEAD,
        budget,
    )?;
    let (prefix, delta_groups) = markers(file, guard, &positions, marker_limit)?;
    let origins = positions
        .iter()
        .map(|&row| {
            let version = catalog.version(row)?;
            Ok((version.commit_seq, version.op_index))
        })
        .collect::<Result<Vec<_>>>()?;
    let mut payload = checkpoint::encode(&origins, &prefix)?;
    drop(origins);
    drop(prefix);
    let pass = match strategy {
        CompactionStrategy::Automatic => width,
        CompactionStrategy::Vertical { fields_per_pass } => fields_per_pass.get(),
    };
    let mut reader = catalog.reader(schema, file.frames(guard)?);
    pages::pack::append(&mut payload, schema, rows, pass, limit, |fields| {
        reader.project(&positions, fields)
    })?;
    // Pages include validity and offsets. Surviving operations include their
    // tags, patch masks and range endpoints, excluding all envelope headers.
    let live_bytes = (payload.len() - metadata) as u64;
    let output_bytes = payload.len() as u64 + REWRITE_OVERHEAD;
    check_budget(live_bytes, output_bytes, budget)?;
    Ok(Packed {
        payload,
        rows,
        live_bytes,
        output_bytes,
        delta_groups,
    })
}
