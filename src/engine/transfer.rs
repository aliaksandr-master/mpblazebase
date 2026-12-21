//! Reconstruct original durable batches from a pinned, lossless history.
use super::{
    Cell, Guard, Partition, Row, Usage, checkpoint, data, index::Catalog, maintenance, metadata,
};
use crate::{
    Error, Result,
    concurrency::{Snapshot, Snapshots},
    schema::Record,
};

#[cfg(test)]
#[path = "transfer.tests.rs"]
mod tests;

/// Logical history at the captured writer boundary, projected to the new schema.
#[derive(Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct TransferReport {
    /// Last logical commit, independent of physical rewrites.
    pub through: u64,
    /// All original operations, including superseded versions.
    pub rows: usize,
    /// Rows selected by the winner rule.
    pub visible: usize,
    /// Sum of target MPG1 payload lengths, excluding framing and roots.
    pub payload_bytes: usize,
    /// BLAKE3 of projected batches, complete version tokens and visibility in commit order.
    pub digest: [u8; 32],
    /// Wrapping sum over all operations. NULL adds zero, binary and text add
    /// byte lengths, booleans add 0 or 1, and floats contribute their bits.
    pub control: i128,
}

fn contribution(cell: &Cell) -> i128 {
    match cell {
        Cell::Null => 0,
        Cell::Bool(v) => i128::from(*v),
        Cell::I8(v) => i128::from(*v),
        Cell::I16(v) => i128::from(*v),
        Cell::I32(v) => i128::from(*v),
        Cell::I64(v) => i128::from(*v),
        Cell::I128(v) => *v,
        Cell::U8(v) => i128::from(*v),
        Cell::U16(v) => i128::from(*v),
        Cell::U32(v) => i128::from(*v),
        Cell::U64(v) => i128::from(*v),
        Cell::U128(v) => v.cast_signed(),
        Cell::F32(v) => i128::from(v.to_bits()),
        Cell::F64(v) => i128::from(v.to_bits()),
        Cell::Binary(v) => v.len() as i128,
        Cell::Utf8(v) => v.len() as i128,
    }
}

fn check_profile(file: &Partition) -> Result<()> {
    let header = &file.header;
    if header.mutations()
        || header.journal()
        || header.sealable()
        || header.ttl()
        || header.compactable() != file.schema().revision_field.is_none()
        || metadata::grouped(file.schema())
    {
        return Err(Error::Unsupported);
    }
    Ok(())
}

// The caller has validated the schema transition. Never permit a resize to
// truncate a row, or allocate an expanded frame before checking its cell cap.
fn batches(
    file: &Partition,
    guard: &Guard<'_>,
    schema: &Record,
    mut visit: impl FnMut(u64, Vec<Row>, usize) -> Result<()>,
) -> Result<()> {
    file.check_guard(guard)?;
    check_profile(file)?;
    if !schema.fields.starts_with(&file.schema().fields)
        || schema.revision_field != file.schema().revision_field
    {
        return Err(Error::ContractMismatch);
    }
    let width = schema.fields.len();
    let mut usage = Usage::default();
    let mut through = 0;
    let mut batch = |commit, mut rows: Vec<Row>| {
        through += 1;
        if commit != through {
            return Err(Error::Corrupt);
        }
        data::pages::budget(schema, rows.len())?;
        for row in &mut rows {
            row.resize(width, Cell::Null);
        }
        let size = data::encoded_size(schema, &rows)?;
        usage = usage.extend(width, rows.len(), size)?;
        if file.header.compactable() {
            maintenance::bound(usage, width, 0)?;
        }
        visit(commit, rows, size)
    };

    let mut frames = file.frames(guard)?;
    let mut stream = checkpoint::Stream::new(&frames);
    while let Some((_, payload)) = frames.next_payload()? {
        let (pages, _, origins) = stream.next(&file.header, payload, None)?;
        let rows = data::decode(file.schema(), pages)?;
        if origins.is_empty() {
            batch(stream.commit, rows)?;
        } else {
            // Stream validates contiguous (commit, op) pairs and the row count.
            let mut rows = rows.into_iter();
            for run in origins.chunk_by(|a, b| a.0 == b.0) {
                batch(run[0].0, rows.by_ref().take(run.len()).collect())?;
            }
        }
    }
    if through != guard.visible_through() || usage.rows != guard.usage.rows {
        return Err(Error::Corrupt);
    }
    Ok(())
}

struct Audit<'a> {
    catalog: &'a Catalog,
    visible: Vec<bool>,
    hash: blake3::Hasher,
    usage: Usage,
    control: i128,
}

impl<'a> Audit<'a> {
    fn new(file: &Partition, guard: &'a Guard<'_>) -> Result<Self> {
        let catalog = file.catalog(guard)?;
        // Physical positions are in original commit order even when a rebuild
        // changes sort order. Mark winners without relying on their sort rank.
        let mut visible = vec![false; guard.usage.rows];
        for &row in &catalog.by_sort {
            visible[row] = true;
        }
        let mut hash = blake3::Hasher::new();
        hash.update(b"MPBlazeBase/day-history/v1\0");
        Ok(Self {
            catalog,
            visible,
            hash,
            usage: Usage::default(),
            control: 0,
        })
    }

    fn record(&mut self, commit: u64, rows: &[Row], payload: &[u8]) -> Result<()> {
        self.hash
            .update(&commit.to_le_bytes())
            .update(&(rows.len() as u64).to_le_bytes())
            .update(&(payload.len() as u64).to_le_bytes())
            .update(payload);
        for (operation, row) in rows.iter().enumerate() {
            let position = self.usage.rows + operation;
            let token = self.catalog.version(position)?;
            if token.commit_seq != commit || token.op_index as usize != operation {
                return Err(Error::Corrupt);
            }
            self.hash
                .update(&token.revision.to_le_bytes())
                .update(&token.commit_seq.to_le_bytes())
                .update(&token.op_index.to_le_bytes())
                .update(&[u8::from(self.visible[position])]);
            for cell in row {
                self.control = self.control.wrapping_add(contribution(cell));
            }
        }
        self.usage.rows += rows.len();
        self.usage.bytes += payload.len();
        Ok(())
    }

    fn finish(self, through: u64) -> TransferReport {
        TransferReport {
            through,
            rows: self.usage.rows,
            visible: self.catalog.by_sort.len(),
            payload_bytes: self.usage.bytes,
            digest: self.hash.finalize().into(),
            control: self.control,
        }
    }
}

pub(super) fn preview(
    source: &Partition,
    guard: &Guard<'_>,
    schema: &Record,
) -> Result<TransferReport> {
    let mut audit = Audit::new(source, guard)?;
    batches(source, guard, schema, |commit, rows, size| {
        audit.record(commit, &rows, &data::encode_rows(schema, &rows, size)?)
    })?;
    Ok(audit.finish(guard.visible_through()))
}

fn verify(source: &Partition, guard: &Guard<'_>, target: &Partition) -> Result<TransferReport> {
    let after = target.snapshot()?;
    if guard.visible_through() != after.visible_through() || guard.usage.rows != after.usage.rows {
        return Err(Error::Corrupt);
    }
    let mut original = Audit::new(source, guard)?;
    let mut copied = Audit::new(target, &after)?;
    if original.visible != copied.visible {
        return Err(Error::Corrupt);
    }
    let schema = target.schema();
    let mut frames = target.frames(&after)?;
    batches(source, guard, schema, |commit, rows, size| {
        // The fresh target has one canonical raw frame per original batch.
        // Compare bytes before hashing, including NaN payloads and signed zero.
        let expected = data::encode_rows(schema, &rows, size)?;
        let (_, actual) = frames.next_payload()?.ok_or(Error::Corrupt)?;
        if expected != actual {
            return Err(Error::Corrupt);
        }
        original.record(commit, &rows, &expected)?;
        copied.record(commit, &data::decode(schema, actual)?, actual)
    })?;
    let report = original.finish(guard.visible_through());
    if frames.advance()? || report != copied.finish(after.visible_through()) {
        return Err(Error::Corrupt);
    }
    Ok(report)
}

pub(super) fn transfer(
    source: &Partition,
    guard: &Guard<'_>,
    target: &Partition,
) -> Result<TransferReport> {
    check_profile(target)?;
    source.check_guard(guard)?;
    if std::ptr::eq(source, target) {
        return Err(Error::Conflict);
    }
    {
        let mut state = target.state()?;
        state.writable()?;
        if state.disk.generation() != 0 {
            return Err(Error::Conflict);
        }
        state.persist_owned(|disk| {
            disk.load_day(|write| {
                batches(source, guard, target.schema(), |_, rows, size| {
                    write(
                        &data::encode_rows(target.schema(), &rows, size)?,
                        rows.len(),
                    )
                })
            })
        })?;
        state.usage = state.disk.usage()?;
    }
    verify(source, guard, target)
}
