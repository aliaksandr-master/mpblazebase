//! Mutation inputs are single-row MPG1 frames in schema or mask order.

use super::{Cell, Cow, Error, Partition, Record, Result, Row, Value, data, delta};
use crate::write::Patch;

impl Partition {
    /// Encode a complete replacement in schema order for [`crate::write::Operation::Put`].
    /// Supply the same key and revision in the operation and the row.
    ///
    /// # Errors
    /// Rejects unsupported profiles and invalid or oversized rows.
    pub fn encode_put(&self, row: &[Cell]) -> Result<Value> {
        self.require_mutations()?;
        encode(self.schema(), row)
    }

    /// Encode patch values in the given field order. Pass the same field IDs
    /// to [`Patch::field_mask`]. Identity and revision fields are not patchable.
    ///
    /// # Errors
    /// Rejects unsupported profiles, empty, repeated or unknown fields and
    /// values that do not fit their declared types or the frame limit.
    pub fn encode_patch(&self, fields: &[u32], values: &[Cell]) -> Result<Value> {
        self.require_mutations()?;
        let schema = self.schema();
        let indices = delta::patch_indices(schema, fields)?;
        encode(&projection(schema, &indices), values)
    }
}

fn projection(schema: &Record, indices: &[usize]) -> Record {
    // The MPG1 value codec needs just the selected field descriptors.
    Record {
        fields: indices.iter().map(|&i| schema.fields[i].clone()).collect(),
        name: String::new(),
        version: schema.version,
        schema_hash: Vec::new(),
        contract_hash: Vec::new(),
        revision_field: None,
        key_fields: Vec::new(),
        sort_key: Vec::new(),
    }
}

pub(super) fn remaining<'a>(
    mut budget: usize,
    cells: impl IntoIterator<Item = &'a Cell>,
) -> Result<usize> {
    for cell in cells {
        let bytes = match cell {
            Cell::Binary(v) => v.len(),
            Cell::Utf8(v) => v.len(),
            _ => continue,
        };
        budget = budget.checked_sub(bytes).ok_or(Error::ContractMismatch)?;
    }
    Ok(budget)
}

fn encode(schema: &Record, row: &[Cell]) -> Result<Value> {
    if row.len() != schema.fields.len() {
        return Err(Error::ContractMismatch);
    }
    remaining(data::pages::budget(schema, 1)?, row)?;
    let rows = [row.to_vec()];
    data::encode_rows(schema, &rows, data::encoded_size(schema, &rows)?)
}

pub(super) fn decode(schema: &Record, bytes: &[u8]) -> Result<Row> {
    let mut frame = data::FrameBatch::default();
    if frame
        .load(schema, bytes)
        .map_err(|_| Error::ContractMismatch)?
        != 1
    {
        return Err(Error::ContractMismatch);
    }
    let batch = frame.batch(bytes).map_err(|_| Error::ContractMismatch)?;
    data::materialize(&batch.data)?
        .pop()
        .ok_or(Error::ContractMismatch)
}

pub(super) fn apply(
    schema: &Record,
    base: Cow<'_, [Cell]>,
    patch: &Patch,
    budget: usize,
) -> Result<Row> {
    let indices = delta::patch_indices(schema, &patch.field_mask)?;
    let updates = decode(&projection(schema, &indices), &patch.value)?;
    // Measure the resulting row before cloning. A tiny patch can inherit
    // almost a full frame of variable data from a previous operation.
    let mut cells: Vec<_> = base.iter().collect();
    for (&i, value) in indices.iter().zip(&updates) {
        cells[i] = value;
    }
    remaining(budget, cells)?;
    let mut row = base.into_owned();
    for (i, value) in indices.into_iter().zip(updates) {
        row[i] = value;
    }
    Ok(row)
}
