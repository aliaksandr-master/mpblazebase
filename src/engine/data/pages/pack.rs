//! Write each projected batch directly behind the same MPG1 directory.
use super::{Buffer, ENTRY, HEADER, Record, Result, header, reserve, write_pages};
use crate::engine::{Row, data};

pub(in crate::engine) const fn overhead(width: usize) -> usize {
    HEADER + ENTRY * width
}

pub(in crate::engine) fn append(
    out: &mut Vec<u8>,
    schema: &Record,
    rows: usize,
    fields_per_pass: usize,
    limit: usize,
    mut project: impl FnMut(&[usize]) -> Result<Vec<Row>>,
) -> Result<()> {
    let start = out.len();
    let width = schema.fields.len();
    reserve(out, overhead(width), limit)?;
    out.extend_from_slice(&header(rows, width)?);
    out.resize(start + overhead(width), 0);

    let mut subset = schema.clone();
    let mut fields = std::mem::take(&mut subset.fields).into_iter();
    let indices: Vec<_> = (0..width).collect();
    for pass in indices.chunks(fields_per_pass) {
        subset.fields.clear();
        subset.fields.extend(fields.by_ref().take(pass.len()));
        let values = project(pass)?;
        let size = data::encoded_size(&subset, &values)? - overhead(pass.len());
        reserve(out, size, limit)?;
        let buffer = Buffer::new(&subset, &values)?;
        drop(values);
        write_pages(out, &[buffer.batch().data], rows, start, pass[0])?;
    }
    Ok(())
}
