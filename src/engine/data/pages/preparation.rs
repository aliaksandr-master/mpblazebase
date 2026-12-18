//! Bound one MPG1 preparation to the owner's worker budget. Each lane
//! owns its column arrays and checksums. The directory uses the complete
//! group's header even in a partial lane.
use super::{
    Buffer, ENTRY, Error, HEADER, Record, Result, Values, encode_into, header, pack, shape,
    write_pages,
};
use crate::engine::{Row, data};
use std::thread;

fn reserve(out: &mut Vec<u8>, size: usize) -> Result<()> {
    out.clear();
    out.try_reserve_exact(size).map_err(|_| Error::Backpressure)
}

fn lane(schema: &Record, rows: &[Row], first: usize, width: usize) -> Result<Vec<u8>> {
    let count = rows.len();
    let buffer = Buffer::range(schema, rows, first..first + width)?;
    let batch = buffer.batch().data;
    let mut size = pack::overhead(width);
    for column in &batch.columns {
        size += count.div_ceil(8) + shape(&column.values).0.fixed_bytes(count);
        size += match &column.values {
            Values::Binary { data, .. } => data.len(),
            Values::Utf8 { data, .. } => data.len(),
            _ => 0,
        };
    }
    let mut out = Vec::new();
    reserve(&mut out, size)?;
    out.extend_from_slice(&header(count, schema.fields.len())?);
    out.resize(pack::overhead(width), 0);
    write_pages(&mut out, &[batch], count, 0, 0)?;
    Ok(out)
}

pub(in crate::engine) fn prepare(
    out: &mut Vec<u8>,
    schema: &Record,
    rows: &[Row],
    size: usize,
    workers: usize,
) -> Result<bool> {
    reserve(out, size)?;
    let columns = schema.fields.len();
    if workers < 2 || columns < 2 || rows.len() < 256 {
        let buffer = Buffer::new(schema, rows)?;
        encode_into(out, &[buffer.batch().data], rows.len())?;
        return Ok(false);
    }
    out.extend_from_slice(&header(rows.len(), columns)?);
    out.resize(pack::overhead(columns), 0);
    let stride = columns.div_ceil(workers);
    thread::scope(|scope| {
        let mut pending = Vec::new();
        // Keep one lane on the preparer. Spawn at most workers - 1.
        for first in (stride..columns).step_by(stride) {
            let width = stride.min(columns - first);
            let worker = thread::Builder::new()
                .spawn_scoped(scope, move || lane(schema, rows, first, width))?;
            pending.push((width, worker));
        }
        let mut entry = HEADER;
        let mut append = |width: usize, bytes: &[u8]| {
            let end = entry + width * ENTRY;
            out[entry..end].copy_from_slice(&bytes[HEADER..pack::overhead(width)]);
            out.extend_from_slice(&bytes[pack::overhead(width)..]);
            entry = end;
        };
        append(stride, &lane(schema, rows, 0, stride)?);
        for (width, worker) in pending {
            append(width, &worker.join().map_err(|_| Error::UnknownOutcome)??);
        }
        if out.len() != size {
            return Err(Error::ContractMismatch);
        }
        Ok(true)
    })
}

/// Recovery scratch is private to one schema and one prefix verification.
#[derive(Default)]
pub(in crate::engine) struct Decoder(Option<Buffer>);

impl Decoder {
    pub(in crate::engine) fn rows(
        &mut self,
        schema: &Record,
        pages: &[u8],
        limit: usize,
    ) -> Result<Vec<Row>> {
        let buffer = super::decode_with(schema, pages, self.0.take())?;
        let rows = data::materialize(&buffer.batch().data).map_err(|_| Error::Corrupt)?;
        // Cache only an exact row shape. Variable columns can have a
        // different byte count in each frame and are rebuilt on demand.
        if pages.len() + buffer.columns.len() * size_of::<super::BufferedColumn>() <= limit {
            self.0 = Some(buffer);
        }
        Ok(rows)
    }
}
