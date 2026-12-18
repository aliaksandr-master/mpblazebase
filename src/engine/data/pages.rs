//! MPG1: row and field counts, then a directory in schema order and dense
//! pages in the same order. All counts, offsets and numbers are little endian.
use super::{
    Array, Buffer, BufferedColumn, ColumnarBatch, Error, Kind, MAX_BYTES, Record, Result, Values,
    all_present, check_shape, merge_mask, present, range, shape,
};
use zerocopy::{FromBytes, Immutable, IntoBytes, little_endian::U64};

mod codec;
mod preparation;
pub(in crate::engine) use preparation::{Decoder, prepare};
pub(in crate::engine) mod grouped;
pub(in crate::engine) mod index;
pub(in crate::engine) mod pack;

const HEADER: usize = 12;
const ENTRY: usize = 9 + blake3::OUT_LEN;

// Bound geometric growth when the next marker or page crosses a power of two.
pub(in crate::engine) fn reserve(out: &mut Vec<u8>, bytes: usize, limit: usize) -> Result<()> {
    let remaining = limit - out.len();
    if bytes > remaining {
        return Err(Error::Backpressure);
    }
    if bytes > out.capacity() - out.len() {
        out.reserve_exact(bytes.max(out.len()).min(remaining));
    }
    Ok(())
}

fn checksum(header: &[u8], descriptor: &[u8], page: &[u8]) -> blake3::Hash {
    blake3::Hasher::new()
        .update(header)
        .update(descriptor)
        .update(page)
        .finalize()
}

fn count(n: usize) -> Result<[u8; 4]> {
    Ok(u32::try_from(n)
        .map_err(|_| Error::ContractMismatch)?
        .to_le_bytes())
}

fn header(rows: usize, columns: usize) -> Result<[u8; HEADER]> {
    let mut bytes = [0; HEADER];
    bytes[..4].copy_from_slice(b"MPG1");
    bytes[4..8].copy_from_slice(&count(rows)?);
    bytes[8..].copy_from_slice(&count(columns)?);
    Ok(bytes)
}

fn descriptor(field: crate::schema::FieldId, kind: Kind, length: usize) -> Result<[u8; 9]> {
    let mut bytes = [0; 9];
    bytes[..4].copy_from_slice(&field.to_le_bytes());
    bytes[4] = kind as u8;
    bytes[5..].copy_from_slice(&count(length)?);
    Ok(bytes)
}

fn append<const N: usize, T: IntoBytes + Immutable + Copy>(
    out: &mut Vec<u8>,
    values: &[T],
    little: fn(T) -> [u8; N],
) {
    if cfg!(target_endian = "little") {
        out.extend_from_slice(values.as_bytes());
    } else {
        out.extend(values.iter().copied().flat_map(little));
    }
}

struct PageWriter {
    start: usize,
    rows: usize,
    written: usize,
}

impl PageWriter {
    fn variable(
        &self,
        out: &mut Vec<u8>,
        offsets: &[u64],
        data: &[u8],
        mask: Option<&[u8]>,
    ) -> Result<()> {
        if mask.is_none() && offsets.len() == self.rows + 1 {
            append(out, offsets, u64::to_le_bytes);
            out.extend_from_slice(data);
            return Ok(());
        }
        // All fragments share one offset table and a single initial zero.
        let base = self.start + (self.rows + 1) * 8;
        if self.written == 0 {
            out.resize(base, 0);
        }
        let start = self.start + (self.written + 1) * 8;
        if let Some(mask) = mask {
            // NULL input may have arbitrary associated bytes. Collapse it to an empty range.
            for i in 0..offsets.len() - 1 {
                if present(mask, i) {
                    out.extend_from_slice(&data[range(offsets, i)?]);
                }
                let at = start + i * 8;
                let end = (out.len() - base) as u64;
                out[at..at + 8].copy_from_slice(&end.to_le_bytes());
            }
        } else {
            let prior = (out.len() - base) as u64;
            for (at, offset) in out[start..base]
                .as_chunks_mut::<8>()
                .0
                .iter_mut()
                .zip(&offsets[1..])
            {
                at.copy_from_slice(&(prior + offset).to_le_bytes());
            }
            out.extend_from_slice(data);
        }
        Ok(())
    }
}

pub(super) enum Page<'a> {
    Fixed(&'a [u8]),
    Binary(&'a [U64], &'a [u8]),
    Utf8(&'a [U64], &'a str),
}

fn parse(kind: Kind, rows: usize, data: &[u8]) -> Result<Page<'_>> {
    let len = kind.fixed_bytes(rows);
    if !matches!(kind, Kind::Binary | Kind::Utf8) {
        if data.len() != len || kind == Kind::Bool && data.iter().any(|&b| b > 1) {
            return Err(Error::Corrupt);
        }
        return Ok(Page::Fixed(data));
    }
    let (offsets, bytes) = data.split_at_checked(len).ok_or(Error::Corrupt)?;
    let offsets = <[U64]>::ref_from_bytes(offsets).map_err(|_| Error::Corrupt)?;
    if offsets[0].get() != 0
        || offsets[rows].get() != bytes.len() as u64
        || !offsets.iter().map(|n| n.get()).is_sorted()
    {
        return Err(Error::Corrupt);
    }
    if kind == Kind::Binary {
        return Ok(Page::Binary(offsets, bytes));
    }
    let text = str::from_utf8(bytes).map_err(|_| Error::Corrupt)?;
    for offset in offsets {
        if !text.is_char_boundary(usize::try_from(offset.get()).map_err(|_| Error::Corrupt)?) {
            return Err(Error::Corrupt);
        }
    }
    Ok(Page::Utf8(offsets, text))
}

macro_rules! codecs {
    ($($variant:ident $ty:ident $tag:literal,)+) => {
        impl Kind {
            fn fixed_bytes(self, count: usize) -> usize {
                match self {
                    Self::Bool => count,
                    $(Self::$variant => count * size_of::<$ty>(),)+
                    Self::Binary | Self::Utf8 => (count + 1) * 8,
                }
            }
        }

        impl PageWriter {
            fn write(&self, out: &mut Vec<u8>, values: &Values<'_>, mask: Option<&[u8]>) -> Result<()> {
                let start = out.len();
                match values {
                    Values::Bool(v) => out.extend_from_slice(v.as_bytes()),
                    $(Values::$variant(v) => append(out, v, $ty::to_le_bytes),)+
                    Values::Binary { offsets, data } => return self.variable(out, offsets, data, mask),
                    Values::Utf8 { offsets, data } => return self.variable(out, offsets, data.as_bytes(), mask),
                }
                if let Some(mask) = mask {
                    let width = shape(values).0.fixed_bytes(1);
                    for (i, bytes) in out[start..].chunks_exact_mut(width).enumerate() {
                        if !present(mask, i) {
                            bytes.fill(0);
                        }
                    }
                }
                Ok(())
            }
        }

        impl Array {
            fn reset_fixed(&mut self, kind: Kind, rows: usize) -> bool {
                match (self, kind) {
                    (Array::Bool(v), Kind::Bool) if v.capacity() >= rows => v.clear(),
                    $((Array::$variant(v), Kind::$variant) if v.capacity() >= rows => v.clear(),)+
                    _ => return false,
                }
                true
            }

            pub(super) fn extend_fixed(&mut self, data: &[u8]) -> Result<()> {
                match self {
                    Array::Bool(v) => v.extend(data.iter().map(|&b| b != 0)),
                    $(Array::$variant(v) => v.extend(data.as_chunks::<{size_of::<$ty>()}>().0.iter().copied().map($ty::from_le_bytes)),)+
                    Array::Binary(..) | Array::Utf8(..) => return Err(Error::Corrupt),
                }
                Ok(())
            }
        }
    };
}
numbers!(codecs);

// The cell limit bounds the directory, bitmaps and fixed-size arrays.
// Subtract them before copying any application-provided variable payloads.
pub(in crate::engine) fn budget(schema: &Record, count: usize) -> Result<usize> {
    check_shape(schema.fields.len(), count)?;
    let mut fixed = HEADER;
    for field in &schema.fields {
        fixed += ENTRY + count.div_ceil(8) + Kind::parse(field)?.fixed_bytes(count);
    }
    MAX_BYTES.checked_sub(fixed).ok_or(Error::ContractMismatch)
}

fn write_column(
    out: &mut Vec<u8>,
    fragments: &[ColumnarBatch<'_>],
    rows: usize,
    i: usize,
) -> Result<()> {
    let start = out.len();
    out.resize(start + rows.div_ceil(8), 0);
    let mut writer = PageWriter {
        start: out.len(),
        rows,
        written: 0,
    };
    for fragment in fragments {
        let part = &fragment.columns[i];
        let mask = part
            .validity
            .filter(|mask| !all_present(mask, fragment.rows));
        merge_mask(
            &mut out[start..writer.start],
            writer.written,
            mask,
            fragment.rows,
        );
        writer.write(out, &part.values, mask)?;
        writer.written += fragment.rows;
    }

    Ok(())
}

pub(super) fn encode(fragments: &[ColumnarBatch<'_>], rows: usize, size: usize) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(size);
    encode_into(&mut out, fragments, rows)?;
    Ok(out)
}

fn encode_into(out: &mut Vec<u8>, fragments: &[ColumnarBatch<'_>], rows: usize) -> Result<()> {
    let columns = &fragments[0].columns;
    out.extend_from_slice(&header(rows, columns.len())?);
    out.resize(HEADER + ENTRY * columns.len(), 0);
    write_pages(out, fragments, rows, 0, 0)
}

fn write_pages(
    out: &mut Vec<u8>,
    fragments: &[ColumnarBatch<'_>],
    rows: usize,
    header_start: usize,
    first_column: usize,
) -> Result<()> {
    for (i, col) in fragments[0].columns.iter().enumerate() {
        let start = out.len();
        write_column(out, fragments, rows, i)?;
        let kind = shape(&col.values).0;
        let (prefix, page) = out.split_at_mut(start);
        let (header, dir) = prefix[header_start..].split_at_mut(HEADER);
        let entry = &mut dir[(first_column + i) * ENTRY..][..ENTRY];
        entry[..9].copy_from_slice(&descriptor(col.field, kind, page.len())?);
        let digest = checksum(header, &entry[..9], page);
        entry[9..].copy_from_slice(digest.as_bytes());
    }
    Ok(())
}

fn number(bytes: &[u8]) -> usize {
    u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as usize
}

pub(super) fn visit(
    schema: &Record,
    payload: &[u8],
    mut consume: impl FnMut(Kind, usize, &[u8], Page<'_>) -> Result<()>,
) -> Result<usize> {
    let (header, rest) = payload.split_at_checked(HEADER).ok_or(Error::Corrupt)?;
    if payload.len() > MAX_BYTES
        || &header[..4] != b"MPG1"
        || number(&header[8..]) != schema.fields.len()
    {
        return Err(Error::Corrupt);
    }
    let count = number(&header[4..8]);
    check_shape(schema.fields.len(), count).map_err(|_| Error::Corrupt)?;
    let (dir, mut pages) = rest
        .split_at_checked(ENTRY * schema.fields.len())
        .ok_or(Error::Corrupt)?;
    for (field, entry) in schema.fields.iter().zip(dir.as_chunks::<ENTRY>().0) {
        let kind = Kind::parse(field)?;
        let page = pages
            .split_off(..number(&entry[5..9]))
            .ok_or(Error::Corrupt)?;
        if entry[..4] != field.id.to_le_bytes()
            || entry[4] != kind as u8
            || checksum(header, &entry[..9], page).as_bytes() != &entry[9..]
        {
            return Err(Error::Corrupt);
        }
        let (validity, data) = page
            .split_at_checked(count.div_ceil(8))
            .ok_or(Error::Corrupt)?;
        if !field.nullable && !all_present(validity, count) {
            return Err(Error::Corrupt);
        }
        consume(kind, count, validity, parse(kind, count, data)?)?;
    }
    if !pages.is_empty() {
        return Err(Error::Corrupt);
    }
    Ok(count)
}

pub(super) fn decode(schema: &Record, payload: &[u8]) -> Result<Buffer> {
    decode_with(schema, payload, None)
}

fn decode_with(schema: &Record, payload: &[u8], prior: Option<Buffer>) -> Result<Buffer> {
    let mut previous = prior.map(|buffer| (buffer.count, buffer.columns.into_iter()));
    let mut columns = Vec::with_capacity(schema.fields.len());
    let count = visit(schema, payload, |kind, rows, validity, page| {
        if let Some((count, cached)) = &mut previous
            && *count == rows
            && let Some(mut column) = cached.next()
            && let Page::Fixed(bytes) = page
            && column.values.reset_fixed(kind, rows)
        {
            column.values.extend_fixed(bytes)?;
            column.validity.copy_from_slice(validity);
            columns.push(column);
            return Ok(());
        }
        let values = match page {
            Page::Fixed(bytes) => {
                let mut values = kind.allocate(rows);
                values.extend_fixed(bytes)?;
                values
            }
            Page::Binary(offsets, data) => {
                Array::Binary(offsets.iter().map(|n| n.get()).collect(), data.to_vec())
            }
            Page::Utf8(offsets, data) => {
                Array::Utf8(offsets.iter().map(|n| n.get()).collect(), data.to_owned())
            }
        };
        columns.push(BufferedColumn {
            field: schema.fields[columns.len()].id,
            values,
            validity: validity.to_vec(),
        });
        Ok(())
    })?;
    Ok(Buffer { count, columns })
}
