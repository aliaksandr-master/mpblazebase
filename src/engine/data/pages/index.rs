//! Trusted page locations for a pinned, fully validated MPG1 frame.
use super::{
    ENTRY, Error, HEADER, Kind, MAX_BYTES, Record, Result, check_shape, checksum, descriptor,
    header, number, present, visit,
};
use crate::{accelerators::PageOffset, engine::data::Cell, layout::Block, schema::Field};
use std::num::NonZeroU32;

#[cfg(test)]
#[path = "index.tests.rs"]
mod tests;

pub(in crate::engine) fn describe(
    schema: &Record,
    payload: &[u8],
    offset: u64,
    run: u64,
    first_row: u64,
) -> Result<Vec<PageOffset>> {
    if crate::engine::metadata::grouped(schema) {
        return super::grouped::describe(schema, payload, offset, run, first_row);
    }
    let rows = visit(schema, payload, |_, _, _, _| Ok(()))?;
    let rows = u32::try_from(rows)
        .ok()
        .and_then(NonZeroU32::new)
        .ok_or(Error::Corrupt)?;
    if run == 0 || first_row.checked_add(u64::from(rows.get())).is_none() {
        return Err(Error::Corrupt);
    }
    // visit proves that the directory is complete and its lengths sum to
    // exactly the bytes following it. Check the absolute end once.
    offset
        .checked_add(payload.len() as u64)
        .ok_or(Error::Corrupt)?;
    let start = HEADER + ENTRY * schema.fields.len();
    let mut at = offset + start as u64;
    let mut pages = Vec::with_capacity(schema.fields.len());
    for (field, entry) in schema
        .fields
        .iter()
        .zip(payload[HEADER..start].as_chunks::<ENTRY>().0)
    {
        let length = number(&entry[5..9]) as u64;
        // The in-memory checksum carries the four-byte column count followed
        // by the original MPG1 digest. This reconstructs the authenticated
        // header on a single-page read without fetching the directory again.
        let mut checksum = Vec::with_capacity(4 + blake3::OUT_LEN);
        checksum.extend_from_slice(&payload[8..HEADER]);
        checksum.extend_from_slice(&entry[9..]);
        pages.push(PageOffset {
            run,
            field: field.id,
            first_row,
            rows,
            block: Block {
                offset: at,
                length,
                checksum,
            },
        });
        at += length;
    }
    Ok(pages)
}

pub(in crate::engine) fn page_bytes<'a>(
    payload: &'a [u8],
    offset: u64,
    page: &PageOffset,
) -> Result<&'a [u8]> {
    let block = &page.block;
    let start = block.offset.checked_sub(offset).ok_or(Error::Corrupt)?;
    let end = block
        .offset
        .checked_add(block.length)
        .ok_or(Error::Corrupt)?;
    let start = usize::try_from(start).map_err(|_| Error::Corrupt)?;
    let end = usize::try_from(end - offset).map_err(|_| Error::Corrupt)?;
    payload.get(start..end).ok_or(Error::Corrupt)
}

pub(super) fn legacy(page: &PageOffset) -> bool {
    page.block.checksum.len() == 4 + blake3::OUT_LEN
}

pub(in crate::engine) fn gather(
    field: &Field,
    page: &PageOffset,
    bytes: &[u8],
    positions: &[usize],
) -> Result<Vec<Cell>> {
    if page.field != field.id || page.block.length != bytes.len() as u64 || bytes.len() > MAX_BYTES
    {
        return Err(Error::Corrupt);
    }
    let rows = page.rows.get() as usize;
    let kind = Kind::parse(field)?;
    let decoded;
    let bytes = if legacy(page) {
        let (columns, digest) = page
            .block
            .checksum
            .split_at_checked(4)
            .ok_or(Error::Corrupt)?;
        let columns = number(columns);
        check_shape(columns, rows).map_err(|_| Error::Corrupt)?;
        let header = header(rows, columns)?;
        let entry = descriptor(field.id, kind, bytes.len())?;
        if checksum(&header, &entry, bytes).as_bytes() != digest {
            return Err(Error::Corrupt);
        }
        bytes
    } else {
        decoded = super::grouped::selected(field, page, bytes)?;
        decoded.as_ref()
    };
    // describe already checked the complete page. Decode only selected
    // values, including just their two endpoints for variable-width fields.
    let (mask, data) = bytes
        .split_at_checked(rows.div_ceil(8))
        .ok_or(Error::Corrupt)?;
    let (fixed, variable) = data
        .split_at_checked(kind.fixed_bytes(rows))
        .ok_or(Error::Corrupt)?;
    positions
        .iter()
        .map(|&i| {
            if i >= rows {
                return Err(Error::Corrupt);
            }
            if !present(mask, i) {
                return if field.nullable {
                    Ok(Cell::Null)
                } else {
                    Err(Error::Corrupt)
                };
            }
            value(kind, fixed, variable, i)
        })
        .collect()
}

macro_rules! selected {
    ($($variant:ident $ty:ident $tag:literal,)+) => {
        fn value(kind: Kind, fixed: &[u8], variable: &[u8], i: usize) -> Result<Cell> {
            Ok(match kind {
                Kind::Bool => Cell::Bool(fixed[i] != 0),
                $(Kind::$variant => Cell::$variant($ty::from_le_bytes(
                    fixed.as_chunks::<{size_of::<$ty>()}>().0[i]
                )),)+
                Kind::Binary | Kind::Utf8 => {
                    let offsets = fixed.as_chunks::<8>().0;
                    let offset = |n: usize| usize::try_from(u64::from_le_bytes(offsets[n]))
                        .map_err(|_| Error::Corrupt);
                    let start = offset(i)?;
                    let end = offset(i + 1)?;
                    let bytes = variable.get(start..end).ok_or(Error::Corrupt)?;
                    if kind == Kind::Binary {
                        Cell::Binary(bytes.to_vec())
                    } else {
                        Cell::Utf8(str::from_utf8(bytes).map_err(|_| Error::Corrupt)?.to_owned())
                    }
                }
            })
        }
    };
}
numbers!(selected);
