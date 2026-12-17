//! One positional mutation marker per physical row. The embedded MPG1 is
//! borrowed by the page reader, which verifies its directory and checksums.
//! Disk checksums the whole frame, including the little-endian prefix.

use super::{Row, data, expression::KeyDecoder};
use crate::{Error, Result, schema::Record};
use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned, little_endian::U32};

#[cfg(test)]
#[path = "delta.tests.rs"]
mod tests;

const MAGIC: [u8; 4] = *b"MPM1";
const PUT: u8 = 0;
const PATCH: u8 = 1;
const DELETE: u8 = 2;
const RANGE: u8 = 3;

#[derive(Debug, Clone, PartialEq)]
pub(super) enum Mark {
    Put,
    Patch(Vec<u32>),
    Delete,
    Range(Row),
}

#[derive(FromBytes, IntoBytes, KnownLayout, Immutable, Unaligned)]
#[repr(C)]
struct Head {
    magic: [u8; 4],
    rows: U32,
    span_or_columns: U32,
}

pub(super) const HEADER_BYTES: usize = size_of::<Head>();

// Removing each field also rejects a repeated id without a second set.
pub(super) fn patch_indices(schema: &Record, mask: &[u32]) -> Result<Vec<usize>> {
    if mask.is_empty() || mask.len() > schema.fields.len() {
        return Err(Error::ContractMismatch);
    }
    let mut fields = data::field_indices(schema);
    for id in schema.key_fields.iter().chain(&schema.revision_field) {
        fields.remove(id);
    }
    mask.iter()
        .map(|id| fields.remove(id).ok_or(Error::ContractMismatch))
        .collect()
}

fn count(value: usize) -> Result<U32> {
    u32::try_from(value)
        .map(U32::new)
        .map_err(|_| Error::Backpressure)
}

pub(super) fn encode(schema: &Record, rows: &[Row], marks: &[Mark]) -> Result<Vec<u8>> {
    if marks.len() != rows.len() {
        return Err(Error::ContractMismatch);
    }
    let size = data::encoded_size(schema, rows)?;
    let mut out = prefix(schema, marks, data::MAX_BYTES - size)?;
    out.reserve_exact(size);
    out.extend_from_slice(&data::encode_rows(schema, rows, size)?);
    Ok(out)
}

pub(super) fn prefix(schema: &Record, marks: &[Mark], limit: usize) -> Result<Vec<u8>> {
    let keys = KeyDecoder::new(schema)?;
    let minimum = HEADER_BYTES + marks.len();
    if minimum > limit {
        return Err(Error::Backpressure);
    }
    let mut out = Vec::with_capacity(minimum);
    out.resize(HEADER_BYTES, 0);
    for (i, mark) in marks.iter().enumerate() {
        // The variable record needs its length word and must leave room
        // for every remaining one-byte tag, including the current one.
        let pending = marks.len() - i + size_of::<U32>();
        match mark {
            Mark::Put => out.push(PUT),
            Mark::Delete => out.push(DELETE),
            Mark::Patch(ids) => {
                patch_indices(schema, ids)?;
                let bytes = size_of_val(ids.as_slice());
                data::pages::reserve(&mut out, pending + bytes, limit)?;
                out.push(PATCH);
                out.extend_from_slice(count(bytes)?.as_bytes());
                for id in ids {
                    out.extend_from_slice(&id.to_le_bytes());
                }
            }
            Mark::Range(end) => {
                let key = keys.encode(end)?;
                data::pages::reserve(&mut out, pending + key.len(), limit)?;
                out.push(RANGE);
                out.extend_from_slice(count(key.len())?.as_bytes());
                out.extend_from_slice(&key);
            }
        }
    }
    let head = Head {
        magic: MAGIC,
        rows: count(marks.len())?,
        span_or_columns: count(out.len() - HEADER_BYTES)?,
    };
    out[..HEADER_BYTES].copy_from_slice(head.as_bytes());
    Ok(out)
}

fn marker(keys: &KeyDecoder, schema: &Record, input: &mut &[u8]) -> Result<Mark> {
    let (&tag, rest) = input.split_first().ok_or(Error::Corrupt)?;
    *input = rest;
    match tag {
        PUT => return Ok(Mark::Put),
        DELETE => return Ok(Mark::Delete),
        RANGE | PATCH => {}
        _ => return Err(Error::Corrupt),
    }
    let (len, rest) = U32::ref_from_prefix(input).map_err(|_| Error::Corrupt)?;
    let (bytes, tail) = rest
        .split_at_checked(len.get() as usize)
        .ok_or(Error::Corrupt)?;
    *input = tail;
    if tag == RANGE {
        return keys
            .decode(bytes)
            .map(Mark::Range)
            .map_err(|_| Error::Corrupt);
    }
    let ids = <[U32]>::ref_from_bytes(bytes).map_err(|_| Error::Corrupt)?;
    if ids.len() > schema.fields.len() {
        return Err(Error::Corrupt);
    }
    let mask: Vec<_> = ids.iter().map(|id| id.get()).collect();
    patch_indices(schema, &mask).map_err(|_| Error::Corrupt)?;
    Ok(Mark::Patch(mask))
}

// The first 12 bytes of MPG1 and MPM1 share a row count. The last word
// is the column count in MPG1, and the marker span in MPM1.
pub(super) fn decode<'a>(schema: &Record, payload: &'a [u8]) -> Result<(&'a [u8], Vec<Mark>)> {
    let (head, rest) = Head::ref_from_prefix(payload).map_err(|_| Error::Corrupt)?;
    let rows = head.rows.get() as usize;
    let width = schema.fields.len();
    if payload.len() > data::MAX_BYTES || width == 0 || rows == 0 || rows > data::MAX_CELLS / width
    {
        return Err(Error::Corrupt);
    }
    let span = head.span_or_columns.get() as usize;
    if &head.magic == b"MPG1" && span == width {
        return Ok((payload, Vec::new()));
    }
    if head.magic != MAGIC || span < rows {
        return Err(Error::Corrupt);
    }
    let (mut input, pages) = rest.split_at_checked(span).ok_or(Error::Corrupt)?;
    let (group, _) = Head::ref_from_prefix(pages).map_err(|_| Error::Corrupt)?;
    if &group.magic != b"MPG1"
        || group.rows != head.rows
        || group.span_or_columns.get() as usize != width
    {
        return Err(Error::Corrupt);
    }
    let keys = KeyDecoder::new(schema).map_err(|_| Error::Corrupt)?;
    let mut marks = Vec::with_capacity(rows);
    for _ in 0..rows {
        marks.push(marker(&keys, schema, &mut input)?);
    }
    if !input.is_empty() {
        return Err(Error::Corrupt);
    }
    Ok((pages, marks))
}
