//! MPG2 codecs operate on a complete MPG1 bitmap and value stream. The
//! directory carries the tag and lengths, so no codec needs a size prefix.
use super::{Error, Kind, MAX_BYTES, Result, number};
use crate::engine::data::{DELTA_LZ4, DICTIONARY, LZ4, MAX_CELLS, SPARSE, codec_flags};
use lz4_flex::block;
use std::borrow::Cow;

mod dictionary;
pub(super) use dictionary::Dictionary;

#[cfg(test)]
#[path = "codec.tests.rs"]
mod tests;

const RAW: u8 = 0;

// Bound both operands before fixed_bytes multiplies. Variable pages also
// have a fixed-size offset table, followed by a variable payload.
fn check_length(kind: Kind, rows: usize, decoded: usize) -> Result<()> {
    if rows > MAX_CELLS || decoded > MAX_BYTES {
        return Err(Error::Corrupt);
    }
    let minimum = rows.div_ceil(8) + kind.fixed_bytes(rows);
    if decoded < minimum || decoded != minimum && !matches!(kind, Kind::Binary | Kind::Utf8) {
        return Err(Error::Corrupt);
    }
    Ok(())
}

pub(super) fn encode<'a>(
    kind: Kind,
    rows: usize,
    plain: &'a [u8],
    candidates: &[String],
) -> Result<(u8, Cow<'a, [u8]>)> {
    let flags = codec_flags(kind, candidates)?;
    check_length(kind, rows, plain.len())?;
    let mut tag = RAW;
    let mut best = Cow::Borrowed(plain);
    let mask = rows.div_ceil(8);
    // Each directory entry has the same size. On a tie keep the earlier
    // chain, starting with raw. The writer already owns the raw input.
    if flags & (1 << LZ4) != 0 {
        let bytes = block::compress(plain);
        if bytes.len() < best.len() {
            tag = LZ4;
            best = Cow::Owned(bytes);
        }
    }
    if flags & (1 << DELTA_LZ4) != 0 {
        let mut delta = plain.to_vec();
        let mut previous = 0;
        for word in delta[mask..].as_chunks_mut::<8>().0 {
            let value = u64::from_le_bytes(*word);
            *word = value.wrapping_sub(previous).to_le_bytes();
            previous = value;
        }
        let bytes = block::compress(&delta);
        if bytes.len() < best.len() {
            tag = DELTA_LZ4;
            best = Cow::Owned(bytes);
        }
    }
    if flags & (1 << SPARSE) != 0
        && let Some(bytes) = sparse(plain, mask, kind.fixed_bytes(1), best.len())
    {
        tag = SPARSE;
        best = Cow::Owned(bytes);
    }
    if flags & (1 << DICTIONARY) != 0
        && let Some(bytes) = dictionary::encode(plain, mask, best.len())
    {
        return Ok((DICTIONARY, Cow::Owned(bytes)));
    }
    Ok((tag, best))
}

// Zero bits are implicit. Each exception is its zero-based u32 position
// and the original fixed-width bytes. Count only until sparse loses.
fn sparse(plain: &[u8], mask: usize, width: usize, budget: usize) -> Option<Vec<u8>> {
    if mask >= budget {
        return None;
    }
    let exceptions = (0_u32..)
        .zip(plain[mask..].chunks_exact(width))
        .filter(|(_, value)| value.iter().any(|&b| b != 0));
    let stride = 4 + width;
    let limit = (budget - mask).div_ceil(stride);
    let count = exceptions.clone().take(limit).count();
    if count == limit {
        return None;
    }
    let mut stored = Vec::with_capacity(mask + count * stride);
    stored.extend_from_slice(&plain[..mask]);
    for (position, value) in exceptions {
        stored.extend_from_slice(&position.to_le_bytes());
        stored.extend_from_slice(value);
    }
    Some(stored)
}

pub(super) fn decode<'a>(
    kind: Kind,
    rows: usize,
    tag: u8,
    stored: &'a [u8],
    decoded: usize,
    allowed: &[String],
) -> Result<Cow<'a, [u8]>> {
    if tag == DICTIONARY {
        return Ok(Cow::Owned(
            Dictionary::read(kind, rows, stored, decoded, allowed)?.expand(),
        ));
    }
    let flags = codec_flags(kind, allowed)?;
    check_length(kind, rows, decoded)?;
    if tag == RAW {
        if stored.len() != decoded {
            return Err(Error::Corrupt);
        }
        return Ok(Cow::Borrowed(stored));
    }
    if !matches!(tag, LZ4 | DELTA_LZ4 | SPARSE) || flags & (1 << tag) == 0 {
        return Err(Error::Unsupported);
    }
    if stored.is_empty() || stored.len() >= decoded {
        return Err(Error::Corrupt);
    }
    let mask = rows.div_ceil(8);
    if tag == SPARSE {
        return expand_sparse(stored, mask, rows, kind.fixed_bytes(1), decoded).map(Cow::Owned);
    }
    let mut plain = vec![0; decoded];
    if block::decompress_into(stored, &mut plain).map_err(|_| Error::Corrupt)? != decoded {
        return Err(Error::Corrupt);
    }
    if tag == DELTA_LZ4 {
        let mut value = 0_u64;
        for word in plain[mask..].as_chunks_mut::<8>().0 {
            value = value.wrapping_add(u64::from_le_bytes(*word));
            *word = value.to_le_bytes();
        }
    }
    Ok(Cow::Owned(plain))
}

fn expand_sparse(
    stored: &[u8],
    mask: usize,
    rows: usize,
    width: usize,
    decoded: usize,
) -> Result<Vec<u8>> {
    let (bitmap, data) = stored.split_at_checked(mask).ok_or(Error::Corrupt)?;
    let records = data.chunks_exact(4 + width);
    if !records.remainder().is_empty() {
        return Err(Error::Corrupt);
    }
    // Validate the entire exception list before allocating the dense page.
    let mut minimum = 0;
    for record in records.clone() {
        let index = number(record);
        if index < minimum || index >= rows || record[4..].iter().all(|&b| b == 0) {
            return Err(Error::Corrupt);
        }
        minimum = index + 1;
    }
    let mut plain = vec![0; decoded];
    plain[..mask].copy_from_slice(bitmap);
    for record in records {
        let start = mask + number(record) * width;
        plain[start..start + width].copy_from_slice(&record[4..]);
    }
    Ok(plain)
}
