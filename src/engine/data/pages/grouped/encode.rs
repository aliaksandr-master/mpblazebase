//! Split validated column fragments into independently encoded MPG2 pages.
use super::{Entry, Error, Head, Kind, MAX_BYTES, Record, Result, codec, digest};
use crate::{
    accelerators::LayoutHint,
    engine::data::{
        MAX_CELLS, codec_flags,
        pages::{self, Page},
    },
    schema::{Field, FieldId},
};
use std::{collections::HashMap, ops::Range};
use zerocopy::{
    IntoBytes,
    little_endian::{U32, U64},
};

#[cfg(test)]
#[path = "encode.tests.rs"]
mod tests;

enum Choice<'a> {
    Sparse,
    Adaptive(&'a [String]),
}

#[derive(Default)]
struct Layout<'a> {
    limits: Option<(usize, usize)>,
    choices: HashMap<FieldId, Choice<'a>>,
}

impl<'a> Layout<'a> {
    fn new(hints: &'a [LayoutHint], columns: usize) -> Result<Self> {
        let mut layout = Self::default();
        for hint in hints {
            let (field, choice) = match hint {
                LayoutHint::PageOffsetIndex => continue,
                LayoutHint::AdaptiveGranularity {
                    max_rows,
                    target_bytes,
                } if layout.limits.is_none() => {
                    layout.limits = Some((max_rows.get(), target_bytes.get()));
                    continue;
                }
                LayoutHint::SparseSerialization { field } => (*field, Choice::Sparse),
                LayoutHint::AdaptiveCodec { field, candidates } if !candidates.is_empty() => {
                    (*field, Choice::Adaptive(candidates))
                }
                _ => return Err(Error::Unsupported),
            };
            if layout.choices.len() >= columns || layout.choices.insert(field, choice).is_some() {
                return Err(Error::Unsupported);
            }
        }
        Ok(layout)
    }

    fn candidates(&mut self, field: &'a Field, kind: Kind) -> Result<&'a [String]> {
        let allowed = codec_flags(kind, &field.codecs)?;
        match self.choices.remove(&field.id) {
            None => Ok(&field.codecs),
            Some(Choice::Sparse) => {
                let name = field
                    .codecs
                    .iter()
                    .find(|c| *c == "sparse")
                    .ok_or(Error::Unsupported)?;
                Ok(std::slice::from_ref(name))
            }
            Some(Choice::Adaptive(names)) if codec_flags(kind, names)? & !allowed == 0 => Ok(names),
            Some(Choice::Adaptive(_)) => Err(Error::Unsupported),
        }
    }
}

struct Column<'a> {
    kind: Kind,
    mask: &'a [u8],
    offsets: &'a [U64],
    bytes: &'a [u8],
    candidates: &'a [String],
}

impl Column<'_> {
    fn variable_offset(&self, row: usize) -> Result<usize> {
        usize::try_from(self.offsets[row].get()).map_err(|_| Error::Corrupt)
    }

    fn size(&self, first: usize, end: usize) -> Result<usize> {
        let rows = end - first;
        let mut bytes = rows.div_ceil(8) + self.kind.fixed_bytes(rows);
        if !self.offsets.is_empty() {
            bytes += self.variable_offset(end)? - self.variable_offset(first)?;
        }
        Ok(bytes)
    }

    fn append(&self, out: &mut Vec<u8>, group: &Range<usize>) -> Result<(u8, usize)> {
        let start = out.len();
        append_mask(out, self.mask, group.start, group.len());
        if self.offsets.is_empty() {
            let width = self.kind.fixed_bytes(1);
            out.extend_from_slice(&self.bytes[group.start * width..group.end * width]);
        } else {
            let base = self.variable_offset(group.start)?;
            for offset in &self.offsets[group.start..=group.end] {
                out.extend_from_slice(&(offset.get() - base as u64).to_le_bytes());
            }
            out.extend_from_slice(&self.bytes[base..self.variable_offset(group.end)?]);
        }
        let decoded = out.len() - start;
        if self.candidates.is_empty() || self.candidates[0] == "raw" {
            return Ok((0, decoded));
        }
        let (tag, stored) = codec::encode(self.kind, group.len(), &out[start..], self.candidates)?;
        if let std::borrow::Cow::Owned(stored) = stored {
            out.truncate(start);
            out.extend_from_slice(&stored);
        }
        Ok((tag, decoded))
    }
}

fn append_mask(out: &mut Vec<u8>, mask: &[u8], first: usize, rows: usize) {
    let start = out.len();
    let mask = &mask[first / 8..];
    let shift = first % 8;
    let len = rows.div_ceil(8);
    if shift == 0 {
        out.extend_from_slice(&mask[..len]);
    } else {
        for (i, &low) in mask[..len].iter().enumerate() {
            let high = mask.get(i + 1).copied().unwrap_or(0);
            out.push((low >> shift) | (high << (8 - shift)));
        }
    }
    if !rows.is_multiple_of(8) {
        out[start + len - 1] &= (1 << (rows % 8)) - 1;
    }
}

// Admission bounds rows * columns by MAX_CELLS and variable data by MAX_BYTES.
// Evaluate each candidate end from its two offsets, never rescanning prior rows.
fn plan(
    columns: &[Column<'_>],
    rows: usize,
    limits: Option<(usize, usize)>,
) -> Result<(Vec<usize>, usize)> {
    let (cap, target) = limits.unwrap_or((rows, usize::MAX));
    let mut ends = Vec::new();
    let mut total = size_of::<Head>();
    let mut first = 0;
    while first < rows {
        let size = |end| {
            columns
                .iter()
                .map(|column| column.size(first, end))
                .sum::<Result<usize>>()
        };
        let last = first + cap.min(rows - first);
        // Byte counts are monotonic. Usually the entire row cap fits.
        let mut end = last;
        let mut bytes = size(last)?;
        if bytes > target && last > first + 1 {
            end = first + 1;
            bytes = size(end)?;
            let mut high = last;
            while end + 1 < high && bytes < target {
                let mid = usize::midpoint(end, high);
                let next = size(mid)?;
                if next <= target {
                    end = mid;
                    bytes = next;
                } else {
                    high = mid;
                }
            }
        }
        total += columns.len() * size_of::<Entry>() + bytes;
        if total > MAX_BYTES {
            return Err(Error::ContractMismatch);
        }
        ends.push(end);
        first = end;
    }
    Ok((ends, total))
}

fn count(value: usize) -> Result<U32> {
    u32::try_from(value)
        .map(U32::new)
        .map_err(|_| Error::ContractMismatch)
}

#[cfg(test)]
pub(super) fn pack(schema: &Record, raw: &[u8], hints: &[LayoutHint]) -> Result<Vec<u8>> {
    let input = pages::decode(schema, raw)?;
    write(schema, &[input.batch().data], input.count, raw.len(), hints)
}

pub(in crate::engine) fn write(
    schema: &Record,
    fragments: &[crate::accelerators::ColumnarBatch<'_>],
    rows: usize,
    size: usize,
    hints: &[LayoutHint],
) -> Result<Vec<u8>> {
    // Normalize masks and offsets once. Only final on-disk pages need a digest.
    let width = schema.fields.len();
    let mut layout = Layout::new(hints, width.min(MAX_CELLS))?;
    let mut input = Vec::with_capacity(size);
    let mut ends = Vec::with_capacity(width);
    for col in 0..width {
        pages::write_column(&mut input, fragments, rows, col)?;
        ends.push(input.len());
    }
    let mut columns = Vec::with_capacity(width);
    let mut start = 0;
    for (field, end) in schema.fields.iter().zip(ends) {
        let kind = Kind::parse(field)?;
        let candidates = layout.candidates(field, kind)?;
        let (mask, data) = input[start..end].split_at(rows.div_ceil(8));
        start = end;
        let page = pages::parse(kind, rows, data)?;
        let (offsets, bytes) = match page {
            Page::Fixed(bytes) => (&[][..], bytes),
            Page::Binary(offsets, bytes) => (offsets, bytes),
            Page::Utf8(offsets, text) => (offsets, text.as_bytes()),
        };
        columns.push(Column {
            kind,
            mask,
            offsets,
            bytes,
            candidates,
        });
    }
    if !layout.choices.is_empty() {
        return Err(Error::Unsupported);
    }

    let (ends, total) = plan(&columns, rows, layout.limits)?;
    let head = Head {
        magic: *b"MPG2",
        rows: count(rows)?,
        columns: count(columns.len())?,
        groups: count(ends.len())?,
    };
    let mut out = Vec::with_capacity(total);
    out.extend_from_slice(head.as_bytes());
    let mut at = out.len();
    out.resize(at + ends.len() * columns.len() * size_of::<Entry>(), 0);
    let mut first = 0;
    for end in ends {
        let group = first..end;
        for (column, field) in columns.iter().zip(&schema.fields) {
            let start = out.len();
            let (codec, decoded) = column.append(&mut out, &group)?;
            let mut entry = Entry {
                first: count(first)?,
                rows: count(group.len())?,
                field: U32::new(field.id),
                kind: column.kind as u8,
                codec,
                decoded: count(decoded)?,
                stored: count(out.len() - start)?,
                digest: [0; 32],
            };
            entry.digest = digest(&head, &entry, &out[start..]);
            out[at..at + size_of::<Entry>()].copy_from_slice(entry.as_bytes());
            at += size_of::<Entry>();
        }
        first = end;
    }
    Ok(out)
}
