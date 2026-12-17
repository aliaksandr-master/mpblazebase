//! MPG2 stores one directory followed by blocks, both in group-major order.
//! All row numbers are relative to the enclosing atomic submission.
use super::{Error, Kind, MAX_BYTES, Record, Result, check_shape, codec};
use crate::{accelerators::PageOffset, layout::Block, schema::Field};
use std::borrow::Cow;
use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned, little_endian::U32};

mod encode;
#[cfg(test)]
use encode::pack;
pub(in crate::engine) use encode::write;

#[derive(FromBytes, IntoBytes, KnownLayout, Immutable, Unaligned)]
#[repr(C)]
struct Head {
    magic: [u8; 4],
    rows: U32,
    columns: U32,
    groups: U32,
}

#[derive(FromBytes, IntoBytes, KnownLayout, Immutable, Unaligned)]
#[repr(C)]
struct Entry {
    first: U32,
    rows: U32,
    field: U32,
    kind: u8,
    codec: u8,
    decoded: U32,
    stored: U32,
    digest: [u8; 32],
}

const _: () = assert!(size_of::<Head>() == 16 && size_of::<Entry>() == 54);

fn digest(head: &Head, entry: &Entry, bytes: &[u8]) -> [u8; 32] {
    *blake3::Hasher::new()
        .update(head.as_bytes())
        .update(&entry.as_bytes()[..22])
        .update(bytes)
        .finalize()
        .as_bytes()
}

impl Entry {
    fn verify(&self, head: &Head, field: &Field, bytes: &[u8]) -> Result<Kind> {
        let kind = Kind::parse(field)?;
        if self.field.get() != field.id
            || self.kind != kind as u8
            || self.stored.get() as usize != bytes.len()
            || digest(head, self, bytes) != self.digest
        {
            return Err(Error::Corrupt);
        }
        Ok(kind)
    }

    fn open<'a>(&self, head: &Head, field: &Field, bytes: &'a [u8]) -> Result<Cow<'a, [u8]>> {
        codec::decode(
            self.verify(head, field, bytes)?,
            self.rows.get() as usize,
            self.codec,
            bytes,
            self.decoded.get() as usize,
            &field.codecs,
        )
    }
}

struct Directory<'a> {
    head: &'a Head,
    entries: &'a [Entry],
    payload: &'a [u8],
    starts: Vec<usize>,
    size: usize,
}

impl<'a> Directory<'a> {
    fn read(schema: &Record, payload: &'a [u8]) -> Result<Self> {
        let (head, rest) = Head::ref_from_prefix(payload).map_err(|_| Error::Corrupt)?;
        let rows = head.rows.get() as usize;
        let width = schema.fields.len();
        check_shape(width, rows).map_err(|_| Error::Corrupt)?;
        let groups = head.groups.get() as usize;
        if payload.len() > MAX_BYTES
            || head.magic != *b"MPG2"
            || head.columns.get() as usize != width
            || !(1..=rows).contains(&groups)
        {
            return Err(Error::Corrupt);
        }
        let (entries, body) = <[Entry]>::ref_from_prefix_with_elems(rest, groups * width)
            .map_err(|_| Error::Corrupt)?;
        let mut starts = Vec::with_capacity(entries.len() + 1);
        let mut at = payload.len() - body.len();
        let mut budget = MAX_BYTES - at;
        let mut first = 0;
        // Bound both the physical frame and its equivalent flat representation.
        let mut size = MAX_BYTES - super::budget(schema, rows).map_err(|_| Error::Corrupt)?;
        for group in entries.chunks_exact(width) {
            let count = group[0].rows.get() as usize;
            if count == 0 || count > rows - first {
                return Err(Error::Corrupt);
            }
            for (entry, field) in group.iter().zip(&schema.fields) {
                if entry.first.get() as usize != first || entry.rows.get() as usize != count {
                    return Err(Error::Corrupt);
                }
                let kind = Kind::parse(field)?;
                budget = budget
                    .checked_sub(entry.decoded.get() as usize)
                    .ok_or(Error::Corrupt)?;
                let fixed = kind.fixed_bytes(count) + count.div_ceil(8);
                let extra = (entry.decoded.get() as usize)
                    .checked_sub(fixed)
                    .ok_or(Error::Corrupt)?;
                if extra > MAX_BYTES - size
                    || (extra != 0 && !matches!(kind, Kind::Binary | Kind::Utf8))
                {
                    return Err(Error::Corrupt);
                }
                size += extra;
                starts.push(at);
                let length = entry.stored.get() as usize;
                if length > payload.len() - at {
                    return Err(Error::Corrupt);
                }
                at += length;
            }
            first += count;
        }
        if first != rows || at != payload.len() {
            return Err(Error::Corrupt);
        }
        starts.push(at);
        Ok(Self {
            head,
            entries,
            payload,
            starts,
            size,
        })
    }

    fn page(&self, field: &Field, i: usize) -> Result<Cow<'_, [u8]>> {
        let entry = &self.entries[i];
        let bytes = &self.payload[self.starts[i]..self.starts[i + 1]];
        let plain = entry.open(self.head, field, bytes)?;
        let count = entry.rows.get() as usize;
        let (mask, data) = plain
            .split_at_checked(count.div_ceil(8))
            .ok_or(Error::Corrupt)?;
        if !field.nullable && !super::all_present(mask, count) {
            return Err(Error::Corrupt);
        }
        super::parse(Kind::parse(field)?, count, data)?;
        Ok(plain)
    }
}

// Fixed-width scans can append directly to their final typed columns.
pub(in crate::engine::data) fn visit_fixed(
    schema: &Record,
    payload: &[u8],
    mut append: impl FnMut(usize, usize, usize, &[u8], &[u8]) -> Result<()>,
) -> Result<usize> {
    let dir = Directory::read(schema, payload)?;
    for (i, entry) in dir.entries.iter().enumerate() {
        let col = i % schema.fields.len();
        let plain = dir.page(&schema.fields[col], i)?;
        let rows = entry.rows.get() as usize;
        let (mask, values) = plain.split_at(rows.div_ceil(8));
        append(col, entry.first.get() as usize, rows, mask, values)?;
    }
    Ok(dir.head.rows.get() as usize)
}

// Borrow the original bytes for legacy files. For MPG2, reassemble each
// column directly into the final buffer, including just one offset table.
pub(in crate::engine) fn flat<'a>(schema: &Record, payload: &'a [u8]) -> Result<Cow<'a, [u8]>> {
    if !crate::engine::metadata::grouped(schema) {
        return Ok(Cow::Borrowed(payload));
    }
    let dir = Directory::read(schema, payload)?;
    let rows = dir.head.rows.get() as usize;
    let width = schema.fields.len();
    let mut out = Vec::with_capacity(dir.size);
    out.extend_from_slice(&super::header(rows, width)?);
    out.resize(super::HEADER + width * super::ENTRY, 0);
    for (col, field) in schema.fields.iter().enumerate() {
        let start = out.len();
        let kind = Kind::parse(field)?;
        let base = start + rows.div_ceil(8);
        out.resize(base, 0);
        let variable = matches!(kind, Kind::Binary | Kind::Utf8);
        let end = base + kind.fixed_bytes(rows);
        if variable {
            out.resize(end, 0);
        }
        for i in (col..dir.entries.len()).step_by(width) {
            let entry = &dir.entries[i];
            let first = entry.first.get() as usize;
            let count = entry.rows.get() as usize;
            let plain = dir.page(field, i)?;
            let (mask, data) = plain.split_at(count.div_ceil(8));
            super::merge_mask(&mut out[start..base], first, Some(mask), count);
            if variable {
                let (offsets, values) = data.split_at(kind.fixed_bytes(count));
                let prior = (out.len() - end) as u64;
                for (to, from) in out[base + (first + 1) * 8..end]
                    .as_chunks_mut::<8>()
                    .0
                    .iter_mut()
                    .zip(offsets[8..].as_chunks::<8>().0)
                {
                    *to = (prior + u64::from_le_bytes(*from)).to_le_bytes();
                }
                out.extend_from_slice(values);
            } else {
                out.extend_from_slice(data);
            }
        }
        let (prefix, page) = out.split_at_mut(start);
        let (head, table) = prefix.split_at_mut(super::HEADER);
        let slot = &mut table[col * super::ENTRY..][..super::ENTRY];
        slot[..9].copy_from_slice(&super::descriptor(field.id, kind, page.len())?);
        let hash = super::checksum(head, &slot[..9], page);
        slot[9..].copy_from_slice(hash.as_bytes());
    }
    debug_assert_eq!(out.len(), dir.size);
    Ok(Cow::Owned(out))
}

pub(super) fn describe(
    schema: &Record,
    payload: &[u8],
    offset: u64,
    run: u64,
    first_row: u64,
) -> Result<Vec<PageOffset>> {
    let dir = Directory::read(schema, payload)?;
    offset
        .checked_add(payload.len() as u64)
        .ok_or(Error::Corrupt)?;
    first_row
        .checked_add(u64::from(dir.head.rows.get()))
        .ok_or(Error::Corrupt)?;
    let mut result = Vec::with_capacity(dir.entries.len());
    for (i, entry) in dir.entries.iter().enumerate() {
        dir.page(&schema.fields[i % schema.fields.len()], i)?;
        let checksum = [dir.head.as_bytes(), entry.as_bytes()].concat();
        result.push(PageOffset {
            run,
            field: entry.field.get(),
            first_row: first_row + u64::from(entry.first.get()),
            rows: entry.rows.get().try_into().map_err(|_| Error::Corrupt)?,
            block: Block {
                offset: offset + dir.starts[i] as u64,
                length: u64::from(entry.stored.get()),
                checksum,
            },
        });
    }
    Ok(result)
}

// Only the private catalog created above can supply a cached descriptor.
fn cached(page: &PageOffset) -> Result<(&Head, &Entry)> {
    let (head, rest) = Head::ref_from_prefix(&page.block.checksum).map_err(|_| Error::Corrupt)?;
    let entry = Entry::ref_from_bytes(rest).map_err(|_| Error::Corrupt)?;
    if entry.rows.get() != page.rows.get()
        || entry.field.get() != page.field
        || u64::from(entry.stored.get()) != page.block.length
    {
        return Err(Error::Corrupt);
    }
    Ok((head, entry))
}

pub(super) fn selected<'a>(
    field: &Field,
    page: &PageOffset,
    bytes: &'a [u8],
) -> Result<Cow<'a, [u8]>> {
    let (head, entry) = cached(page)?;
    entry.open(head, field, bytes)
}

// None delegates validation and comparison to the ordinary gather path.
pub(in crate::engine) fn dictionary_eq(
    field: &Field,
    page: &PageOffset,
    bytes: &[u8],
    positions: &[usize],
    literal: u64,
) -> Result<Option<Vec<bool>>> {
    if super::index::legacy(page) {
        return Ok(None);
    }
    let (head, entry) = cached(page)?;
    if entry.codec != crate::engine::data::DICTIONARY {
        return Ok(None);
    }
    let dictionary = codec::Dictionary::read(
        entry.verify(head, field, bytes)?,
        page.rows.get() as usize,
        bytes,
        entry.decoded.get() as usize,
        &field.codecs,
    )?;
    dictionary
        .matching(field.nullable, positions, literal)
        .map(Some)
}

#[derive(Default)]
pub(in crate::engine) struct Stats {
    groups: usize,
    smallest: usize,
    largest: usize,
    pages: [usize; 5],
    stored: u32,
    decoded: u32,
}

impl Stats {
    pub(in crate::engine) fn check(&mut self, schema: &Record, payload: &[u8]) -> Result<usize> {
        let dir = Directory::read(schema, payload)?;
        let width = schema.fields.len();
        for (i, entry) in dir.entries.iter().enumerate() {
            dir.page(&schema.fields[i % width], i)?;
            if i.is_multiple_of(width) {
                let rows = entry.rows.get() as usize;
                self.smallest = if self.groups == 0 {
                    rows
                } else {
                    self.smallest.min(rows)
                };
                self.largest = self.largest.max(rows);
                self.groups += 1;
            }
            self.pages[usize::from(entry.codec)] += 1;
            self.stored = self
                .stored
                .checked_add(entry.stored.get())
                .ok_or(Error::Corrupt)?;
            self.decoded = self
                .decoded
                .checked_add(entry.decoded.get())
                .ok_or(Error::Corrupt)?;
        }
        Ok(dir.head.rows.get() as usize)
    }

    pub(in crate::engine) fn report(&self, schema: &Record) -> String {
        let [raw, lz4, delta, sparse, count] = self.pages;
        let dictionary = if crate::engine::metadata::dictionary(schema) {
            format!(" dictionary={count}")
        } else {
            String::new()
        };
        let ratio = if self.stored == 0 {
            1.0
        } else {
            f64::from(self.decoded) / f64::from(self.stored)
        };
        format!(
            "groups={} min_rows={} max_rows={} raw={raw} lz4={lz4} delta-lz4={delta} sparse={sparse}{dictionary} stored_bytes={} decoded_bytes={} ratio={ratio:.3}",
            self.groups, self.smallest, self.largest, self.stored, self.decoded
        )
    }
}
#[cfg(test)]
#[path = "grouped.tests.rs"]
mod tests;
