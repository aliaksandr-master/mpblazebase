//! MPD1: validity, little-endian u16 count, first-seen u64 words, byte codes.
//! Nulls always carry code zero and never introduce a dictionary entry.
use super::{DICTIONARY, Error, Kind, Result, check_length, codec_flags};
use crate::engine::data::{all_present, present};
use std::collections::HashMap;

const LIMIT: usize = u8::MAX as usize + 1;

pub(super) fn encode(plain: &[u8], mask: usize, budget: usize) -> Option<Vec<u8>> {
    let (bitmap, bytes) = plain.split_at(mask);
    let words = bytes.as_chunks::<8>().0;
    let fixed = mask + 2 + words.len();
    if fixed + 8 >= budget {
        return None;
    }
    let mut lookup = HashMap::new();
    let mut codes = Vec::with_capacity(words.len());
    let mut stored = Vec::with_capacity(fixed);
    stored.extend_from_slice(bitmap);
    stored.extend_from_slice(&[0; 2]);
    for (i, &word) in words.iter().enumerate() {
        if !present(bitmap, i) {
            codes.push(0);
            continue;
        }
        let next = lookup.len();
        let code = match lookup.entry(word) {
            std::collections::hash_map::Entry::Occupied(entry) => *entry.get(),
            std::collections::hash_map::Entry::Vacant(entry) => {
                let code = u8::try_from(next).ok()?;
                if fixed + (next + 1) * 8 >= budget {
                    return None;
                }
                stored.extend_from_slice(&word);
                entry.insert(code);
                code
            }
        };
        codes.push(code);
    }
    if lookup.is_empty() {
        return None;
    }
    let count = u16::try_from(lookup.len()).ok()?;
    stored[mask..mask + 2].copy_from_slice(&count.to_le_bytes());
    stored.extend_from_slice(&codes);
    Some(stored)
}

pub(in crate::engine::data::pages) struct Dictionary<'a> {
    bitmap: &'a [u8],
    entries: &'a [[u8; 8]],
    codes: &'a [u8],
}

impl<'a> Dictionary<'a> {
    pub(in crate::engine::data::pages) fn read(
        kind: Kind,
        rows: usize,
        stored: &'a [u8],
        decoded: usize,
        allowed: &[String],
    ) -> Result<Self> {
        if codec_flags(kind, allowed)? & (1 << DICTIONARY) == 0 {
            return Err(Error::Unsupported);
        }
        check_length(kind, rows, decoded)?;
        let (bitmap, body) = stored
            .split_at_checked(rows.div_ceil(8))
            .ok_or(Error::Corrupt)?;
        let (count, body) = body.split_first_chunk::<2>().ok_or(Error::Corrupt)?;
        let count = usize::from(u16::from_le_bytes(*count));
        if !(1..=LIMIT).contains(&count)
            || body.len() != 8 * count + rows
            || stored.len() >= decoded
            || (rows..bitmap.len() * 8).any(|i| present(bitmap, i))
        {
            return Err(Error::Corrupt);
        }
        let (table, codes) = body.split_at(8 * count);
        let entries = table.as_chunks::<8>().0;
        // Check uniqueness with fixed stack scratch, leaving the code order intact.
        let mut scratch = [[0; 8]; LIMIT];
        let sorted = &mut scratch[..count];
        sorted.copy_from_slice(entries);
        sorted.sort_unstable();
        if sorted.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(Error::Corrupt);
        }
        let mut seen = 0;
        for (i, &code) in codes.iter().enumerate() {
            let code = usize::from(code);
            if !present(bitmap, i) {
                if code != 0 {
                    return Err(Error::Corrupt);
                }
            } else if code > seen || code >= count {
                return Err(Error::Corrupt);
            } else if code == seen {
                seen += 1;
            }
        }
        if seen != count {
            return Err(Error::Corrupt);
        }
        Ok(Self {
            bitmap,
            entries,
            codes,
        })
    }

    pub(super) fn expand(&self) -> Vec<u8> {
        let mut plain = Vec::with_capacity(self.bitmap.len() + self.codes.len() * 8);
        plain.extend_from_slice(self.bitmap);
        for (i, &code) in self.codes.iter().enumerate() {
            let word = if present(self.bitmap, i) {
                &self.entries[usize::from(code)]
            } else {
                &[0; 8]
            };
            plain.extend_from_slice(word);
        }
        plain
    }

    pub(in crate::engine::data::pages) fn matching(
        &self,
        nullable: bool,
        positions: &[usize],
        literal: u64,
    ) -> Result<Vec<bool>> {
        if !nullable && !all_present(self.bitmap, self.codes.len()) {
            return Err(Error::Corrupt);
        }
        let value = literal.to_le_bytes();
        let target = self.entries.iter().position(|word| *word == value);
        positions
            .iter()
            .map(|&i| {
                let &code = self.codes.get(i).ok_or(Error::Corrupt)?;
                Ok(Some(usize::from(code)) == target && present(self.bitmap, i))
            })
            .collect()
    }
}
