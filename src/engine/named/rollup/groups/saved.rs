//! Fixed-width group records. Ledger IDs follow first appearance, while
//! records follow key order so duplicate keys are detectable even when dirty.
use super::{Groups, Key, Measure, States, initial};
use crate::{
    Error, Result,
    aggregate::Finalize,
    engine::{Cell, disk::saved::LIMIT},
};
use std::collections::BTreeSet;
use zerocopy::{
    FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
    little_endian::{U16, U32, U64},
};

#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned, PartialEq)]
#[repr(C)]
struct Header {
    magic: [u8; 4],
    groups: U32,
    dimensions: u8,
    reductions: u8,
    unsigned: U16,
    version: U64,
}

impl Groups {
    pub(in crate::engine::named) fn track(&mut self, row: &[Cell], ordinal: u64) -> Result<u32> {
        self.push(row, ordinal)?;
        if let Some(&id) = self.ids.get(&self.key) {
            return Ok(id);
        }
        let id = u32::try_from(self.ids.len()).map_err(|_| Error::Backpressure)?;
        self.ids.insert(self.key.clone(), id);
        Ok(id)
    }

    fn layout(&self, count: usize) -> Result<(Header, usize)> {
        if self.dimensions.is_empty() || self.dimensions.len() > u16::BITS as usize {
            return Err(Error::Unsupported);
        }
        if count > self.limit {
            return Err(Error::Backpressure);
        }
        let unsigned = self
            .dimensions
            .iter()
            .rev()
            .fold(0_u16, |mask, d| (mask << 1) | u16::from(d.unsigned));
        let header = Header {
            magic: *b"MGR1",
            groups: U32::new(u32::try_from(count).map_err(|_| Error::Backpressure)?),
            dimensions: u8::try_from(self.dimensions.len()).map_err(|_| Error::Unsupported)?,
            reductions: u8::try_from(self.reductions.len()).map_err(|_| Error::Unsupported)?,
            unsigned: unsigned.into(),
            version: Measure::VERSION.into(),
        };
        // Groups::new bounds count * bytes_per_group and the number of keys.
        let width =
            size_of::<U32>() + self.dimensions.len() * size_of::<U64>() + self.bytes_per_group;
        let len = size_of::<Header>() + count * width;
        if len > LIMIT {
            return Err(Error::Backpressure);
        }
        Ok((header, len))
    }

    pub(in crate::engine::named) fn export(mut self) -> Result<Vec<u8>> {
        self.flush()?;
        if self.ids.len() != self.totals.len() {
            return Err(Error::ContractMismatch);
        }
        let (header, len) = self.layout(self.totals.len())?;
        let mut bytes = Vec::with_capacity(len);
        bytes.extend_from_slice(header.as_bytes());
        // Every tracked key is inserted by push() and flush() never drops
        // a distinct key, so the two ordered maps have identical key sets.
        for ((key, states), (_, id)) in self.totals.into_iter().zip(self.ids) {
            bytes.extend_from_slice(&id.to_le_bytes());
            for (dimension, part) in self.dimensions.iter().zip(key) {
                let raw = match part {
                    Key::Signed(value) if !dimension.unsigned => value.to_le_bytes(),
                    Key::Unsigned(value) if dimension.unsigned => value.to_le_bytes(),
                    _ => return Err(Error::ContractMismatch),
                };
                bytes.extend_from_slice(&raw);
            }
            for (reduction, state) in self.reductions.iter().zip(states) {
                reduction.measure.finalize(&state)?;
                bytes.extend_from_slice(&state.bytes);
            }
        }
        Ok(bytes)
    }

    pub(in crate::engine::named) fn restore(
        &mut self,
        bytes: &[u8],
        dirty: &BTreeSet<u32>,
    ) -> Result<usize> {
        if !self.pending.is_empty() || !self.totals.is_empty() {
            return Err(Error::Conflict);
        }
        let (header, mut input) = Header::ref_from_prefix(bytes).map_err(|_| Error::Corrupt)?;
        let count = header.groups.get() as usize;
        let (expected, len) = self.layout(count)?;
        if *header != expected {
            return Err(Error::ContractMismatch);
        }
        if bytes.len() != len || dirty.last().is_some_and(|&id| id as usize >= count) {
            return Err(Error::Corrupt);
        }

        let mut seen = vec![false; count];
        let mut totals = States::new();
        let mut previous = Vec::new();
        for _ in 0..count {
            let (id, rest) = U32::ref_from_prefix(input).map_err(|_| Error::Corrupt)?;
            input = rest;
            let slot = seen.get_mut(id.get() as usize).ok_or(Error::Corrupt)?;
            if std::mem::replace(slot, true) {
                return Err(Error::Corrupt);
            }
            let mut key = Vec::with_capacity(self.dimensions.len());
            for dimension in &self.dimensions {
                let (raw, rest) = U64::ref_from_prefix(input).map_err(|_| Error::Corrupt)?;
                input = rest;
                key.push(if dimension.unsigned {
                    Key::Unsigned(raw.get())
                } else {
                    let value = raw.get().cast_signed();
                    if dimension.interval.is_some_and(|width| value % width != 0) {
                        return Err(Error::Corrupt);
                    }
                    Key::Signed(value)
                });
            }
            if key <= previous {
                return Err(Error::Corrupt);
            }
            previous.clone_from(&key);
            let mut states = initial(&self.reductions);
            for (reduction, state) in self.reductions.iter().zip(&mut states) {
                let raw = input.split_off(..state.bytes.len()).ok_or(Error::Corrupt)?;
                state.bytes.copy_from_slice(raw);
                reduction.measure.finalize(state)?;
            }
            if !dirty.contains(&id.get()) {
                totals.insert(key, states);
            }
        }
        self.totals = totals;
        Ok(self.totals.len())
    }
}

#[cfg(test)]
#[path = "saved.tests.rs"]
mod tests;
