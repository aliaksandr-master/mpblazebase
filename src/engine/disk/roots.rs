//! The MPC1 envelope separates the slot sequence from the logical commit
//! sequence. The frame hash chain always uses logical commits.
use zerocopy::{FromBytes, IntoBytes, little_endian::U64};

use super::{
    Error, FRAME_LIMIT, FRAME_OVERHEAD, File, Hash, Prefix, Result, Root, SLOT_BODY, SLOT_BYTES,
    STRIDE, Slot, read,
};
use crate::engine::{data::MAX_CELLS, metadata::Header};

pub(super) const BANK_BYTES: u64 = 128 * 1024 * 1024;
const SIGNATURE: u64 = 0b101;
const MAX_COMMIT: u64 = (1 << 40) - 1;
const ROW_MASK: u64 = (1 << 20) - 1;
const _: () = assert!(MAX_CELLS as u64 <= ROW_MASK);

#[derive(FromBytes, IntoBytes)]
#[repr(C)]
struct Envelope {
    generation: U64,
    end: U64,
    required: U64,
    header: Hash,
    hash: Hash,
    rows: U64,
    payload_bytes: U64,
    checksum: Hash,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Layout {
    pub(super) epoch: u64,
    pub(super) bank: Option<usize>,
    pub(super) checkpoint_rows: u64,
    pub(super) base_generation: u64,
}

impl Layout {
    pub(super) fn initial(header: &[u8]) -> Self {
        let compactable = Header::decode(header, true).is_ok_and(|h| h.compactable());
        Self {
            bank: compactable.then_some(0),
            ..Self::legacy(0)
        }
    }

    pub(super) fn legacy(epoch: u64) -> Self {
        Self {
            epoch,
            bank: None,
            checkpoint_rows: 0,
            base_generation: 0,
        }
    }

    pub(super) fn index(self) -> usize {
        usize::from(!self.epoch.is_multiple_of(2))
    }

    pub(super) fn start(self, initial: Prefix) -> Prefix {
        Prefix {
            end: initial.end + self.bank.unwrap_or(0) as u64 * BANK_BYTES,
            generation: self.base_generation,
            ..initial
        }
    }

    pub(super) fn append(self, initial: Prefix, next: Root) -> Result<Self> {
        if self.bank.is_some()
            && (next.prefix.generation > MAX_COMMIT
                || next.prefix.end > self.start(initial).end + BANK_BYTES)
        {
            return Err(Error::OutOfSpace);
        }
        Ok(Self {
            epoch: self.epoch.checked_add(1).ok_or(Error::OutOfSpace)?,
            ..self
        })
    }

    pub(super) fn diagnostic(self, root: Root) -> String {
        let generation = root.prefix.generation;
        match self.bank {
            Some(bank) => format!("generation={generation} epoch={} bank={bank}", self.epoch),
            None => format!("generation={generation}"),
        }
    }

    pub(super) fn slot(self, root: Root, header: Hash) -> [u8; SLOT_BYTES] {
        let required = self.bank.map_or(0, |bank| {
            SIGNATURE << 61
                | (bank as u64) << 60
                | self.checkpoint_rows << 40
                | root.prefix.generation
        });
        let record = Envelope {
            generation: self.epoch.into(),
            end: root.prefix.end.into(),
            required: required.into(),
            header,
            hash: root.prefix.hash,
            rows: root.rows.into(),
            payload_bytes: root.payload_bytes.into(),
            checksum: [0; 32],
        };
        let mut bytes: [u8; SLOT_BYTES] = zerocopy::transmute!(record);
        let checksum = blake3::hash(&bytes[..SLOT_BODY]);
        bytes[SLOT_BODY..].copy_from_slice(checksum.as_bytes());
        bytes
    }

    fn decode(record: &Envelope, initial: Prefix) -> Result<(Self, u64)> {
        let required = record.required.get();
        if required >> 61 != SIGNATURE {
            return Err(Error::Unsupported);
        }
        let epoch = record.generation.get();
        let generation = required & MAX_COMMIT;
        let checkpoint_rows = (required >> 40) & ROW_MASK;
        let bank = usize::from(required & (1 << 60) != 0);
        let start = initial.end + bank as u64 * BANK_BYTES;
        let active = record.end.get().checked_sub(start).ok_or(Error::Corrupt)?;
        let overhead = active
            .checked_sub(record.payload_bytes.get())
            .ok_or(Error::Corrupt)?;
        let frames = overhead / FRAME_OVERHEAD;
        let base_generation = generation.checked_sub(frames).ok_or(Error::Corrupt)?;
        if active > BANK_BYTES
            || !overhead.is_multiple_of(FRAME_OVERHEAD)
            || epoch < generation
            || checkpoint_rows > MAX_CELLS as u64
            || (checkpoint_rows == 0 && (epoch != generation || bank != 0 || base_generation != 0))
            || (checkpoint_rows != 0
                && (epoch == generation
                    || frames == 0
                    || record.rows.get() < checkpoint_rows + frames - 1
                    || (frames == 1 && record.rows.get() != checkpoint_rows)))
        {
            return Err(Error::Corrupt);
        }
        Ok((
            Self {
                epoch,
                bank: Some(bank),
                checkpoint_rows,
                base_generation,
            },
            generation,
        ))
    }

    // Adjacent epochs are either an append, a bank switch, or the second
    // publication of the exact same checkpoint.
    fn validate_pair(self, root: Root, slots: &[Slot; 2]) -> Result<()> {
        if let Slot::Valid(previous, old) = slots[1 - self.index()] {
            let compatible = if root.prefix.generation == previous.prefix.generation {
                self.checkpoint_rows == root.rows
                    && self.checkpoint_rows != 0
                    && (self.bank != old.bank || root == previous)
            } else {
                root.prefix.generation == previous.prefix.generation + 1
                    && self.bank == old.bank
                    && self.checkpoint_rows == old.checkpoint_rows
                    && self.base_generation == old.base_generation
            };
            if old.epoch.checked_add(1) != Some(self.epoch) || !compatible {
                return Err(Error::Corrupt);
            }
        }
        Ok(())
    }
}

impl Root {
    pub(super) fn newest(
        file: &impl File,
        initial: Prefix,
        size: u64,
        header: &[u8],
    ) -> Result<(Self, Layout, [Slot; 2])> {
        let compactable = Layout::initial(header).bank.is_some();
        let mut newest: Option<(Self, Layout, u64)> = None;
        let mut slots = [Slot::Empty; 2];
        for (index, status) in slots.iter_mut().enumerate() {
            let mut slot = [0; SLOT_BYTES];
            read(file, index as u64 * STRIDE, &mut slot)?;
            if slot[SLOT_BODY..] != *blake3::hash(&slot[..SLOT_BODY]).as_bytes() {
                if slot != [0; SLOT_BYTES] {
                    *status = Slot::Invalid;
                }
                continue;
            }
            let record: Envelope = zerocopy::transmute!(slot);
            let epoch = record.generation.get();
            let (layout, generation) = if compactable {
                Layout::decode(&record, initial)?
            } else {
                (Layout::legacy(epoch), epoch)
            };
            if layout.index() != index || record.header != initial.hash {
                return Err(Error::Corrupt);
            }
            let root = Self {
                prefix: Prefix {
                    generation,
                    end: record.end.get(),
                    hash: record.hash,
                },
                rows: record.rows.get(),
                payload_bytes: record.payload_bytes.get(),
            };
            if compactable {
                root.validate(layout.start(initial), size)?;
            }
            *status = Slot::Valid(root, layout);
            if newest
                .as_ref()
                .is_none_or(|&(_, last, _)| epoch > last.epoch)
            {
                newest = Some((root, layout, record.required.get()));
            }
        }
        let (root, layout, required) = newest.ok_or(Error::Corrupt)?;
        if compactable {
            layout.validate_pair(root, &slots)?;
        } else {
            // Only the freshest intact envelope sets legacy requirements.
            if required != 0 {
                return Err(Error::Unsupported);
            }
            root.validate(initial, size)?;
        }
        Ok((root, layout, slots))
    }

    fn validate(self, start: Prefix, size: u64) -> Result<()> {
        let frames = self.prefix.generation - start.generation;
        let expected = frames
            .checked_mul(FRAME_OVERHEAD)
            .and_then(|n| start.end.checked_add(n))
            .and_then(|n| n.checked_add(self.payload_bytes));
        if self.prefix.end > size
            || expected != Some(self.prefix.end)
            || !(frames..=frames.saturating_mul(FRAME_LIMIT)).contains(&self.payload_bytes)
            || !(frames..=frames.saturating_mul(MAX_CELLS as u64)).contains(&self.rows)
            || (frames == 0 && self.prefix.hash != start.hash)
        {
            return Err(Error::Corrupt);
        }
        Ok(())
    }
}
