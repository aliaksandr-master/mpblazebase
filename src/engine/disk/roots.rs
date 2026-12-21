//! The MPC1 envelope separates the slot sequence from the logical commit
//! sequence. The frame hash chain always uses logical commits.
use zerocopy::{FromBytes, IntoBytes, little_endian::U64};

use super::{
    EMPTY_CHECKPOINT, Error, FRAME_LIMIT, FRAME_OVERHEAD, File, Hash, Phase, Prefix, Result, Root,
    SLOT_BODY, SLOT_BYTES, STRIDE, Slot, read,
};
use crate::engine::{data::MAX_CELLS, metadata::Header};

pub(super) const BANK_BYTES: u64 = 128 * 1024 * 1024;
const SIGNATURE: u64 = 0b101;
const OPEN: u64 = 0b010;
const SEALING: u64 = 0b011;
const SEALED: u64 = 0b100;
const MAX_COMMIT: u64 = (1 << 40) - 1;
const ROW_MASK: u64 = (1 << 20) - 1;
const _: () = assert!(MAX_CELLS as u64 <= ROW_MASK);
const _: () = assert!((MAX_CELLS as u64) < EMPTY_CHECKPOINT);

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
    pub(super) phase: Option<Phase>,
    pub(super) epoch: u64,
    pub(super) bank: Option<usize>,
    pub(super) checkpoint_rows: u64,
    pub(super) base_generation: u64,
}

impl Layout {
    pub(super) fn initial(header: &[u8]) -> Self {
        let Ok(profile) = Header::decode(header, true) else {
            return Self::legacy(0);
        };
        Self {
            bank: profile.compactable().then_some(0),
            phase: profile.sealable().then_some(Phase::Open),
            ..Self::legacy(0)
        }
    }

    pub(super) fn legacy(epoch: u64) -> Self {
        Self {
            epoch,
            phase: None,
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
            let signature = match self.phase {
                None => SIGNATURE,
                Some(Phase::Open) => OPEN,
                Some(Phase::Sealing) => SEALING,
                Some(Phase::Sealed) => SEALED,
            };
            signature << 61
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

    fn decode(
        record: &Envelope,
        initial: Prefix,
        sealable: bool,
        ttl: bool,
    ) -> Result<(Self, u64)> {
        let required = record.required.get();
        let phase = match (sealable, required >> 61) {
            (false, SIGNATURE) => None,
            (true, OPEN) => Some(Phase::Open),
            (true, SEALING) => Some(Phase::Sealing),
            (true, SEALED) => Some(Phase::Sealed),
            _ => return Err(Error::Unsupported),
        };
        let epoch = record.generation.get();
        let generation = required & MAX_COMMIT;
        let checkpoint_rows = (required >> 40) & ROW_MASK;
        let empty = ttl && checkpoint_rows == EMPTY_CHECKPOINT;
        let visible = if empty { 0 } else { checkpoint_rows };
        let bank = usize::from(required & (1 << 60) != 0);
        let start = initial.end + bank as u64 * BANK_BYTES;
        let active = record.end.get().checked_sub(start).ok_or(Error::Corrupt)?;
        let overhead = active
            .checked_sub(record.payload_bytes.get())
            .ok_or(Error::Corrupt)?;
        let frames = overhead / FRAME_OVERHEAD;
        let base_generation = generation.checked_sub(frames).ok_or(Error::Corrupt)?;
        let extra = epoch.checked_sub(generation).ok_or(Error::Corrupt)?;
        let valid_phase = match phase {
            None | Some(Phase::Open) => checkpoint_rows != 0 || extra == 0,
            Some(Phase::Sealing) => extra > u64::from(checkpoint_rows != 0),
            Some(Phase::Sealed) => extra >= 3 && frames == u64::from(generation != 0),
        };
        if active > BANK_BYTES
            || !overhead.is_multiple_of(FRAME_OVERHEAD)
            || !valid_phase
            || (checkpoint_rows > MAX_CELLS as u64 && !empty)
            || (checkpoint_rows == 0
                && (bank != 0
                    || base_generation != 0
                    || (phase == Some(Phase::Sealed) && generation != 0)))
            || (checkpoint_rows != 0
                && ((!ttl && epoch == generation)
                    || frames == 0
                    || record.rows.get() < visible + frames - 1
                    || (frames == 1 && record.rows.get() != visible)))
        {
            return Err(Error::Corrupt);
        }
        Ok((
            Self {
                phase,
                epoch,
                bank: Some(bank),
                checkpoint_rows,
                base_generation,
            },
            generation,
        ))
    }

    // Closing freezes the current chain. Only the first sealed publication
    // can move it to the other bank. Empty partitions keep their initial root.
    fn follows(self, root: Root, old: Self, previous: Root, ttl: bool) -> bool {
        let same_generation = root.prefix.generation == previous.prefix.generation;
        match (old.phase, self.phase) {
            (Some(Phase::Open | Phase::Sealing), Some(Phase::Sealing))
            | (Some(Phase::Sealed), Some(Phase::Sealed)) => {
                root == previous
                    && self
                        == Self {
                            epoch: self.epoch,
                            phase: self.phase,
                            ..old
                        }
            }
            (Some(Phase::Sealing), Some(Phase::Sealed)) => {
                same_generation && (root.prefix.generation == 0 || self.bank != old.bank)
            }
            (None, None) | (Some(Phase::Open), Some(Phase::Open)) => {
                if same_generation {
                    (self.checkpoint_rows == root.rows
                        || (self.checkpoint_rows == EMPTY_CHECKPOINT && root.rows == 0))
                        && self.checkpoint_rows != 0
                        && (self.bank != old.bank || root == previous)
                } else {
                    root.prefix.generation == previous.prefix.generation + 1
                        && ((self.bank == old.bank
                            && self.checkpoint_rows == old.checkpoint_rows
                            && self.base_generation == old.base_generation)
                            || (ttl
                                && self.bank != old.bank
                                && self.checkpoint_rows != 0
                                && self.base_generation + 1 == root.prefix.generation
                                && (self.checkpoint_rows == root.rows
                                    || (self.checkpoint_rows == EMPTY_CHECKPOINT
                                        && root.rows == 0))))
                }
            }
            _ => false,
        }
    }

    fn validate_pair(self, root: Root, slots: &[Slot; 2], ttl: bool) -> Result<()> {
        if let Slot::Valid(previous, old) = slots[1 - self.index()]
            && (old.epoch.checked_add(1) != Some(self.epoch)
                || !self.follows(root, old, previous, ttl))
        {
            return Err(Error::Corrupt);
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
        let profile = Layout::initial(header);
        let compactable = profile.bank.is_some();
        let ttl = Header::decode(header, true).is_ok_and(|header| header.ttl());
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
                Layout::decode(&record, initial, profile.phase.is_some(), ttl)?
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
                root.validate_rows(
                    layout.start(initial),
                    size,
                    layout.checkpoint_rows == EMPTY_CHECKPOINT,
                )?;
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
            layout.validate_pair(root, &slots, ttl)?;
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
        self.validate_rows(start, size, false)
    }

    fn validate_rows(self, start: Prefix, size: u64, empty_checkpoint: bool) -> Result<()> {
        let frames = self.prefix.generation - start.generation;
        let expected = frames
            .checked_mul(FRAME_OVERHEAD)
            .and_then(|n| start.end.checked_add(n))
            .and_then(|n| n.checked_add(self.payload_bytes));
        if self.prefix.end > size
            || expected != Some(self.prefix.end)
            || !(frames..=frames.saturating_mul(FRAME_LIMIT)).contains(&self.payload_bytes)
            || !(frames.saturating_sub(u64::from(empty_checkpoint))
                ..=frames.saturating_mul(MAX_CELLS as u64))
                .contains(&self.rows)
            || (frames == 0 && self.prefix.hash != start.hash)
        {
            return Err(Error::Corrupt);
        }
        Ok(())
    }
}
