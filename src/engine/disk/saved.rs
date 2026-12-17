//! MPA1 occupies the optional tail shared with MPP1, outside both banks.
//! Neither root refers to a slot. The sealed root gates seal-only publication.
use super::{Backend, Disk, Error, Hash, Phase, Result, read, roots::BANK_BYTES};
use zerocopy::{
    FromBytes, Immutable, IntoBytes,
    little_endian::{U32, U64},
};

#[cfg(test)]
#[path = "saved.tests.rs"]
mod tests;

const MAGIC: [u8; 4] = *b"MPA1";
const VERSION: u32 = 1;
const SLOT_BYTES: usize = 32 * 1024 * 1024;
const HEADER_BYTES: usize = size_of::<Header>();
const BODY: usize = HEADER_BYTES - size_of::<Hash>();
pub(in crate::engine) const LIMIT: usize = SLOT_BYTES - HEADER_BYTES;

pub(in crate::engine) struct Record {
    pub(in crate::engine) key: Hash,
    pub(in crate::engine) through: u64,
    pub(in crate::engine) digest: Hash,
    pub(in crate::engine) payload: Vec<u8>,
    pub(in crate::engine) written: usize,
    pub(in crate::engine) seal: bool,
}

#[repr(C)]
#[derive(FromBytes, IntoBytes, Immutable, Copy, Clone)]
struct Header {
    magic: [u8; 4],
    version: U32,
    descriptor_hash: Hash,
    serial: U64,
    through: U64,
    key: Hash,
    seal: U64,
    length: U64,
    // Keep ownership of the previous larger extent across shorter writes.
    // Truncating the first slot would destroy the second one.
    extent: U64,
    digest: Hash,
}

impl Header {
    fn checksum(&self, payload: &[u8]) -> Hash {
        blake3::Hasher::new()
            .update(&self.as_bytes()[..BODY])
            .update(payload)
            .finalize()
            .into()
    }

    fn record(self, payload: Vec<u8>, written: usize) -> Record {
        Record {
            key: self.key,
            through: self.through.get(),
            digest: self.digest,
            payload,
            written,
            seal: self.seal.get() == 1,
        }
    }
}

#[derive(Clone, Copy)]
struct Slot {
    index: usize,
    header: Header,
    available: u64,
}

#[derive(Default)]
struct Tail {
    slots: [Option<Slot>; 2],
    unknown: bool,
}

impl Tail {
    fn writable(self) -> Result<[Option<Slot>; 2]> {
        if self.unknown {
            return Err(Error::Unsupported);
        }
        Ok(self.slots)
    }
}

impl<F: Backend> Disk<F> {
    fn saved_offset(&self, index: usize) -> u64 {
        self.initial.end + 2 * BANK_BYTES + (index * SLOT_BYTES) as u64
    }

    // Inspect only the headers here. A missing or malformed sibling cannot
    // prevent recovery of a previously committed record, but blocks writes.
    fn saved_tail(&self) -> Result<Tail> {
        if self.layout.bank.is_none() {
            return Err(Error::Unsupported);
        }
        let end = self.file.len()?;
        let mut tail = Tail::default();
        for index in 0..2 {
            let offset = self.saved_offset(index);
            let remaining = end.saturating_sub(offset);
            if remaining == 0 {
                break;
            }
            let Some(available) = remaining.checked_sub(HEADER_BYTES as u64) else {
                tail.unknown = true;
                break;
            };
            let mut bytes = [0; HEADER_BYTES];
            read(self.file.as_ref(), offset, &mut bytes)?;
            let header: Header = zerocopy::transmute!(bytes);
            // MPP1 can span both slot offsets. Never parse its contents as a
            // second MPA1 slot, even if a matching byte sequence occurs there.
            if header.magic != MAGIC || header.version.get() != VERSION {
                tail.unknown = true;
                break;
            }
            if header.descriptor_hash != self.initial.hash
                || header.seal.get() > 1
                || header.serial.get() == 0
                || header.length.get() > header.extent.get()
                || header.extent.get() > LIMIT as u64
            {
                tail.unknown = true;
                continue;
            }
            // Only a second recognized header accounts for the sparse gap.
            if (index == 1 || remaining <= SLOT_BYTES as u64) && available > header.extent.get() {
                tail.unknown = true;
            }
            tail.slots[index] = Some(Slot {
                index,
                header,
                available,
            });
        }
        Ok(tail)
    }

    pub(in crate::engine) fn check_saved_tail(&self) -> Result<()> {
        self.saved_tail()?.writable().map(drop)
    }

    fn verified_payload(&self, slot: Slot) -> Result<Option<Vec<u8>>> {
        let header = slot.header;
        if header.digest == [0; 32] || header.length.get() > slot.available {
            return Ok(None);
        }
        let len = usize::try_from(header.length.get()).map_err(|_| Error::Corrupt)?;
        let mut payload = vec![0; len];
        read(
            self.file.as_ref(),
            self.saved_offset(slot.index) + HEADER_BYTES as u64,
            &mut payload,
        )?;
        Ok((header.checksum(&payload) == header.digest).then_some(payload))
    }

    fn visible(&self, header: &Header) -> bool {
        header.through.get() <= self.generation()
            && (header.seal.get() == 0 || self.phase() == Phase::Sealed)
    }

    pub(in crate::engine) fn saved(&self) -> Result<Option<Record>> {
        let mut slots = self.saved_tail()?.slots;
        slots.sort_unstable_by_key(|slot| std::cmp::Reverse(slot.map(|s| s.header.serial.get())));
        for slot in slots.into_iter().flatten() {
            if self.visible(&slot.header)
                && let Some(payload) = self.verified_payload(slot)?
            {
                return Ok(Some(slot.header.record(payload, 0)));
            }
        }
        Ok(None)
    }

    pub(in crate::engine) fn write_saved(
        &self,
        key: Hash,
        through: u64,
        seal: bool,
        payload: &[u8],
    ) -> Result<Record> {
        if !seal || self.phase() == Phase::Sealed {
            self.require_open()?;
        }
        if (seal && self.layout.phase.is_none()) || payload.len() > LIMIT {
            return Err(Error::Unsupported);
        }
        if through != self.generation() {
            return Err(Error::Conflict);
        }

        let slots = self.saved_tail()?.writable()?;
        // A retry can see a higher serial in a hidden seal candidate. Advance
        // past it, but never let it displace the currently visible backup.
        let mut serial = 0;
        let mut active = 0;
        let mut index = 0;
        for slot in slots.into_iter().flatten() {
            if self.verified_payload(slot)?.is_some() {
                let rank = slot.header.serial.get();
                serial = serial.max(rank);
                if self.visible(&slot.header) && rank > active {
                    active = rank;
                    index = 1 - slot.index;
                }
            }
        }
        let length = payload.len() as u64;
        let extent = slots[index]
            .map_or(0, |s| s.header.extent.get())
            .max(length);
        let mut header = Header {
            magic: MAGIC,
            version: VERSION.into(),
            descriptor_hash: self.initial.hash,
            serial: serial.checked_add(1).ok_or(Error::OutOfSpace)?.into(),
            through: through.into(),
            key,
            seal: u64::from(seal).into(),
            length: length.into(),
            extent: extent.into(),
            digest: [0; 32],
        };
        let offset = self.saved_offset(index);
        self.file
            .write_at(offset, header.as_bytes())
            .and_then(|()| self.file.write_at(offset + HEADER_BYTES as u64, payload))
            .and_then(|()| self.sync_all())
            .map_err(|_| Error::UnknownOutcome)?;
        header.digest = header.checksum(payload);
        self.file
            .write_at(offset, header.as_bytes())
            .and_then(|()| self.sync_all())
            .map_err(|_| Error::UnknownOutcome)?;
        Ok(header.record(payload.to_vec(), 2 * HEADER_BYTES + payload.len()))
    }

    // Invalidate prior attempts before an ordinary or retried seal can
    // publish a root. Retain the extent so a later retry can reuse the slot.
    pub(in crate::engine) fn discard_pending(&self) -> Result<()> {
        if self.phase() == Phase::Sealed {
            return Ok(());
        }
        for slot in self.saved_tail()?.slots.into_iter().flatten() {
            if slot.header.seal.get() == 1 && self.verified_payload(slot)?.is_some() {
                self.file
                    .write_at(self.saved_offset(slot.index) + BODY as u64, &[0; 32])
                    .and_then(|()| self.sync_all())
                    .map_err(|_| Error::UnknownOutcome)?;
            }
        }
        Ok(())
    }
}
