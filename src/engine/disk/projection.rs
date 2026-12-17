//! An optional MPP1 record after both MPC1 banks. Neither root ever points
//! here. A torn replacement can only invalidate this accelerator.
use super::{Arc, Backend, Disk, Error, File, Hash, LocalFile, Result, read, roots::BANK_BYTES};
use crate::{engine::data::MAX_BYTES, layout::Block};
use zerocopy::{FromBytes, Immutable, IntoBytes, little_endian::U64};

#[cfg(test)]
#[path = "projection.tests.rs"]
mod tests;

const MAGIC: [u8; 8] = *b"MPP1SORT";
const HEADER_BYTES: usize = size_of::<Envelope>();
const OVERHEAD: usize = HEADER_BYTES + size_of::<Hash>();
pub(in crate::engine) const BUDGET: usize = MAX_BYTES - OVERHEAD;

#[repr(C)]
#[derive(FromBytes, IntoBytes, Immutable, Copy, Clone, PartialEq, Eq)]
pub(in crate::engine) struct Envelope {
    magic: [u8; 8],
    header: Hash,
    chain: Hash,
    epoch: U64,
    through: U64,
    payload: U64,
}

impl Envelope {
    fn digest(self, payload: &[u8]) -> Hash {
        blake3::Hasher::new()
            .update(self.as_bytes())
            .update(payload)
            .finalize()
            .into()
    }

    pub(in crate::engine) fn encode(mut self, payload: Vec<u8>) -> Encoded {
        self.payload = (payload.len() as u64).into();
        Encoded {
            envelope: self,
            checksum: self.digest(&payload),
            payload,
        }
    }
}

pub(in crate::engine) struct Encoded {
    envelope: Envelope,
    checksum: Hash,
    payload: Vec<u8>,
}

pub(in crate::engine) struct Stored {
    file: Arc<LocalFile>,
    envelope: Envelope,
    pub(in crate::engine) block: Block,
}

impl Stored {
    // Read without holding the publication mutex. A concurrent replacement
    // must match the captured digest or the caller discards the entire record.
    pub(in crate::engine) fn payload(&self) -> Result<Vec<u8>> {
        let size = usize::try_from(self.envelope.payload.get()).map_err(|_| Error::Corrupt)?;
        let mut bytes = vec![0; size];
        read(
            self.file.as_ref(),
            self.block.offset + HEADER_BYTES as u64,
            &mut bytes,
        )?;
        if self.envelope.digest(&bytes).as_slice() != self.block.checksum {
            return Err(Error::Corrupt);
        }
        Ok(bytes)
    }
}

impl Disk {
    fn projection_offset(&self) -> u64 {
        self.initial.end + 2 * BANK_BYTES
    }

    pub(in crate::engine) fn projection_envelope(&self) -> Envelope {
        Envelope {
            magic: MAGIC,
            header: self.initial.hash,
            chain: self.prefix().hash,
            epoch: self.epoch().into(),
            through: self.generation().into(),
            payload: 0.into(),
        }
    }

    // Validate the entire physical extent before trusting the payload size.
    // Unknown tails (including bytes beyond a known record) are never replaced.
    fn existing(&self) -> Result<Option<(Envelope, u64)>> {
        let length = self.file.len()?.saturating_sub(self.projection_offset());
        if length == 0 {
            return Ok(None);
        }
        if !(HEADER_BYTES as u64..=MAX_BYTES as u64).contains(&length) {
            return Err(Error::Corrupt);
        }
        let mut bytes = [0; HEADER_BYTES];
        read(self.file.as_ref(), self.projection_offset(), &mut bytes)?;
        let envelope: Envelope = zerocopy::transmute!(bytes);
        if envelope.magic != MAGIC
            || envelope.payload.get() > BUDGET as u64
            || length > OVERHEAD as u64 + envelope.payload.get()
        {
            return Err(Error::Corrupt);
        }
        Ok(Some((envelope, length)))
    }

    fn projection_block(&self, envelope: Envelope, checksum: Hash) -> Block {
        Block {
            offset: self.projection_offset(),
            length: HEADER_BYTES as u64 + envelope.payload.get(),
            checksum: checksum.to_vec(),
        }
    }

    pub(in crate::engine) fn projection(&self) -> Result<Option<Stored>> {
        let Some((envelope, length)) = self.existing()? else {
            return Ok(None);
        };
        if length != OVERHEAD as u64 + envelope.payload.get() {
            return Err(Error::Corrupt);
        }
        let expected = Envelope {
            payload: envelope.payload,
            ..self.projection_envelope()
        };
        if expected != envelope {
            return Err(Error::InvalidSnapshot);
        }
        let mut checksum = [0; 32];
        read(
            self.file.as_ref(),
            self.projection_offset() + HEADER_BYTES as u64 + envelope.payload.get(),
            &mut checksum,
        )?;
        Ok(Some(Stored {
            file: Arc::clone(&self.file),
            envelope,
            block: self.projection_block(envelope, checksum),
        }))
    }

    pub(in crate::engine) fn check_projection_tail(&self) -> Result<()> {
        self.existing().map(drop).map_err(|_| Error::Unsupported)
    }

    pub(in crate::engine) fn write_projection(&self, encoded: &Encoded) -> Result<Block> {
        let block = self.projection_block(encoded.envelope, encoded.checksum);
        let end = block.offset + block.length;
        // Shrink a known larger record first. On interruption the old
        // envelope then describes a truncated record, never an unknown suffix.
        if self.file.len()? > end + super::DIGEST {
            self.file.trim_tail(end + super::DIGEST)?;
        }
        self.file
            .write_at(block.offset, encoded.envelope.as_bytes())?;
        self.file
            .write_at(block.offset + HEADER_BYTES as u64, &encoded.payload)?;
        self.file.write_at(end, &encoded.checksum)?;
        self.sync_all()?;
        Ok(block)
    }
}
