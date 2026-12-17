//! A root commits a prefix of immutable frames. Only the inactive root is overwritten.

use std::{path::Path, sync::Arc};

use zerocopy::{FromBytes, IntoBytes, little_endian::U64};

use crate::{Error, Result, maintenance::Diagnostic, storage::File};

mod frames;
mod local;
pub(super) use frames::Frames;
use local::LocalFile;
pub use local::{LocalFs, TableRoot};
#[cfg(test)]
#[path = "disk.tests.rs"]
mod tests;

const STRIDE: u64 = 16 * 1024;
const HEADER: u64 = 2 * STRIDE;
const MAGIC: &[u8; 8] = b"MPBLZDB\0";
const VERSION: u64 = super::metadata::FORMAT_MAJOR as u64; // Little-endian major and minor u32.
pub(super) const HEADER_LIMIT: u64 = 1024 * 1024;
const FRAME_LIMIT: u64 = super::data::MAX_BYTES as u64;
const DIGEST: u64 = 32;
const FRAME_OVERHEAD: u64 = 8 + DIGEST;
const SLOT_BYTES: usize = 136;
type Hash = [u8; 32];
const SLOT_BODY: usize = SLOT_BYTES - size_of::<Hash>();

pub(super) trait Backend: File {
    fn len(&self) -> Result<u64>;
    fn sync_parent(&self) -> Result<()>;
}

fn read(file: &impl File, mut offset: u64, mut bytes: &mut [u8]) -> Result<()> {
    while !bytes.is_empty() {
        let n = match file.read_at(offset, bytes) {
            Err(Error::Io(e)) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            other => other?,
        };
        if n == 0 {
            return Err(Error::Corrupt);
        }
        bytes = bytes.get_mut(n..).ok_or(Error::Corrupt)?;
        offset = offset.checked_add(n as u64).ok_or(Error::Corrupt)?;
    }
    Ok(())
}

fn number(bytes: &[u8]) -> Result<u64> {
    Ok(u64::from_le_bytes(
        bytes.try_into().map_err(|_| Error::Corrupt)?,
    ))
}

// Check the complete record including its checksum against the enclosing extent
// before allocating from an untrusted length.
fn body_size(offset: u64, size: u64, limit: u64, bound: u64) -> Result<usize> {
    let tail = offset.checked_add(size).ok_or(Error::Corrupt)?;
    if size > limit || tail.checked_add(DIGEST).is_none_or(|end| end > bound) {
        return Err(Error::Corrupt);
    }
    usize::try_from(size + DIGEST).map_err(|_| Error::Corrupt)
}

fn body(
    file: &impl File,
    offset: u64,
    size: u64,
    limit: u64,
    bound: u64,
    bytes: &mut Vec<u8>,
) -> Result<Hash> {
    let len = body_size(offset, size, limit, bound)?;
    bytes.resize(len, 0);
    read(file, offset, bytes)?;
    let payload = len - size_of::<Hash>();
    let hash = bytes[payload..].try_into().map_err(|_| Error::Corrupt)?;
    bytes.truncate(payload);
    Ok(hash)
}

#[derive(Clone, Copy)]
enum Slot {
    Empty,
    Invalid,
    Valid(Root),
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Prefix {
    pub(super) generation: u64,
    end: u64,
    hash: Hash,
}

impl Prefix {
    fn next(self, payload: &[u8]) -> Result<Self> {
        let len = payload.len() as u64;
        if len == 0 || len > FRAME_LIMIT {
            return Err(Error::Unsupported);
        }
        let generation = self.generation.checked_add(1).ok_or(Error::OutOfSpace)?;
        let end = self
            .end
            .checked_add(len + FRAME_OVERHEAD)
            .filter(|&end| i64::try_from(end).is_ok())
            .ok_or(Error::OutOfSpace)?;
        let hash = blake3::Hasher::new()
            .update(&self.hash)
            .update(&generation.to_le_bytes())
            .update(&end.to_le_bytes())
            .update(payload)
            .finalize();
        Ok(Self {
            generation,
            end,
            hash: hash.into(),
        })
    }
}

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
struct Root {
    prefix: Prefix,
    rows: u64,
    payload_bytes: u64,
}

impl Root {
    fn next(self, payload: &[u8], rows: usize) -> Result<Self> {
        if !(1..=super::data::MAX_CELLS).contains(&rows) {
            return Err(Error::Unsupported);
        }
        Ok(Self {
            prefix: self.prefix.next(payload)?,
            rows: self
                .rows
                .checked_add(rows as u64)
                .ok_or(Error::OutOfSpace)?,
            payload_bytes: self
                .payload_bytes
                .checked_add(payload.len() as u64)
                .ok_or(Error::OutOfSpace)?,
        })
    }

    fn slot(self, header: Hash) -> [u8; SLOT_BYTES] {
        let record = Envelope {
            generation: self.prefix.generation.into(),
            end: self.prefix.end.into(),
            required: U64::ZERO,
            header,
            hash: self.prefix.hash,
            rows: self.rows.into(),
            payload_bytes: self.payload_bytes.into(),
            checksum: [0; 32],
        };
        let mut bytes: [u8; SLOT_BYTES] = zerocopy::transmute!(record);
        let checksum = blake3::hash(&bytes[..SLOT_BODY]);
        bytes[SLOT_BODY..].copy_from_slice(checksum.as_bytes());
        bytes
    }

    fn newest(file: &impl File, initial: Prefix, size: u64) -> Result<(Self, [Slot; 2])> {
        let mut newest = None;
        let mut slots = [Slot::Empty; 2];
        for (index, status) in slots.iter_mut().enumerate() {
            let index = index as u64;
            let mut slot = [0; SLOT_BYTES];
            read(file, index * STRIDE, &mut slot)?;
            if slot[SLOT_BODY..] != *blake3::hash(&slot[..SLOT_BODY]).as_bytes() {
                if slot != [0; SLOT_BYTES] {
                    *status = Slot::Invalid;
                }
                continue; // An interrupted slot write can leave a torn envelope.
            }
            let record: Envelope = zerocopy::transmute!(slot);
            let generation = record.generation.get();
            if generation % 2 != index || record.header != initial.hash {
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
            *status = Slot::Valid(root);
            if newest
                .as_ref()
                .is_none_or(|&(last, _, _)| generation > last)
            {
                newest = Some((generation, root, record.required.get()));
            }
        }
        // Interpret requirements only after selecting the freshest intact envelope.
        let (generation, root, required) = newest.ok_or(Error::Corrupt)?;
        if required != 0 {
            return Err(Error::Unsupported);
        }
        let end = root.prefix.end;
        let rows = root.rows;
        let payload_bytes = root.payload_bytes;
        let expected = generation
            .checked_mul(FRAME_OVERHEAD)
            .and_then(|n| initial.end.checked_add(n))
            .and_then(|n| n.checked_add(payload_bytes));
        if end > size
            || expected != Some(end)
            || !(generation..=generation.saturating_mul(FRAME_LIMIT)).contains(&payload_bytes)
            || !(generation..=generation.saturating_mul(super::data::MAX_CELLS as u64))
                .contains(&rows)
            || (generation == 0 && root.prefix.hash != initial.hash)
        {
            return Err(Error::Corrupt);
        }
        Ok((root, slots))
    }
}

pub(super) struct Disk<F = LocalFile> {
    file: Arc<F>,
    header: Vec<u8>,
    initial: Prefix,
    root: Root,
    slots: [Slot; 2],
}

impl Disk {
    fn check_header(header: &[u8]) -> Result<()> {
        if header.len() as u64 > HEADER_LIMIT {
            return Err(Error::Unsupported);
        }
        Ok(())
    }

    pub(super) fn create(path: &Path, header: &[u8]) -> Result<Self> {
        Self::check_header(header)?;
        Self::initialize(LocalFile::create(path)?, header)
    }

    pub(super) fn open(path: &Path, read_only: bool) -> Result<Self> {
        Self::recover(LocalFile::open(path, read_only)?)
    }

    pub(super) fn create_at(root: &TableRoot, path: &Path, header: &[u8]) -> Result<Self> {
        Self::check_header(header)?;
        root.create_partition(path, |file| Self::initialize(file, header))
    }

    pub(super) fn open_at(root: &TableRoot, path: &Path, read_only: bool) -> Result<Self> {
        Self::recover(root.open_partition(path, read_only)?)
    }
}

impl<F: Backend> Disk<F> {
    fn initialize(file: F, header: &[u8]) -> Result<Self> {
        let mut bytes = MAGIC.to_vec();
        bytes.extend(VERSION.to_le_bytes());
        bytes.extend((header.len() as u64).to_le_bytes());
        bytes.extend(header);
        let hash = *blake3::hash(&bytes).as_bytes();
        bytes.extend(hash);
        let initial = Prefix {
            generation: 0,
            end: HEADER + bytes.len() as u64,
            hash,
        };
        let root = Root {
            prefix: initial,
            rows: 0,
            payload_bytes: 0,
        };
        file.write_at(HEADER, &bytes)?;
        file.write_at(0, &root.slot(hash))?;
        Self::persist(&file)?;
        Ok(Self {
            file: Arc::new(file),
            header: header.to_vec(),
            initial,
            root,
            slots: [Slot::Valid(root), Slot::Empty],
        })
    }

    fn persist(file: &F) -> Result<()> {
        file.sync_all()?;
        file.sync_parent()
    }

    fn recover(file: F) -> Result<Self> {
        let size = file.len()?;
        let mut prefix = [0; 24];
        read(&file, HEADER, &mut prefix)?;
        if prefix[..8] != *MAGIC {
            return Err(Error::Corrupt);
        }
        let len = number(&prefix[16..])?;
        let mut header = Vec::new();
        let hash = body(&file, HEADER + 24, len, HEADER_LIMIT, size, &mut header)?;
        if hash
            != *blake3::Hasher::new()
                .update(&prefix)
                .update(&header)
                .finalize()
                .as_bytes()
        {
            return Err(Error::Corrupt);
        }
        if number(&prefix[8..16])? != VERSION {
            return Err(Error::Unsupported);
        }
        let initial = Prefix {
            generation: 0,
            end: HEADER + 24 + len + DIGEST,
            hash,
        };
        let (root, slots) = Root::newest(&file, initial, size)?;
        Ok(Self {
            file: Arc::new(file),
            header,
            initial,
            root,
            slots,
        })
    }

    pub(super) fn confirm_recovery(&self) -> Result<()> {
        Self::persist(&self.file)
    }

    pub(super) fn root_diagnostics(&self) -> Vec<Diagnostic> {
        let mut report = Vec::new();
        for (index, slot) in self.slots.iter().enumerate() {
            let state = match slot {
                Slot::Valid(root) => format!("generation={}", root.prefix.generation),
                Slot::Empty => "empty".into(),
                Slot::Invalid => "invalid".into(),
            };
            report.push(Diagnostic {
                component: "root".into(),
                message: format!("slot={index} {state}"),
            });
            if matches!(slot, Slot::Invalid)
                || (matches!(slot, Slot::Empty) && self.generation() != 0)
            {
                report.push(Diagnostic {
                    component: "warning".into(),
                    message: "incomplete root pair: interrupted publication or media damage; a newer generation may be lost".into(),
                });
            }
        }
        report
    }

    pub(super) fn header(&self) -> &[u8] {
        &self.header
    }

    pub(super) fn generation(&self) -> u64 {
        self.root.prefix.generation
    }

    pub(super) fn prefix(&self) -> Prefix {
        self.root.prefix
    }

    pub(super) fn usage(&self) -> Result<super::Usage> {
        Ok(super::Usage {
            rows: usize::try_from(self.root.rows).map_err(|_| Error::Corrupt)?,
            bytes: usize::try_from(self.root.payload_bytes).map_err(|_| Error::Corrupt)?,
        })
    }

    pub(super) fn sync_data(&self) -> Result<()> {
        self.file.sync_data()
    }

    pub(super) fn sync_all(&self) -> Result<()> {
        self.file.sync_all()
    }

    pub(super) fn append(&mut self, payload: &[u8], rows: usize) -> Result<()> {
        let next = self.root.next(payload, rows)?;
        let start = self.prefix().end;
        self.file
            .write_at(start, &(payload.len() as u64).to_le_bytes())?;
        self.file.write_at(start + 8, payload)?;
        self.file
            .write_at(next.prefix.end - DIGEST, &next.prefix.hash)?;
        self.sync_all()?;
        let generation = next.prefix.generation;
        self.file
            .write_at(generation % 2 * STRIDE, &next.slot(self.initial.hash))
            .and_then(|()| self.sync_all())
            .map_err(|_| Error::UnknownOutcome)?;
        self.slots[usize::from(!generation.is_multiple_of(2))] = Slot::Valid(next);
        self.root = next;
        Ok(())
    }

    #[cfg(test)]
    fn visit(&self, through: u64, mut consume: impl FnMut(&[u8]) -> Result<()>) -> Result<()> {
        if through > self.generation() {
            return Err(Error::InvalidSnapshot);
        }
        let mut remaining = through;
        self.visit_prefix(self.prefix(), |_, payload| {
            if remaining > 0 {
                remaining -= 1;
                consume(payload)?;
            }
            Ok(())
        })
    }

    // On the last frame the preceding prefix must match the intact spare
    // slot. Empty and torn slots are reported separately by root_diagnostics.
    pub(super) fn check_spare(&self, prefix: Prefix, usage: super::Usage) -> Result<()> {
        if prefix.generation + 1 == self.generation()
            && let Slot::Valid(spare) =
                self.slots[usize::from(!prefix.generation.is_multiple_of(2))]
        {
            let expected = Root {
                prefix,
                rows: usage.rows as u64,
                payload_bytes: usage.bytes as u64,
            };
            if spare != expected {
                return Err(Error::Corrupt);
            }
        }
        Ok(())
    }

    pub(super) fn frames(&self, prefix: Prefix) -> Result<Frames<F>> {
        if prefix.generation > self.generation() {
            return Err(Error::InvalidSnapshot);
        }
        if prefix.end > self.prefix().end || prefix.end > self.file.len()? {
            return Err(Error::Corrupt);
        }
        Ok(Frames::new(Arc::clone(&self.file), self.initial, prefix))
    }

    pub(super) fn visit_prefix(
        &self,
        prefix: Prefix,
        mut consume: impl FnMut(Prefix, &[u8]) -> Result<()>,
    ) -> Result<()> {
        let mut frames = self.frames(prefix)?;
        while let Some(previous) = frames.step()? {
            consume(previous, frames.payload())?;
        }
        Ok(())
    }
}
