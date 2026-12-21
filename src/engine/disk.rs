//! A root commits a prefix of immutable frames. Only the inactive root is overwritten.

use std::{path::Path, sync::Arc};

use crate::{Error, Result, maintenance::Diagnostic, storage::File};

mod frames;
mod import;
mod local;
pub(super) mod projection;
mod publish;
mod rewrite;
mod roots;
pub(super) mod saved;
pub(super) use frames::Frames;
pub(super) use local::LocalFile;
pub use local::{LocalFs, TableRoot};
use rewrite::Leases;
pub(super) use rewrite::{Pin, Prepared, REWRITE_OVERHEAD};
use roots::Layout;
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
pub(super) const FRAME_OVERHEAD: u64 = 8 + DIGEST;
const SLOT_BYTES: usize = 136;
type Hash = [u8; 32];
const SLOT_BODY: usize = SLOT_BYTES - size_of::<Hash>();
pub(super) const EMPTY_CHECKPOINT: u64 = (1 << 20) - 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Phase {
    Open,
    Sealing,
    Sealed,
}

pub(super) trait Backend: File {
    fn len(&self) -> Result<u64>;
    fn sync_parent(&self) -> Result<()>;
    fn trim_tail(&self, length: u64) -> Result<()>;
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
    Valid(Root, Layout),
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Prefix {
    pub(super) generation: u64,
    end: u64,
    hash: Hash,
}

impl Prefix {
    pub(super) const fn digest(self) -> Hash {
        self.hash
    }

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

    #[cfg(test)]
    fn slot(self, header: Hash) -> [u8; SLOT_BYTES] {
        Layout::legacy(self.prefix.generation).slot(self, header)
    }
}

pub(super) struct Disk<F = LocalFile> {
    #[cfg(test)]
    pub(super) before_data_sync: Option<Box<dyn FnOnce() -> Result<()> + Send + Sync>>,
    file: Arc<F>,
    header: Vec<u8>,
    initial: Prefix,
    root: Root,
    layout: Layout,
    leases: Leases,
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
        let layout = Layout::initial(header);
        file.write_at(HEADER, &bytes)?;
        file.write_at(0, &layout.slot(root, hash))?;
        Self::persist(&file)?;
        Ok(Self {
            file: Arc::new(file),
            #[cfg(test)]
            before_data_sync: None,
            header: header.to_vec(),
            initial,
            root,
            layout,
            leases: Leases::default(),
            slots: [Slot::Valid(root, layout), Slot::Empty],
        })
    }

    fn persist(file: &F) -> Result<()> {
        file.sync_all()?;
        file.sync_parent()
    }

    fn recover(file: F) -> Result<Self> {
        Self::recover_from(Arc::new(file))
    }

    fn recover_from(file: Arc<F>) -> Result<Self> {
        let size = file.len()?;
        let mut prefix = [0; 24];
        read(file.as_ref(), HEADER, &mut prefix)?;
        if prefix[..8] != *MAGIC {
            return Err(Error::Corrupt);
        }
        let len = number(&prefix[16..])?;
        let mut header = Vec::new();
        let hash = body(
            file.as_ref(),
            HEADER + 24,
            len,
            HEADER_LIMIT,
            size,
            &mut header,
        )?;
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
        let (root, layout, slots) = Root::newest(file.as_ref(), initial, size, &header)?;
        let disk = Self {
            #[cfg(test)]
            before_data_sync: None,
            file,
            header,
            initial,
            root,
            layout,
            leases: Leases::default(),
            slots,
        };
        if disk.phase() == Phase::Sealed {
            disk.seal_info()?;
        }
        Ok(disk)
    }

    pub(super) fn phase(&self) -> Phase {
        self.layout.phase.unwrap_or(Phase::Open)
    }

    fn require_open(&self) -> Result<()> {
        if self.phase() != Phase::Open {
            return Err(Error::Sealed);
        }
        Ok(())
    }

    pub(super) fn confirm_recovery(&self) -> Result<()> {
        Self::persist(&self.file)
    }

    pub(super) fn root_diagnostics(&self) -> Vec<Diagnostic> {
        let mut report = Vec::new();
        for (index, slot) in self.slots.iter().enumerate() {
            let state = match slot {
                Slot::Valid(root, layout) => layout.diagnostic(*root),
                Slot::Empty => "empty".into(),
                Slot::Invalid => "invalid".into(),
            };
            report.push(Diagnostic {
                component: "root".into(),
                message: format!("slot={index} {state}"),
            });
            if matches!(slot, Slot::Invalid) || (matches!(slot, Slot::Empty) && self.epoch() != 0) {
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

    pub(super) fn epoch(&self) -> u64 {
        self.layout.epoch
    }

    pub(super) fn frame_count(&self) -> u64 {
        self.generation() - self.layout.base_generation
    }

    pub(super) fn checkpoint_rows(&self) -> u64 {
        if self.layout.checkpoint_rows == EMPTY_CHECKPOINT {
            0
        } else {
            self.layout.checkpoint_rows
        }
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
        self.require_open()?;
        let next = self.root.next(payload, rows)?;
        let layout = self.layout.append(self.initial, next)?;
        Self::stage_frame(
            &self.file,
            self.prefix().end,
            payload,
            next.prefix,
            payload.len(),
        )?;
        #[cfg(test)]
        if let Some(hook) = self.before_data_sync.take() {
            hook()?;
        }
        self.file.sync_all()?;
        self.commit(next, layout)
    }

    fn write_frame(
        file: &F,
        start: u64,
        payload: &[u8],
        next: Prefix,
        chunk_size: usize,
    ) -> Result<()> {
        Self::stage_frame(file, start, payload, next, chunk_size)?;
        file.sync_all()
    }

    fn stage_frame(
        file: &F,
        start: u64,
        payload: &[u8],
        next: Prefix,
        chunk_size: usize,
    ) -> Result<()> {
        file.write_at(start, &(payload.len() as u64).to_le_bytes())?;
        let mut offset = start + 8;
        for chunk in payload.chunks(chunk_size) {
            file.write_at(offset, chunk)?;
            offset += chunk.len() as u64;
        }
        file.write_at(next.end - DIGEST, &next.hash)
    }

    fn persist_slot(&mut self, next: Root, layout: Layout) -> Result<()> {
        self.file
            .write_at(
                layout.epoch % 2 * STRIDE,
                &layout.slot(next, self.initial.hash),
            )
            .and_then(|()| self.sync_all())
            .map_err(|_| Error::UnknownOutcome)?;
        self.slots[layout.index()] = Slot::Valid(next, layout);
        Ok(())
    }

    fn commit(&mut self, next: Root, layout: Layout) -> Result<()> {
        self.persist_slot(next, layout)?;
        self.layout = layout;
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
            && let Slot::Valid(spare, layout) = self.slots[1 - self.layout.index()]
            && spare.prefix.generation != self.generation()
            && layout.bank == self.layout.bank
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
        self.pinned_frames(prefix, &self.pin())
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
