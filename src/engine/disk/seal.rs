//! Both closing roots must be durable before reusing either old extent.
//! A sealed root can only reference a synced frame and a synced manifest.
use zerocopy::{FromBytes, IntoBytes, little_endian::U64};

use super::super::{Hash, STRIDE, read};
use super::{Arc, Backend, Disk, Error, Layout, Ordering, Phase, Prepared, Result, Root, Slot};

const OFFSET: u64 = STRIDE / 2;
const MAGIC: [u8; 8] = *b"MPS1INFO";

#[derive(FromBytes, IntoBytes)]
#[repr(C)]
struct Manifest {
    magic: [u8; 8],
    header: Hash,
    through: U64,
    chain: Hash,
    count: U64,
    digest: Hash,
    checksum: Hash,
}

const SIZE: usize = size_of::<Manifest>();
const BODY: usize = SIZE - size_of::<Hash>();

impl Manifest {
    fn encode(header: Hash, root: Root, count: u64, digest: Hash) -> [u8; SIZE] {
        let record = Self {
            magic: MAGIC,
            header,
            through: root.prefix.generation.into(),
            chain: root.prefix.hash,
            count: count.into(),
            digest,
            checksum: [0; 32],
        };
        let mut bytes: [u8; SIZE] = zerocopy::transmute!(record);
        let checksum = blake3::hash(&bytes[..BODY]);
        bytes[BODY..].copy_from_slice(checksum.as_bytes());
        bytes
    }
}

impl<F: Backend> Disk<F> {
    pub(in crate::engine) fn seal_info(&self) -> Result<(u64, Hash)> {
        if self.phase() != Phase::Sealed {
            return Err(Error::Unsupported);
        }
        let mut bytes = [0; SIZE];
        read(self.file.as_ref(), OFFSET, &mut bytes)?;
        let record: Manifest = zerocopy::transmute!(bytes);
        if record.checksum != *blake3::hash(&bytes[..BODY]).as_bytes()
            || record.magic != MAGIC
            || record.header != self.initial.hash
            || record.through.get() != self.generation()
            || record.chain != self.prefix().hash
            || record.count.get() > self.root.rows
        {
            return Err(Error::Corrupt);
        }
        Ok((record.count.get(), record.digest))
    }

    fn closing_slots_needed(&self) -> Result<u64> {
        match self.layout.phase {
            None => Err(Error::Unsupported),
            Some(Phase::Open) => Ok(2),
            Some(Phase::Sealed) => Err(Error::Sealed),
            Some(Phase::Sealing) => {
                let spare = self.slots[1 - self.layout.index()];
                let mirrored =
                    matches!(spare, Slot::Valid(_, layout) if layout.phase == Some(Phase::Sealing));
                Ok(u64::from(!mirrored))
            }
        }
    }

    // A torn first SEALED can destroy the older SEALING slot. At the
    // epoch limit restore that slot in place, keeping the active root.
    fn restore_previous(&self) -> bool {
        self.phase() == Phase::Sealing
            && self.epoch() == u64::MAX - 2
            && !matches!(self.slots[1 - self.layout.index()], Slot::Valid(..))
    }

    pub(in crate::engine) fn check_seal(&self) -> Result<()> {
        let closing = if self.restore_previous() {
            0
        } else {
            self.closing_slots_needed()?
        };
        self.epoch()
            .checked_add(closing + 2)
            .ok_or(Error::OutOfSpace)?;
        // A spare from an interrupted compaction will be replaced by the
        // first closing slot. Independent readers and reservations survive.
        if self.leases.busy.load(Ordering::Acquire)
            || (self.generation() != 0
                && Arc::strong_count(&self.leases.readers[1 - self.bank()?]) > 1)
        {
            return Err(Error::Backpressure);
        }
        Ok(())
    }

    pub(in crate::engine) fn begin_seal(&mut self) -> Result<()> {
        self.check_seal()?;
        if self.restore_previous() {
            return self.persist_slot(
                self.root,
                Layout {
                    epoch: self.epoch() - 1,
                    ..self.layout
                },
            );
        }
        for _ in 0..self.closing_slots_needed()? {
            let layout = Layout {
                phase: Some(Phase::Sealing),
                epoch: self.epoch() + 1,
                ..self.layout
            };
            self.commit(self.root, layout)?;
        }
        Ok(())
    }

    pub(in crate::engine) fn prepare_seal(
        &self,
        payload: &[u8],
        rows: usize,
    ) -> Result<Prepared<F>> {
        if self.closing_slots_needed()? != 0 {
            return Err(Error::Conflict);
        }
        self.reserve_bank(payload.len(), rows, Some(Phase::Sealed))?
            .write(payload)
    }

    fn validate_seal(&self, prepared: &Prepared<F>) -> Result<()> {
        if self.phase() != Phase::Sealing {
            return Err(Error::Conflict);
        }
        self.validate_candidate(prepared, Some(Phase::Sealed))
    }

    pub(in crate::engine) fn prepared_view(&self, prepared: &Prepared<F>) -> Result<Self> {
        self.validate_seal(prepared)?;
        let mut view = self.read_view();
        view.root = prepared.root;
        view.layout = prepared.reservation.layout;
        view.slots = [Slot::Empty; 2];
        view.slots[view.layout.index()] = Slot::Valid(view.root, view.layout);
        Ok(view)
    }

    pub(in crate::engine) fn finish_seal(
        &mut self,
        prepared: Prepared<F>,
        count: u64,
        digest: Hash,
    ) -> Result<()> {
        self.validate_seal(&prepared)?;
        if count > prepared.root.rows {
            return Err(Error::Corrupt);
        }
        let layout = prepared.reservation.layout;
        let bytes = Manifest::encode(self.initial.hash, prepared.root, count, digest);
        self.file
            .write_at(OFFSET, &bytes)
            .and_then(|()| self.sync_all())
            .map_err(|_| Error::UnknownOutcome)?;
        self.commit_first(prepared)?;
        self.commit(self.root, layout)
    }
}
