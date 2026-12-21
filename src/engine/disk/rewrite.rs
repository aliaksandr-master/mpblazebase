//! A pin or a valid root protects its entire bank. A reservation owns the
//! other bank until publication or drop, including while I/O runs unlocked.
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use super::{
    Backend, Disk, Error, FRAME_LIMIT, FRAME_OVERHEAD, Frames, Layout, Phase, Prefix, Result, Root,
    SLOT_BYTES, Slot, roots::BANK_BYTES,
};

#[path = "seal.rs"]
mod seal;

pub(in crate::engine) const REWRITE_OVERHEAD: u64 = FRAME_OVERHEAD + 2 * SLOT_BYTES as u64;
// Release LocalFile's resize mutex between chunks so a concurrent append
// need not wait for one large payload write to finish.
const WRITE_CHUNK: usize = 256 * 1024;

#[derive(Default)]
pub(super) struct Leases {
    readers: [Arc<()>; 2],
    busy: Arc<AtomicBool>,
}

struct Lease(Arc<AtomicBool>);

impl Drop for Lease {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

impl Leases {
    fn claim(&self) -> Result<Lease> {
        self.busy
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .map_err(|_| Error::Backpressure)?;
        Ok(Lease(Arc::clone(&self.busy)))
    }
}

#[derive(Clone)]
pub(in crate::engine) struct Pin {
    pub(super) sealed: bool,
    pub(super) start: Prefix,
    pub(super) checkpoint_rows: u64,
    epoch: u64,
    end: Prefix,
    bank: usize,
    lease: Arc<()>,
}

pub(in crate::engine) struct Space {
    pub(in crate::engine) bank: u64,
    pub(in crate::engine) bank_bytes: u64,
    pub(in crate::engine) active_bytes: u64,
    pub(in crate::engine) file_bytes: u64,
    pub(in crate::engine) tail_bytes: u64,
    pub(in crate::engine) pinned_bytes: u64,
    pub(in crate::engine) reusable_bytes: u64,
    pub(in crate::engine) internal_free: u64,
    pub(in crate::engine) reserve_bytes: u64,
}

pub(in crate::engine) struct Reservation<F> {
    file: Arc<F>,
    _lease: Lease,
    start: Prefix,
    layout: Layout,
    len: usize,
}

pub(in crate::engine) struct Prepared<F> {
    reservation: Reservation<F>,
    root: Root,
}

impl<F: Backend> Reservation<F> {
    pub(in crate::engine) fn write(self, payload: &[u8]) -> Result<Prepared<F>> {
        if self.len != payload.len() {
            return Err(Error::Conflict);
        }
        let prefix = if payload.is_empty() {
            self.start
        } else {
            let next = self.start.next(payload)?;
            Disk::write_frame(
                self.file.as_ref(),
                self.start.end,
                payload,
                next,
                WRITE_CHUNK,
            )?;
            next
        };
        let root = Root {
            prefix,
            rows: if self.layout.checkpoint_rows == super::EMPTY_CHECKPOINT {
                0
            } else {
                self.layout.checkpoint_rows
            },
            payload_bytes: payload.len() as u64,
        };
        Ok(Prepared {
            reservation: self,
            root,
        })
    }
}

impl<F: Backend> Disk<F> {
    // The inspector holds a shared file lock throughout each scan.
    // A read-only view shares the descriptor but must not pin both banks.
    pub(in crate::engine) fn read_view(&self) -> Self {
        Self {
            file: Arc::clone(&self.file),
            #[cfg(test)]
            before_data_sync: None,
            header: self.header.clone(),
            initial: self.initial,
            root: self.root,
            layout: self.layout,
            leases: Leases::default(),
            slots: self.slots,
        }
    }

    pub(in crate::engine) fn retired_view(&self) -> Option<Self> {
        let Slot::Valid(root, layout) = self.slots[1 - self.layout.index()] else {
            return None;
        };
        if layout.bank == self.layout.bank {
            return None;
        }
        let mut retired = self.read_view();
        retired.root = root;
        retired.layout = layout;
        retired.slots[self.layout.index()] = Slot::Empty;
        Some(retired)
    }

    #[cfg(test)]
    pub(in crate::engine) fn reader_pins(&self) -> usize {
        self.leases
            .readers
            .iter()
            .map(|lease| Arc::strong_count(lease) - 1)
            .sum()
    }

    pub(in crate::engine) fn pin(&self) -> Pin {
        let bank = self.layout.bank.unwrap_or(0);
        Pin {
            sealed: self.phase() == Phase::Sealed,
            start: self.layout.start(self.initial),
            checkpoint_rows: self.layout.checkpoint_rows,
            epoch: self.epoch(),
            end: self.prefix(),
            bank,
            lease: Arc::clone(&self.leases.readers[bank]),
        }
    }

    pub(in crate::engine) fn pinned_frames(&self, prefix: Prefix, pin: &Pin) -> Result<Frames<F>> {
        if !Arc::ptr_eq(&pin.lease, &self.leases.readers[pin.bank])
            || pin.epoch > self.epoch()
            || !(pin.start.generation..=pin.end.generation).contains(&prefix.generation)
        {
            return Err(Error::InvalidSnapshot);
        }
        if !(pin.start.end..=pin.end.end).contains(&prefix.end) || prefix.end > self.file.len()? {
            return Err(Error::Corrupt);
        }
        Ok(Frames::new(Arc::clone(&self.file), pin.clone(), prefix))
    }

    fn bank(&self) -> Result<usize> {
        self.layout.bank.ok_or(Error::Unsupported)
    }

    // Only the active bank can gain new pins. Once retired, an existing
    // reader can clone its lease, but cannot recreate it from a bare prefix.
    fn pinned(&self, bank: usize) -> bool {
        Arc::strong_count(&self.leases.readers[bank]) > 1
            || self
                .slots
                .iter()
                .any(|slot| matches!(slot, Slot::Valid(_, layout) if layout.bank == Some(bank)))
    }

    pub(in crate::engine) fn space(&self) -> Result<Space> {
        let bank = self.bank()?;
        let file_bytes = self.file.len()?;
        let active_bytes = self.prefix().end - self.layout.start(self.initial).end;
        let tail_bytes = file_bytes
            .checked_sub(self.prefix().end)
            .ok_or(Error::Corrupt)?;
        let pinned = self.pinned(1 - bank);
        let free = !pinned && !self.leases.busy.load(Ordering::Acquire);
        // Address ranges, including sparse holes. Capacity beyond EOF is
        // available for reservation but does not count as reused space.
        let other_start = self.initial.end + (1 - bank) as u64 * BANK_BYTES;
        let existing = file_bytes.saturating_sub(other_start).min(BANK_BYTES);
        Ok(Space {
            bank: bank as u64,
            bank_bytes: BANK_BYTES,
            active_bytes,
            file_bytes,
            tail_bytes,
            pinned_bytes: if pinned { existing } else { 0 },
            reusable_bytes: if free { existing } else { 0 },
            internal_free: if bank == 1 && free { BANK_BYTES } else { 0 },
            reserve_bytes: if free { BANK_BYTES } else { 0 },
        })
    }

    pub(in crate::engine) fn reserve(
        &self,
        epoch: u64,
        payload_len: usize,
        rows: usize,
    ) -> Result<Reservation<F>> {
        self.require_open()?;
        self.bank()?;
        if epoch != self.epoch() || self.generation() == 0 {
            return Err(Error::Conflict);
        }
        self.reserve_bank(payload_len, rows, self.layout.phase)
    }

    // A crash after the first slot sync can leave both banks protected.
    // Finish the interrupted mirror only after validating both chains and
    // the journal. Otherwise restore on an idle file would need an append.
    pub(in crate::engine) fn finish_ttl_switch(
        &mut self,
        header: &crate::engine::Header,
    ) -> Result<()> {
        if self.retired_view().is_none() {
            return Ok(());
        }
        crate::engine::checkpoint::verify(self, header)?;
        let epoch = self.epoch().checked_add(1).ok_or(Error::OutOfSpace)?;
        self.commit(
            self.root,
            Layout {
                epoch,
                ..self.layout
            },
        )
    }

    pub(in crate::engine) fn reserve_ttl(
        &self,
        epoch: u64,
        payload_len: usize,
        rows: usize,
        logical: bool,
    ) -> Result<Reservation<F>> {
        self.require_open()?;
        let header = crate::engine::Header::decode(&self.header, false)?;
        if !header.ttl() {
            return Err(Error::Unsupported);
        }
        if epoch != self.epoch() || (!logical && self.generation() == 0) {
            return Err(Error::Conflict);
        }
        let bank = 1 - self.bank()?;
        if self.pinned(bank)
            || !(1..=FRAME_LIMIT).contains(&(payload_len as u64))
            || rows > crate::engine::data::MAX_CELLS
        {
            return Err(Error::Backpressure);
        }
        let generation = self
            .generation()
            .checked_add(u64::from(logical))
            .ok_or(Error::OutOfSpace)?;
        let layout = Layout {
            phase: self.layout.phase,
            epoch: self.epoch().checked_add(2).ok_or(Error::OutOfSpace)?,
            bank: Some(bank),
            checkpoint_rows: if rows == 0 {
                super::EMPTY_CHECKPOINT
            } else {
                rows as u64
            },
            base_generation: generation.checked_sub(1).ok_or(Error::Conflict)?,
        };
        if generation >= (1 << 40) {
            return Err(Error::OutOfSpace);
        }
        Ok(Reservation {
            file: Arc::clone(&self.file),
            _lease: self.leases.claim()?,
            start: layout.start(self.initial),
            layout,
            len: payload_len,
        })
    }

    fn reserve_bank(
        &self,
        payload_len: usize,
        rows: usize,
        phase: Option<Phase>,
    ) -> Result<Reservation<F>> {
        let mut bank = 1 - self.bank()?;
        if self.generation() == 0 {
            if rows != 0 || payload_len != 0 {
                return Err(Error::Conflict);
            }
            bank = 0;
        } else if self.pinned(bank)
            || !(1..=FRAME_LIMIT).contains(&(payload_len as u64))
            || !(1..=crate::engine::data::MAX_CELLS).contains(&rows)
        {
            return Err(Error::Backpressure);
        }
        let layout = Layout {
            phase,
            epoch: self.epoch().checked_add(2).ok_or(Error::OutOfSpace)?,
            bank: Some(bank),
            checkpoint_rows: rows as u64,
            base_generation: self.generation().saturating_sub(1),
        };
        Ok(Reservation {
            file: Arc::clone(&self.file),
            _lease: self.leases.claim()?,
            start: layout.start(self.initial),
            layout,
            len: payload_len,
        })
    }

    pub(in crate::engine) fn publish(&mut self, prepared: Prepared<F>) -> Result<()> {
        let layout = prepared.reservation.layout;
        self.switch(prepared)?;
        self.commit(self.root, layout)
    }

    pub(in crate::engine) fn switch(&mut self, prepared: Prepared<F>) -> Result<()> {
        self.require_open()?;
        self.validate_candidate(&prepared, self.layout.phase)?;
        self.commit_first(prepared)
    }

    fn validate_candidate(&self, prepared: &Prepared<F>, phase: Option<Phase>) -> Result<()> {
        let reservation = &prepared.reservation;
        if !Arc::ptr_eq(&self.file, &reservation.file)
            || reservation.layout.phase != phase
            || self.epoch() != reservation.layout.epoch - 2
        {
            return Err(Error::Conflict);
        }
        Ok(())
    }

    fn commit_first(&mut self, prepared: Prepared<F>) -> Result<()> {
        let Prepared { reservation, root } = prepared;
        let layout = reservation.layout;
        // Persist the new bank before touching the only remaining old root.
        self.commit(
            root,
            Layout {
                epoch: layout.epoch - 1,
                ..layout
            },
        )
    }

    pub(in crate::engine) fn trim(&self) -> Result<u64> {
        self.require_open()?;
        if self.bank()? != 0 || self.pinned(1) {
            return Ok(0);
        }
        let _lease = self.leases.claim()?;
        let end = self.prefix().end;
        let tail = self.file.len()?.checked_sub(end).ok_or(Error::Corrupt)?;
        if tail != 0 {
            self.file.trim_tail(end)?;
        }
        Ok(tail)
    }
}
