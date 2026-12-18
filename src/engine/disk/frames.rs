//! Positioned reads over one pinned immutable prefix. Keep the locked descriptor
//! alive without retaining a borrow of the publisher.

mod index_evidence;

use std::{ops::Range, sync::Arc};

use super::{
    Error, FRAME_LIMIT, File, Hash, LocalFile, Pin, Prefix, Result, body_size, number, read,
};

pub(super) const WINDOW: usize = 64 * 1024;
const LENGTH: usize = size_of::<u64>();

pub(in crate::engine) struct Frames<F = LocalFile> {
    pub(in crate::engine) pages: Option<Arc<crate::engine::memory::Pages>>,
    file: Arc<F>,
    pin: Pin,
    pinned: Prefix,
    current: Option<Prefix>,
    buffer: Vec<u8>,
    unread: Range<usize>,
    payload: Range<usize>,
}

impl<F: File> Frames<F> {
    pub(super) fn new(file: Arc<F>, pin: Pin, pinned: Prefix) -> Self {
        Self {
            pages: None,
            file,
            current: Some(pin.start),
            pin,
            pinned,
            buffer: Vec::new(),
            unread: 0..0,
            payload: 0..0,
        }
    }

    pub(in crate::engine) fn base_generation(&self) -> u64 {
        self.pin.start.generation
    }

    pub(in crate::engine) fn checkpoint_rows(&self) -> u64 {
        self.pin.checkpoint_rows
    }

    pub(in crate::engine) fn sealed(&self) -> bool {
        self.pin.sealed
    }

    pub(in crate::engine) fn advance(&mut self) -> Result<bool> {
        Ok(self.step()?.is_some())
    }

    pub(in crate::engine) fn payload(&self) -> &[u8] {
        &self.buffer[self.payload.clone()]
    }

    pub(in crate::engine) fn next_payload(&mut self) -> Result<Option<(u64, &[u8])>> {
        // A successful step has already checked the length word and full frame.
        Ok(self
            .step()?
            .map(|previous| (previous.end + LENGTH as u64, self.payload())))
    }

    pub(in crate::engine) fn read_page(&self, block: &crate::layout::Block) -> Result<Vec<u8>> {
        if block.length == 0 || block.offset.saturating_sub(self.pin.start.end) < LENGTH as u64 {
            return Err(Error::Corrupt);
        }
        // A page must leave room for at least the enclosing frame's digest.
        let body = body_size(block.offset, block.length, FRAME_LIMIT, self.pinned.end)?;
        let mut bytes = vec![0; body - size_of::<Hash>()];
        read(self.file.as_ref(), block.offset, &mut bytes)?;
        Ok(bytes)
    }

    // Return the preceding prefix for spare-root verification. Taking the
    // current prefix makes any failed read terminal, even after a short read.
    pub(super) fn step(&mut self) -> Result<Option<Prefix>> {
        self.payload = 0..0;
        let previous = self.current.take().ok_or(Error::Corrupt)?;
        if previous == self.pinned {
            self.current = Some(previous);
            return Ok(None);
        }
        let offset = previous.end;
        if previous.generation >= self.pinned.generation
            || self.pinned.end.saturating_sub(offset) < LENGTH as u64
        {
            return Err(Error::Corrupt);
        }
        self.ensure(offset, LENGTH)?;
        let size = number(&self.buffer[self.unread.start..][..LENGTH])?;
        if size == 0 {
            return Err(Error::Corrupt);
        }
        let body = body_size(offset + LENGTH as u64, size, FRAME_LIMIT, self.pinned.end)?;
        self.ensure(offset, LENGTH + body)?;
        let start = self.unread.start + LENGTH;
        let end = start + body;
        let payload = start..end - size_of::<Hash>();
        let next = previous.next(&self.buffer[payload.clone()])?;
        let last = next.generation == self.pinned.generation || next.end == self.pinned.end;
        if next.hash != self.buffer[payload.end..end] || (last && next != self.pinned) {
            return Err(Error::Corrupt);
        }
        self.current = Some(next);
        self.unread.start = end;
        self.payload = payload;
        Ok(Some(previous))
    }

    // Both requests start at the length word. The caller has already checked
    // the requested extent. A split frame carries at most one window forward.
    fn ensure(&mut self, offset: u64, required: usize) -> Result<()> {
        let kept = self.unread.len();
        if kept >= required {
            return Ok(());
        }
        let remaining = usize::try_from(self.pinned.end - offset).unwrap_or(usize::MAX);
        let size = required.max(WINDOW).min(remaining);
        // The common two-column MPG1 directory ends at byte 94. Bias the
        // payload by two bytes so dense u64 pages can be borrowed directly.
        let capacity = size + 7;
        if capacity > self.buffer.len() {
            self.buffer.reserve_exact(capacity - self.buffer.len());
            self.buffer.resize(capacity, 0);
        }
        let start = (self.buffer.as_ptr().align_offset(8) + 2) % 8;
        if kept != 0 && start != self.unread.start {
            self.buffer.copy_within(self.unread.clone(), start);
        }
        self.unread = start..start + size;
        read(
            self.file.as_ref(),
            offset + kept as u64,
            &mut self.buffer[start + kept..self.unread.end],
        )
    }
}

impl Frames {
    // Both consumers run the same descriptor and checksum checks on hits and
    // misses. A change to the file invalidates earlier entries for this guard.
    pub(in crate::engine) fn projected_page(
        &self,
        block: &crate::layout::Block,
    ) -> Result<(Vec<u8>, usize)> {
        if let Some(cache) = &self.pages
            && cache.enabled()
            && let Ok(stamp) = self.change_stamp()
        {
            if let Some(bytes) = cache.lookup(stamp, block.offset, block.length) {
                return Ok((bytes, 0));
            }
            let bytes = self.read_page(block)?;
            cache.store(stamp, block.offset, &bytes);
            return Ok((bytes, 1));
        }
        Ok((self.read_page(block)?, 1))
    }
}
