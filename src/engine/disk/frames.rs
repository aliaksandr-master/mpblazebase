//! Positioned reads over one pinned immutable prefix. Keep the locked descriptor
//! alive without retaining a borrow of the publisher.

use std::{ops::Range, sync::Arc};

use super::{Error, FRAME_LIMIT, File, Hash, LocalFile, Prefix, Result, body_size, number, read};

pub(super) const WINDOW: usize = 64 * 1024;
const LENGTH: usize = size_of::<u64>();

pub(in crate::engine) struct Frames<F = LocalFile> {
    file: Arc<F>,
    pinned: Prefix,
    current: Option<Prefix>,
    buffer: Vec<u8>,
    unread: Range<usize>,
    payload: Range<usize>,
}

impl<F: File> Frames<F> {
    pub(super) fn new(file: Arc<F>, initial: Prefix, pinned: Prefix) -> Self {
        Self {
            file,
            pinned,
            current: Some(initial),
            buffer: Vec::new(),
            unread: 0..0,
            payload: 0..0,
        }
    }

    pub(in crate::engine) fn advance(&mut self) -> Result<bool> {
        Ok(self.step()?.is_some())
    }

    pub(in crate::engine) fn payload(&self) -> &[u8] {
        &self.buffer[self.payload.clone()]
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
