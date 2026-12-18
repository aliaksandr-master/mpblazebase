//! An explicit late-error path for snapshots in physical sort order.
use super::{
    Guard, Partition, Usage,
    data::{self, FrameBatch},
    disk::Frames,
};
use crate::{
    Error, Result,
    accelerators::{BatchCursor, ReadBatch},
    query::Query,
};
use std::sync::atomic::Ordering;

/// A lending scan over an immutable, ordered prefix. Errors are terminal.
/// Consume through EOF before treating the whole scan as verified.
pub struct StreamCursor<'a> {
    header: &'a super::Header,
    state: StreamState,
}

// Frames owns the generation pin and descriptor. A host cursor stores only
// this state and supplies its partition's immutable header at each step.
pub(super) struct StreamState {
    page_start: usize,
    frames: Frames,
    frame: FrameBatch,
    decoded: Option<Vec<u8>>,
    expected: Usage,
    remaining: usize,
    min_bytes: usize,
    seen: Usage,
    status: Status,
}

enum Status {
    Reading,
    Failed,
    Done,
}

impl Partition {
    /// Verify physical order once for this guard, using bounded frame storage.
    /// Equal keys retain append order. Empty and unkeyed snapshots need no pass.
    /// A strict fixed-width scan can also establish this proof before sorting.
    ///
    /// # Errors
    /// Returns [`Error::Unsupported`] for versioned partitions and
    /// [`Error::ContractMismatch`] for an inversion. Propagates snapshot,
    /// read and integrity errors. A failed pass does not grant a proof.
    pub fn prepare_ordered(&self, guard: &Guard<'_>) -> Result<()> {
        self.check_guard(guard)?;
        if self.header.compactable() || self.schema().revision_field.is_some() {
            return Err(Error::Unsupported);
        }
        // The flag conveys no other mutable state. A stale false only costs another pass.
        if !guard.cache.ordered.load(Ordering::Relaxed) {
            let keys = data::sort_indices(self.schema());
            let mut last = Vec::with_capacity(keys.len());
            let mut cursor = self.stream(guard)?;
            while let Some(batch) = cursor.next_batch()? {
                FrameBatch::verify_order(&batch.data, &keys, &mut last)?;
            }
            guard.cache.ordered.store(true, Ordering::Relaxed);
        }
        Ok(())
    }

    /// Borrow up to 1024 rows at a time without materializing the snapshot.
    /// The cursor reads and verifies each frame on demand. A later frame may
    /// fail after successful batches. Use [`Self::cursor`] for all-or-error reads.
    ///
    /// # Errors
    /// Returns [`Error::Unsupported`] for versioned partitions, unsupported queries or missing proof
    /// (see [`Self::prepare_ordered`]). Rejects foreign or unreadable snapshots.
    pub fn stream_batches<'a>(
        &'a self,
        guard: &'a Guard<'_>,
        query: &Query,
    ) -> Result<StreamCursor<'a>> {
        self.check_query(guard, query)?;
        if !guard.cache.ordered.load(Ordering::Relaxed) {
            return Err(Error::Unsupported);
        }
        self.stream(guard)
    }

    // Internal physical order only. Shard scans establish their own global
    // order and validate all frames before returning any result.
    pub(super) fn stream(&self, guard: &Guard<'_>) -> Result<StreamCursor<'_>> {
        Ok(StreamCursor {
            header: &self.header,
            state: self.stream_state(guard)?,
        })
    }

    pub(super) fn stream_state(&self, guard: &Guard<'_>) -> Result<StreamState> {
        self.check_guard(guard)?;
        if self.header.compactable() || self.schema().revision_field.is_some() {
            return Err(Error::Unsupported);
        }
        Ok(StreamState {
            page_start: 0,
            frames: self.frames(guard)?,
            frame: FrameBatch::default(),
            decoded: None,
            expected: guard.usage,
            remaining: usize::try_from(guard.prefix.generation).map_err(|_| Error::Corrupt)?,
            min_bytes: if super::metadata::grouped(self.schema()) {
                16 + self.schema().fields.len() * 54
            } else if self.header.journal() {
                super::journal::frame_size(data::minimum_payload(self.schema())?, 1, 1)?
            } else {
                data::minimum_payload(self.schema())?
            },
            seen: Usage::default(),
            status: Status::Reading,
        })
    }
}

impl BatchCursor for StreamCursor<'_> {
    fn next_batch(&mut self) -> Result<Option<ReadBatch<'_>>> {
        self.state.next(self.header)
    }
}

impl StreamState {
    pub(super) fn next(&mut self, header: &super::Header) -> Result<Option<ReadBatch<'_>>> {
        match self.status {
            Status::Done => return Ok(None),
            Status::Failed => return Err(Error::Corrupt),
            Status::Reading => self.status = Status::Failed,
        }
        if self.frame.exhausted() {
            if !self.frames.advance()? {
                if self.seen != self.expected {
                    return Err(Error::Corrupt);
                }
                self.status = Status::Done;
                return Ok(None);
            }
            let payload = self.frames.payload();
            let schema = &header.schema;
            let pages = super::journal::pages(header, payload)?;
            self.page_start = payload.len() - pages.len();
            self.decoded = None;
            if let std::borrow::Cow::Owned(flat) = super::grouped::flat(schema, pages)? {
                self.decoded = Some(flat);
            }
            let rows = self
                .frame
                .load(schema, self.decoded.as_deref().unwrap_or(pages))?;
            self.seen = self
                .seen
                .extend(schema.fields.len(), rows, payload.len())
                .map_err(|_| Error::Corrupt)?;
            self.remaining = self.remaining.checked_sub(1).ok_or(Error::Corrupt)?;
            // Each remaining frame must be nonempty and fit both admission limits.
            // With no frames left both ranges collapse to exactly zero.
            let rows = self.remaining
                ..=self
                    .remaining
                    .saturating_mul(data::MAX_CELLS / schema.fields.len());
            let bytes = self.remaining.saturating_mul(self.min_bytes)
                ..=self.remaining.saturating_mul(data::MAX_BYTES);
            if !rows.contains(
                &self
                    .expected
                    .rows
                    .checked_sub(self.seen.rows)
                    .ok_or(Error::Corrupt)?,
            ) || !bytes.contains(
                &self
                    .expected
                    .bytes
                    .checked_sub(self.seen.bytes)
                    .ok_or(Error::Corrupt)?,
            ) {
                return Err(Error::Corrupt);
            }
        }
        let batch = self.frame.batch(
            self.decoded
                .as_deref()
                .unwrap_or_else(|| &self.frames.payload()[self.page_start..]),
        )?;
        self.status = Status::Reading;
        Ok(Some(batch))
    }
}
