//! An opt-in, late-error cursor for physically ordered Trade files.
use super::{Columns, PageCursor, Partition, columns::PAGE_ROWS, exact, take};
use crate::{
    Error, Result,
    concurrency::Snapshots,
    engine::{Cell, data::FrameBatch, scan::BATCH_ROWS, streaming::StreamState},
};
use std::time::Instant;

#[cfg(test)]
#[path = "stream.state.tests.rs"]
mod tests;

#[derive(Default)]
pub(super) struct Session {
    legacy: Option<PageCursor>,
    stream: Option<Box<Stream>>,
    token: u64,
}

struct Stream {
    state: StreamState,
    last: Vec<Cell>,
    remaining: usize,
    limit: usize,
    timestamps: bool,
}

impl Session {
    pub(super) fn legacy(&mut self) -> Result<&mut Option<PageCursor>> {
        if self.stream.is_some() {
            return Err(Error::Conflict);
        }
        Ok(&mut self.legacy)
    }

    pub(super) fn invoke(&mut self, file: &Partition, op: &str, input: &[u8]) -> Result<Vec<u8>> {
        let start = Instant::now();
        let mut current = if op == "stream" {
            if self.stream.is_some() || self.legacy.is_some() {
                return Err(Error::Conflict);
            }
            Box::new(Stream::open(file, input)?)
        } else {
            if u64::from_le_bytes(exact(input)?) != self.token {
                return Err(Error::InvalidSnapshot);
            }
            // Only a valid owner can take the pin. A late error drops it.
            let active = self.stream.take().ok_or(Error::InvalidSnapshot)?;
            if op == "cancel" {
                return Ok(Vec::new());
            }
            active
        };
        let page = current.read(file)?;
        let token = if current.remaining == 0 {
            0
        } else {
            self.token = self.token.checked_add(1).ok_or(Error::Backpressure)?;
            self.token
        };
        let width = if current.timestamps { 32u32 } else { 24 };
        let count = u32::try_from(page.len()).map_err(|_| Error::Corrupt)?;
        let mut out = Vec::with_capacity(24 + page.len() * width as usize + page.len().div_ceil(8));
        out.extend(token.to_le_bytes());
        out.extend(count.to_le_bytes());
        out.extend(width.to_le_bytes());
        out.extend([0; 8]);
        page.encode_stream(&mut out);
        if token != 0 {
            self.stream = Some(current);
        }
        let nanos = u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX);
        out[16..24].copy_from_slice(&nanos.to_le_bytes());
        Ok(out)
    }
}

impl Stream {
    fn open(file: &Partition, mut input: &[u8]) -> Result<Self> {
        let limit = u32::from_le_bytes(take(&mut input)?) as usize;
        let [times] = exact(input)?;
        if !(BATCH_ROWS..=PAGE_ROWS).contains(&limit) || times > 1 {
            return Err(Error::ContractMismatch);
        }
        let guard = file.snapshot()?;
        Ok(Self {
            state: file.stream_state(&guard)?,
            last: Vec::new(),
            remaining: guard.usage.rows,
            limit,
            timestamps: times == 1,
        })
    }

    fn read(&mut self, file: &Partition) -> Result<Columns> {
        let mut page = Columns::page(self.remaining.min(self.limit), self.timestamps);
        // Keep native batches intact. Never peek into the next frame when
        // there is insufficient room for a full batch on this page.
        while self.remaining > 0 && self.limit - page.len() >= BATCH_ROWS {
            let mut batch = self.state.next(&file.header)?.ok_or(Error::Corrupt)?.data;
            FrameBatch::verify_order(&batch, &[0], &mut self.last)?;
            self.remaining = self
                .remaining
                .checked_sub(batch.rows)
                .ok_or(Error::Corrupt)?;
            if !self.timestamps {
                batch.columns.truncate(2);
            }
            page.append(batch)?;
        }
        if self.remaining == 0 && self.state.next(&file.header)?.is_some() {
            return Err(Error::Corrupt);
        }
        Ok(page)
    }
}
