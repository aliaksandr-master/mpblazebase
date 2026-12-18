//! Pairwise merge of fixed-length runs. Their boundaries follow from the
//! buffer capacity and row count, so even single-row runs need no directory.
use super::{Error, Position, Result, Row, ShardQuery, ShardWork, data};
use crate::{engine::TableRoot, schema::Record};
use rustix::fs::{AtFlags, Mode, OFlags, openat, unlinkat};
use std::{
    fs::File,
    hash::{BuildHasher, RandomState},
    io::{self, BufReader, BufWriter, Read, Write},
    ops::Range,
    os::unix::fs::FileExt,
};

#[cfg(test)]
#[path = "spill.tests.rs"]
mod tests;

const KEY: usize = 32;
const DIGEST: usize = blake3::OUT_LEN;
const WINDOW: usize = 32 * 1024;
pub(super) const BUFFER_BYTES: usize = 3 * WINDOW;

fn scratch(work: &ShardWork<'_>) -> Result<File> {
    let root = TableRoot::open(work.spill_directory.ok_or(Error::Backpressure)?)?;
    let name = format!(".mpb-sort-{:016x}", RandomState::new().hash_one(()));
    let flags = OFlags::CREATE | OFlags::EXCL | OFlags::RDWR | OFlags::CLOEXEC | OFlags::NOFOLLOW;
    let fd =
        openat(root.directory(), &name, flags, Mode::RUSR | Mode::WUSR).map_err(io::Error::from)?;
    // No data is written while the file has a name. The last close,
    // including process termination, reclaims its blocks.
    unlinkat(root.directory(), &name, AtFlags::empty()).map_err(io::Error::from)?;
    Ok(fd.into())
}

fn digest(slot: usize, body: &[u8]) -> blake3::Hash {
    blake3::Hasher::new()
        .update(&slot.to_le_bytes())
        .update(body)
        .finalize()
}

fn write(file: &mut impl Write, slot: usize, body: &[u8]) -> Result<()> {
    file.write_all(body)?;
    file.write_all(digest(slot, body).as_bytes())?;
    Ok(())
}

// Independent positioned windows for the two sorted ranges in the same file.
struct Input<'a> {
    file: &'a File,
    offset: u64,
}

impl Read for Input<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let n = self.file.read_at(buffer, self.offset)?;
        self.offset += n as u64;
        Ok(n)
    }
}

fn records(file: &File, slots: Range<usize>, size: usize) -> impl Iterator<Item = Result<Vec<u8>>> {
    let input = Input {
        file,
        offset: slots.start as u64 * size as u64,
    };
    let mut reader = BufReader::with_capacity(WINDOW, input.take(slots.len() as u64 * size as u64));
    slots.map(move |slot| read(&mut reader, slot, size))
}

fn read(reader: &mut impl Read, slot: usize, size: usize) -> Result<Vec<u8>> {
    let mut buffer = vec![0; size];
    reader.read_exact(&mut buffer)?;
    let (body, stored) = buffer.split_at(size - DIGEST);
    if digest(slot, body).as_bytes() != stored {
        return Err(Error::Corrupt);
    }
    buffer.truncate(size - DIGEST);
    Ok(buffer)
}

pub(super) struct Runs<'a> {
    work: &'a ShardWork<'a>,
    schema: &'a Record,
    capacity: usize,
    buffer: Vec<(Position, Row)>,
    size: usize,
    file: Option<File>,
    written: usize,
}

impl<'a> Runs<'a> {
    pub(super) fn new(
        work: &'a ShardWork<'a>,
        schema: &'a Record,
        capacity: usize,
    ) -> Result<Self> {
        Ok(Self {
            work,
            schema,
            capacity,
            buffer: Vec::with_capacity(capacity),
            size: KEY + data::minimum_payload(schema)? + DIGEST,
            file: None,
            written: 0,
        })
    }

    pub(super) fn len(&self) -> usize {
        self.written + self.buffer.len()
    }

    pub(super) fn push(&mut self, query: &ShardQuery, position: Position, row: Row) -> Result<()> {
        if self.capacity == 0 {
            return Err(Error::Backpressure);
        }
        if self.buffer.len() == self.capacity {
            // A row outside the best global prefix seen so far can never
            // enter the page. Amortize selection over at least half a run.
            let end = query
                .offset
                .saturating_add(query.limit.unwrap_or(usize::MAX));
            if end <= self.capacity / 2 {
                self.buffer.select_nth_unstable_by_key(end, |pair| pair.0);
                self.buffer.truncate(end);
            } else {
                self.flush(query)?;
            }
        }
        self.buffer.push((position, row));
        Ok(())
    }

    fn flush(&mut self, query: &ShardQuery) -> Result<()> {
        query.check()?;
        if self.work.spill_directory.is_none() {
            return Err(Error::Backpressure);
        }
        // Reserve both the current file and the next merge pass up front.
        if self.len() as u64 * self.size as u64 * 2 > self.work.max_spill_bytes {
            return Err(Error::OutOfSpace);
        }
        let file = match &mut self.file {
            Some(file) => file,
            None => self.file.insert(scratch(self.work)?),
        };
        let mut output = BufWriter::with_capacity(WINDOW, file);
        self.buffer.sort_unstable_by_key(|pair| pair.0);
        for (position, row) in self.buffer.drain(..) {
            query.check()?;
            // Big-endian order is exactly Position::cmp, including ties.
            let mut body = Vec::with_capacity(self.size - DIGEST);
            for part in [
                position.time,
                position.route.partition,
                position.route.shard as u64,
                position.ordinal as u64,
            ] {
                body.extend_from_slice(&part.to_be_bytes());
            }
            body.extend(data::encode_rows(
                self.schema,
                &[row],
                self.size - KEY - DIGEST,
            )?);
            write(&mut output, self.written, &body)?;
            self.written += 1;
        }
        output.flush()?;
        Ok(())
    }

    pub(super) fn finish(
        mut self,
        query: &ShardQuery,
        mut emit: impl FnMut(usize, Row) -> Result<()>,
    ) -> Result<()> {
        query.check()?;
        let limit = query.limit.unwrap_or(usize::MAX);
        if self.file.is_none() {
            self.buffer.sort_unstable_by_key(|pair| pair.0);
            for (rank, (_, row)) in self
                .buffer
                .into_iter()
                .skip(query.offset)
                .take(limit)
                .enumerate()
            {
                query.check()?;
                emit(rank, row)?;
            }
            return Ok(());
        }
        self.flush(query)?;
        let mut file = self.file.take().ok_or(Error::Corrupt)?;
        let mut width = self.capacity;
        while width < self.written {
            let next = scratch(self.work)?;
            let mut output = BufWriter::with_capacity(WINDOW, &next);
            for start in (0..self.written).step_by(width * 2) {
                let mid = (start + width).min(self.written);
                let end = (mid + width).min(self.written);
                self.merge(query, &file, &mut output, start..mid, mid..end)?;
            }
            output.flush()?;
            drop(output);
            width *= 2;
            file = next;
        }
        let end = query.offset.saturating_add(limit).min(self.written);
        for (rank, body) in records(&file, query.offset.min(end)..end, self.size).enumerate() {
            query.check()?;
            let body = body?;
            let row = data::decode(self.schema, &body[KEY..])?
                .pop()
                .ok_or(Error::Corrupt)?;
            emit(rank, row)?;
        }
        Ok(())
    }

    fn merge(
        &self,
        query: &ShardQuery,
        input: &File,
        output: &mut impl Write,
        left: Range<usize>,
        right: Range<usize>,
    ) -> Result<()> {
        let start = left.start;
        let end = right.end;
        let mut left = records(input, left, self.size);
        let mut right = records(input, right, self.size);
        let mut a = left.next().transpose()?;
        let mut b = right.next().transpose()?;
        for slot in start..end {
            query.check()?;
            let (head, range) = match (&a, &b) {
                (Some(x), Some(y)) if x[..KEY] > y[..KEY] => (&mut b, &mut right),
                (Some(_), _) => (&mut a, &mut left),
                _ => (&mut b, &mut right),
            };
            write(output, slot, head.as_deref().ok_or(Error::Corrupt)?)?;
            *head = range.next().transpose()?;
        }
        Ok(())
    }
}
