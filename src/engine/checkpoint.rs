//! A compacted first frame carries original operation positions. A physical
//! rewrite changes neither those positions nor the sequence of later commits.
use super::{
    Disk, Header, Usage, checked_prefix, coverage, data,
    delta::{self, Mark},
    disk::{Backend, Frames},
    journal,
};
use crate::{Error, Result, maintenance::Diagnostic};
use zerocopy::{
    FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
    little_endian::{U32, U64},
};

#[cfg(test)]
#[path = "checkpoint.tests.rs"]
mod tests;

const MAGIC: [u8; 4] = *b"MPC1";
const SORTED: [u8; 4] = *b"MPS1";
const TTL: [u8; 4] = *b"MPT1";
type Position = (u64, u32);
type Decoded<'a> = (&'a [u8], Vec<Mark>, Vec<Position>);

#[derive(FromBytes, IntoBytes, KnownLayout, Immutable, Unaligned)]
#[repr(C)]
struct Head {
    magic: [u8; 4],
    count: U32,
}

#[derive(FromBytes, IntoBytes, KnownLayout, Immutable, Unaligned)]
#[repr(C)]
struct Origin {
    commit: U64,
    operation: U32,
}

pub(super) fn prefix_size(count: usize) -> usize {
    size_of::<Head>() + count * size_of::<Origin>()
}

pub(super) fn encode(origins: &[Position], inner: &[u8]) -> Result<Vec<u8>> {
    envelope(MAGIC, origins, inner)
}

pub(super) fn encode_ttl(metadata: &[u8], origins: &[Position], inner: &[u8]) -> Result<Vec<u8>> {
    let len = 8_usize
        .checked_add(metadata.len())
        .and_then(|n| n.checked_add(prefix_size(origins.len())))
        .and_then(|n| n.checked_add(inner.len()))
        .ok_or(Error::Backpressure)?;
    if len.saturating_add(if origins.is_empty() { 20 } else { 0 }) > data::MAX_BYTES
        || origins.len() > data::MAX_CELLS
        || origins.is_empty() != inner.is_empty()
        || (!inner.is_empty() && !inner.starts_with(b"MPG1") && !inner.starts_with(b"MPM1"))
    {
        return Err(Error::Backpressure);
    }
    let mut bytes = Vec::with_capacity(len);
    bytes.extend_from_slice(&TTL);
    bytes.extend_from_slice(
        &u32::try_from(metadata.len())
            .map_err(|_| Error::Backpressure)?
            .to_le_bytes(),
    );
    bytes.extend_from_slice(metadata);
    bytes.extend_from_slice(
        Head {
            magic: MAGIC,
            count: U32::new(u32::try_from(origins.len()).map_err(|_| Error::Backpressure)?),
        }
        .as_bytes(),
    );
    for &(commit, operation) in origins {
        bytes.extend_from_slice(
            Origin {
                commit: commit.into(),
                operation: operation.into(),
            }
            .as_bytes(),
        );
    }
    bytes.extend_from_slice(inner);
    Ok(bytes)
}

fn ttl_parts(payload: &[u8]) -> Result<Option<(&[u8], &[u8])>> {
    if !payload.starts_with(&TTL) {
        return Ok(None);
    }
    if payload.len() > data::MAX_BYTES {
        return Err(Error::Corrupt);
    }
    let len = u32::from_le_bytes(
        payload
            .get(4..8)
            .ok_or(Error::Corrupt)?
            .try_into()
            .map_err(|_| Error::Corrupt)?,
    ) as usize;
    let end = 8_usize.checked_add(len).ok_or(Error::Corrupt)?;
    let metadata = payload.get(8..end).ok_or(Error::Corrupt)?;
    let inner = payload.get(end..).ok_or(Error::Corrupt)?;
    if !inner.starts_with(&MAGIC) {
        return Err(Error::Corrupt);
    }
    Ok(Some((metadata, inner)))
}

pub(super) fn ttl_metadata(payload: &[u8]) -> Result<Option<&[u8]>> {
    Ok(ttl_parts(payload)?.map(|(metadata, _)| metadata))
}

pub(super) fn encode_archive(origins: &[Position], inner: &[u8]) -> Result<Vec<u8>> {
    envelope(SORTED, origins, inner)
}

fn envelope(magic: [u8; 4], origins: &[Position], inner: &[u8]) -> Result<Vec<u8>> {
    if !(1..=data::MAX_CELLS).contains(&origins.len())
        || inner.len() > data::MAX_BYTES - prefix_size(origins.len())
    {
        return Err(Error::Backpressure);
    }
    let head = Head {
        magic,
        count: U32::new(u32::try_from(origins.len()).map_err(|_| Error::Backpressure)?),
    };
    let mut bytes = Vec::with_capacity(prefix_size(origins.len()) + inner.len());
    bytes.extend_from_slice(head.as_bytes());
    for &(commit, operation) in origins {
        let origin = Origin {
            commit: commit.into(),
            operation: operation.into(),
        };
        bytes.extend_from_slice(origin.as_bytes());
    }
    bytes.extend_from_slice(inner);
    Ok(bytes)
}

// The inner MPG1 has already passed delta::decode, including its row count.
pub(super) fn rows(pages: &[u8]) -> Result<usize> {
    if pages.is_empty() {
        return Ok(0);
    }
    let (page, _) = Head::ref_from_prefix(pages).map_err(|_| Error::Corrupt)?;
    Ok(page.count.get() as usize)
}

fn positions(
    entries: &[Origin],
    through: u64,
    limit: usize,
    mutable: bool,
    sorted: bool,
) -> Result<Vec<Position>> {
    let positions: Vec<_> = entries
        .iter()
        .map(|entry| (entry.commit.get(), entry.operation.get()))
        .collect();
    // MPC1 is already in commit order. MPS1 preserves that order only
    // within ties, so validate a permutation and keep the original mapping.
    let mut ordered;
    let check = if sorted {
        ordered = positions.clone();
        ordered.sort_unstable();
        &ordered
    } else {
        &positions
    };
    let mut last = (0_u64, 0_u32);
    for &current in check {
        if current.0 == 0 || current.0 > through || current.1 as usize >= limit || current <= last {
            return Err(Error::Corrupt);
        }
        // Only versioned checkpoints can discard superseded operations.
        if !mutable && current != (last.0, last.1 + 1) && current != (last.0 + 1, 0) {
            return Err(Error::Corrupt);
        }
        last = current;
    }
    if !mutable && last.0 != through {
        return Err(Error::Corrupt);
    }
    Ok(positions)
}

fn decode<'a>(header: &Header, payload: &'a [u8], commit: u64) -> Result<Decoded<'a>> {
    let ttl = ttl_parts(payload)?;
    if ttl.is_some() && !header.ttl() {
        return Err(Error::Corrupt);
    }
    let payload = ttl.map_or(payload, |(_, inner)| inner);
    let schema = &header.schema;
    let mutable = header.mutations();
    let sorted = payload.starts_with(&SORTED);
    if !sorted && !payload.starts_with(&MAGIC) {
        if !mutable && !payload.starts_with(b"MPG1") {
            return Err(Error::Corrupt);
        }
        let (pages, marks) = delta::decode(schema, payload)?;
        return Ok((pages, marks, Vec::new()));
    }
    if !header.compactable() || (sorted && !header.sealable()) || payload.len() > data::MAX_BYTES {
        return Err(Error::Corrupt);
    }
    let (head, rest) = Head::ref_from_prefix(payload).map_err(|_| Error::Corrupt)?;
    let limit = data::MAX_CELLS / schema.fields.len();
    let count = head.count.get() as usize;
    if count > limit || (count == 0 && ttl.is_none()) {
        return Err(Error::Corrupt);
    }
    let (entries, body) =
        <[Origin]>::ref_from_prefix_with_elems(rest, count).map_err(|_| Error::Corrupt)?;
    if count == 0 {
        return if body.is_empty() {
            Ok((&[], Vec::new(), Vec::new()))
        } else {
            Err(Error::Corrupt)
        };
    }
    if mutable != body.starts_with(b"MPM1") {
        return Err(Error::Corrupt);
    }
    let (pages, marks) = delta::decode(schema, body)?;
    if count != rows(pages)? {
        return Err(Error::Corrupt);
    }
    Ok((
        pages,
        marks,
        positions(entries, commit, limit, mutable || ttl.is_some(), sorted)?,
    ))
}

/// Check placement against the pinned root, including a rewrite of a single
/// commit where the base generation is indistinguishable from an ordinary file.
pub(super) struct Stream {
    pub(super) commit: u64,
    pub(super) groups: u64,
    checkpoint_rows: u64,
    sealed: bool,
}

impl Stream {
    pub(super) fn new(frames: &Frames<impl Backend>) -> Self {
        Self {
            commit: frames.base_generation(),
            groups: 0,
            checkpoint_rows: frames.checkpoint_rows(),
            sealed: frames.sealed(),
        }
    }

    pub(super) fn next<'a>(
        &mut self,
        header: &Header,
        payload: &'a [u8],
        operations: Option<&mut Vec<u32>>,
    ) -> Result<Decoded<'a>> {
        self.commit = self.commit.checked_add(1).ok_or(Error::Corrupt)?;
        self.groups += 1;
        let ttl = payload.starts_with(&TTL);
        if ttl && (!header.ttl() || self.groups != 1) {
            return Err(Error::Corrupt);
        }
        if self.sealed != payload.starts_with(&SORTED) || (self.sealed && self.groups != 1) {
            return Err(Error::Corrupt);
        }
        if !header.compactable() && !header.mutations() {
            return Ok((
                journal::indexed_pages(header, payload, operations)?,
                Vec::new(),
                Vec::new(),
            ));
        }
        let (pages, marks, origins) = decode(header, payload, self.commit)?;
        let expected = if self.groups == 1 && self.checkpoint_rows != super::disk::EMPTY_CHECKPOINT
        {
            self.checkpoint_rows
        } else {
            0
        };
        if origins.len() as u64 != expected
            || (self.groups == 1 && self.commit != 1 && expected == 0 && !ttl)
            || (self.groups == 1 && self.checkpoint_rows == super::disk::EMPTY_CHECKPOINT && !ttl)
            || (header.ttl() && self.groups == 1 && self.checkpoint_rows != 0 && !ttl)
        {
            return Err(Error::Corrupt);
        }
        Ok((pages, marks, origins))
    }
}

pub(super) fn verify(
    disk: &Disk<impl Backend>,
    header: &Header,
) -> Result<(Usage, Option<Diagnostic>)> {
    if let Some(retired) = disk.retired_view() {
        // A crash between root updates can leave two independent chains
        // at the same logical cutoff. Neither is a prefix of the other.
        verify_bank(&retired, header)?;
    }
    verify_bank(disk, header)
}

fn verify_bank(disk: &Disk<impl Backend>, header: &Header) -> Result<(Usage, Option<Diagnostic>)> {
    let mut stream = Stream::new(&disk.frames(disk.prefix())?);
    let mut stats = coverage::Stats::default();
    let usage = checked_prefix(disk, header, |payload| {
        if let Some(metadata) = ttl_metadata(payload)? {
            crate::engine::ttl::validate_metadata(header, metadata)?;
        }
        let (pages, marks, _) = stream.next(header, payload, None)?;
        let count = if pages.is_empty() {
            0
        } else {
            data::validate_payload(&header.schema, pages)?
        };
        stats.update(count, &marks);
        Ok(count)
    })?;
    Ok((usage, header.mutations().then(|| stats.report())))
}
