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
    if !(1..=limit).contains(&count) {
        return Err(Error::Corrupt);
    }
    let (entries, body) =
        <[Origin]>::ref_from_prefix_with_elems(rest, count).map_err(|_| Error::Corrupt)?;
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
        positions(entries, commit, limit, mutable, sorted)?,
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
        let expected = if self.groups == 1 {
            self.checkpoint_rows
        } else {
            0
        };
        if origins.len() as u64 != expected
            || (self.groups == 1 && self.commit != 1 && expected == 0)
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
        let (pages, marks, _) = stream.next(header, payload, None)?;
        let count = data::validate_payload(&header.schema, pages)?;
        stats.update(count, &marks);
        Ok(count)
    })?;
    Ok((usage, header.mutations().then(|| stats.report())))
}
