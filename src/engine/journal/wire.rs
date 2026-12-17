//! MPQ1: a header, receipt table, physical-to-logical permutation and MPG1.
//! All integers are little endian. Frame length and integrity come from Disk.
use super::{Error, QueueOptions, Receipt, Record, Result, Row, compare, data, now};
use zerocopy::{
    FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
    little_endian::{U32, U64},
};

const MAGIC: [u8; 4] = *b"MPQ1";

#[derive(FromBytes, IntoBytes, KnownLayout, Immutable, Unaligned)]
#[repr(C)]
struct Head {
    magic: [u8; 4],
    reorder: U32,
    count: U32,
    rows: U32,
    timestamp: U64,
}

#[derive(FromBytes, IntoBytes, KnownLayout, Immutable, Unaligned)]
#[repr(C)]
struct Entry {
    ticket: U64,
    expires: U64,
    id: [u8; 16],
    hash: [u8; 32],
    rows: U32,
}

pub(in crate::engine) fn frame_size(
    bytes: usize,
    rows: usize,
    submissions: usize,
) -> Result<usize> {
    let len = bytes
        .saturating_add(size_of::<Head>())
        .saturating_add(submissions.saturating_mul(size_of::<Entry>()))
        .saturating_add(rows.saturating_mul(size_of::<U32>()));
    if len > data::MAX_BYTES {
        return Err(Error::Backpressure);
    }
    Ok(len)
}

fn count(value: usize) -> Result<U32> {
    Ok(U32::new(
        u32::try_from(value).map_err(|_| Error::Backpressure)?,
    ))
}

pub(super) fn encode(
    receipts: &mut [Receipt],
    lengths: &[usize],
    indices: &[usize],
    pages: &[u8],
    config: QueueOptions,
    admitted_at: u64,
) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(frame_size(pages.len(), indices.len(), receipts.len())?);
    // A clock rollback after admission must not re-open a previous retry window.
    let timestamp = now()?.max(admitted_at);
    let expires = if let Some(duration) = config.retention {
        let ns = u64::try_from(duration.as_nanos()).map_err(|_| Error::Unsupported)?;
        timestamp
            .checked_add(ns)
            .filter(|&t| t > timestamp)
            .ok_or(Error::Unsupported)?
    } else {
        0
    };
    let head = Head {
        magic: MAGIC,
        reorder: u32::from(config.reorder).into(),
        count: count(receipts.len())?,
        rows: count(indices.len())?,
        timestamp: timestamp.into(),
    };
    out.extend_from_slice(head.as_bytes());
    for (receipt, &len) in receipts.iter_mut().zip(lengths) {
        if receipt.ticket == 0 || receipt.retry_id.is_some() != config.retention.is_some() {
            return Err(Error::ContractMismatch);
        }
        receipt.expires = expires;
        let entry = Entry {
            ticket: receipt.ticket.into(),
            expires: expires.into(),
            id: receipt.retry_id.unwrap_or_default(),
            hash: receipt.hash,
            rows: count(len)?,
        };
        out.extend_from_slice(entry.as_bytes());
    }
    for &i in indices {
        out.extend_from_slice(count(i)?.as_bytes());
    }
    out.extend_from_slice(pages);
    Ok(out)
}

pub(super) struct Group<'a> {
    head: &'a Head,
    entries: &'a [Entry],
    pub(super) positions: &'a [U32],
    pub(super) pages: &'a [u8],
}

impl<'a> Group<'a> {
    pub(super) fn read(schema: &Record, payload: &'a [u8]) -> Result<Self> {
        let (head, rest) = Head::ref_from_prefix(payload).map_err(|_| Error::Corrupt)?;
        let rows = head.rows.get() as usize;
        let count = head.count.get() as usize;
        if head.magic != MAGIC
            || head.reorder.get() > 1
            || (head.reorder.get() == 1 && schema.sort_key.is_empty())
            || count == 0
            || count > rows
            || rows > data::MAX_CELLS / schema.fields.len()
            || payload.len() > data::MAX_BYTES
        {
            return Err(Error::Corrupt);
        }
        let (entries, rest) =
            <[Entry]>::ref_from_prefix_with_elems(rest, count).map_err(|_| Error::Corrupt)?;
        let (positions, pages) =
            <[U32]>::ref_from_prefix_with_elems(rest, rows).map_err(|_| Error::Corrupt)?;
        // Check the embedded row count before indexing into any decoded data.
        if pages.get(..4) != Some(b"MPG1") || pages.get(4..8) != Some(head.rows.as_bytes()) {
            return Err(Error::Corrupt);
        }
        let mut remaining = rows;
        for entry in entries {
            if entry.rows.get() == 0
                || entry.ticket.get() == 0
                || entry.expires != entries[0].expires
                || if entry.expires.get() == 0 {
                    entry.id != [0; 16]
                } else {
                    entry.expires.get() <= head.timestamp.get()
                }
            {
                return Err(Error::Corrupt);
            }
            remaining = remaining
                .checked_sub(entry.rows.get() as usize)
                .ok_or(Error::Corrupt)?;
        }
        if remaining != 0 {
            return Err(Error::Corrupt);
        }
        let mut seen = vec![false; rows];
        for (physical, position) in positions.iter().enumerate() {
            let i = position.get() as usize;
            if i >= rows || seen[i] || (head.reorder.get() == 0 && physical != i) {
                return Err(Error::Corrupt);
            }
            seen[i] = true;
        }
        Ok(Self {
            head,
            entries,
            positions,
            pages,
        })
    }

    pub(super) fn timestamp(&self) -> u64 {
        self.head.timestamp.get()
    }

    pub(super) fn receipts(&self, commit: u64) -> impl Iterator<Item = (Receipt, usize)> {
        self.entries.iter().map(move |entry| {
            let expires = entry.expires.get();
            let receipt = Receipt {
                ticket: entry.ticket.get(),
                commit,
                expires,
                retry_id: (expires != 0).then_some(entry.id),
                hash: entry.hash,
            };
            (receipt, entry.rows.get() as usize)
        })
    }

    pub(super) fn restore(&self, keys: &[usize], rows: Vec<Row>) -> Result<Vec<Row>> {
        if self.head.reorder.get() == 0 {
            return Ok(rows);
        }
        let sorted = rows
            .windows(2)
            .zip(self.positions.windows(2))
            .all(|(pair, positions)| {
                compare(keys, &pair[0], &pair[1])
                    .then_with(|| positions[0].get().cmp(&positions[1].get()))
                    .is_lt()
            });
        if !sorted {
            return Err(Error::Corrupt);
        }
        let mut logical = vec![Vec::new(); rows.len()];
        for (row, pos) in rows.into_iter().zip(self.positions) {
            logical[pos.get() as usize] = row;
        }
        Ok(logical)
    }
}
