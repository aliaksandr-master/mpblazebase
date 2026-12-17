//! Visible contributions, in the order used to assign group IDs.
use crate::{
    Error, Result,
    engine::{data::MAX_CELLS, disk::saved::LIMIT, index::Catalog},
    mutation::Version,
};
use std::{
    borrow::Cow,
    collections::{BTreeSet, HashMap, hash_map::Entry},
};
use zerocopy::{
    FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
    little_endian::{U16, U32, U64},
};

#[cfg(test)]
#[path = "ledger.tests.rs"]
mod tests;

const MAGIC: [u8; 4] = *b"MPL1";

#[derive(FromBytes, IntoBytes, KnownLayout, Immutable, Unaligned)]
#[repr(C)]
struct Head {
    magic: [u8; 4],
    rows: U32,
    state_bytes: U32,
}

#[derive(
    Clone, Copy, Eq, PartialEq, Hash, FromBytes, IntoBytes, KnownLayout, Immutable, Unaligned,
)]
#[repr(C)]
struct Origin {
    commit: U64,
    operation: U32,
}

impl From<Version> for Origin {
    fn from(token: Version) -> Self {
        Self {
            commit: token.commit_seq.into(),
            operation: token.op_index.into(),
        }
    }
}

#[derive(Clone, Copy, FromBytes, IntoBytes, KnownLayout, Immutable, Unaligned)]
#[repr(C)]
struct Contribution {
    origin: Origin,
    revision: U64,
    group: U16,
}

pub(super) struct Ledger<'a> {
    rows: Cow<'a, [Contribution]>,
    index: HashMap<Origin, u32>,
    groups: u32,
}

pub(super) struct Delta {
    pub(super) dirty: BTreeSet<u32>,
    pub(super) pending: Vec<usize>,
    pub(super) added: usize,
    pub(super) removed: usize,
}

fn split(bytes: &[u8]) -> Result<(&[Contribution], &[u8])> {
    let (head, rest) = Head::ref_from_prefix(bytes).map_err(|_| Error::Corrupt)?;
    let count = head.rows.get() as usize;
    if bytes.len() > LIMIT || head.magic != MAGIC || count > MAX_CELLS {
        return Err(Error::Corrupt);
    }
    let (rows, states) =
        <[Contribution]>::ref_from_prefix_with_elems(rest, count).map_err(|_| Error::Corrupt)?;
    if states.len() != head.state_bytes.get() as usize {
        return Err(Error::Corrupt);
    }
    Ok((rows, states))
}

impl<'a> Ledger<'a> {
    pub(super) fn new() -> Self {
        Self {
            rows: Cow::Owned(Vec::new()),
            index: HashMap::new(),
            groups: 0,
        }
    }

    fn register(&mut self, row: &Contribution) -> Result<()> {
        let group = u32::from(row.group.get());
        if group > self.groups
            || row.origin.commit.get() == 0
            || row.origin.operation.get() as usize >= MAX_CELLS
        {
            return Err(Error::Corrupt);
        }
        let pos = u32::try_from(self.index.len()).map_err(|_| Error::Backpressure)?;
        let Entry::Vacant(slot) = self.index.entry(row.origin) else {
            return Err(Error::Corrupt);
        };
        slot.insert(pos);
        if group == self.groups {
            self.groups += 1;
        }
        Ok(())
    }

    pub(super) fn push(&mut self, token: Version, group: u32) -> Result<()> {
        if self.rows.len() >= MAX_CELLS {
            return Err(Error::Backpressure);
        }
        let row = Contribution {
            origin: token.into(),
            revision: token.revision.into(),
            group: u16::try_from(group)
                .map_err(|_| Error::Backpressure)?
                .into(),
        };
        self.register(&row)?;
        self.rows.to_mut().push(row);
        Ok(())
    }

    pub(super) fn encode(self, states: &[u8]) -> Result<Vec<u8>> {
        drop(self.index);
        let prefix = size_of::<Head>() + self.rows.as_bytes().len();
        if prefix.saturating_add(states.len()) > LIMIT {
            return Err(Error::Backpressure);
        }
        let head = Head {
            magic: MAGIC,
            rows: u32::try_from(self.rows.len())
                .map_err(|_| Error::Backpressure)?
                .into(),
            state_bytes: u32::try_from(states.len())
                .map_err(|_| Error::Backpressure)?
                .into(),
        };
        let mut bytes = Vec::with_capacity(prefix + states.len());
        bytes.extend_from_slice(head.as_bytes());
        bytes.extend_from_slice(self.rows.as_bytes());
        bytes.extend_from_slice(states);
        Ok(bytes)
    }

    // Exact hits already verified every contribution when trusting the record digest.
    pub(super) fn states(bytes: &[u8]) -> Result<&[u8]> {
        Ok(split(bytes)?.1)
    }

    pub(super) fn decode(bytes: &'a [u8]) -> Result<(Self, &'a [u8])> {
        let (rows, states) = split(bytes)?;
        let mut ledger = Self {
            rows: Cow::Borrowed(rows),
            index: HashMap::with_capacity(rows.len()),
            groups: 0,
        };
        for row in rows {
            ledger.register(row)?;
        }
        Ok((ledger, states))
    }

    // Call only after the record has been verified against its exact source.
    // Surviving operations normally form a subsequence of the original scan.
    // New commits cannot be members of the stored prefix. If ties reordered
    // older tokens, discard this pass and match them through a full index.
    pub(super) fn changes(
        bytes: &'a [u8],
        through: u64,
        catalog: &Catalog,
    ) -> Result<(Delta, &'a [u8])> {
        let (rows, states) = split(bytes)?;
        let mut next = 0;
        let result = Self::compare(rows, catalog, |token| {
            if token.commit_seq > through {
                return Ok(None);
            }
            let origin = Origin::from(token);
            while let Some(row) = rows.get(next) {
                next += 1;
                if row.origin == origin && row.revision.get() == token.revision {
                    return Ok(Some(next - 1));
                }
            }
            Err(Error::InvalidSnapshot)
        });
        let delta = match result {
            Err(Error::InvalidSnapshot) => Self::decode(bytes)?.0.reconcile(catalog)?,
            other => other?,
        };
        Ok((delta, states))
    }

    pub(super) fn reconcile(&self, catalog: &Catalog) -> Result<Delta> {
        Self::compare(&self.rows, catalog, |token| {
            Ok(self
                .index
                .get(&token.into())
                .map(|&i| i as usize)
                .filter(|&i| self.rows[i].revision.get() == token.revision))
        })
    }

    fn compare(
        rows: &[Contribution],
        catalog: &Catalog,
        mut find: impl FnMut(Version) -> Result<Option<usize>>,
    ) -> Result<Delta> {
        if catalog.by_sort.len() > MAX_CELLS {
            return Err(Error::Backpressure);
        }
        // A verified directory has one immutable origin per physical row.
        // Check the permutation for repeats even when all contributions are new.
        let extent = catalog
            .pages
            .last()
            .map_or(0, |p| p.first_row + u64::from(p.rows.get()));
        let extent = usize::try_from(extent).map_err(|_| Error::Corrupt)?;
        let mut visited = vec![0_u8; extent.div_ceil(8)];
        let mut retained = vec![false; rows.len()];
        let mut groups = Vec::with_capacity(catalog.by_sort.len());
        let mut added = 0;
        for &pos in &catalog.by_sort {
            if pos >= extent {
                return Err(Error::Corrupt);
            }
            let byte = &mut visited[pos / 8];
            let bit = 1 << (pos % 8);
            if *byte & bit != 0 {
                return Err(Error::Corrupt);
            }
            *byte |= bit;
            let token = catalog.version(pos)?;
            let previous = find(token)?;
            if let Some(i) = previous {
                retained[i] = true;
                groups.push(Some(rows[i].group.get()));
            } else {
                groups.push(None);
                added += 1;
            }
        }

        // A missing member invalidates its whole group, including earlier survivors.
        let mut dirty = BTreeSet::new();
        let mut invalid = vec![false; usize::from(u16::MAX) + 1];
        let mut removed = 0;
        for (row, present) in rows.iter().zip(retained) {
            if !present {
                let group = row.group.get();
                if !std::mem::replace(&mut invalid[usize::from(group)], true) {
                    dirty.insert(u32::from(group));
                }
                removed += 1;
            }
        }
        let pending = catalog
            .by_sort
            .iter()
            .zip(groups)
            .filter_map(|(&pos, group)| {
                group
                    .is_none_or(|id| invalid[usize::from(id)])
                    .then_some(pos)
            })
            .collect();
        Ok(Delta {
            dirty,
            pending,
            added,
            removed,
        })
    }
}
