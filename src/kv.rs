//! Ordered binary keys with durable, atomic local batches.
//!
//! The directory owns one writer. Each strict append publishes a complete
//! batch. Reads borrow the latest visible entries and never seek the log.
//! Open replays the active segments. Use [`Store::compact`](crate::kv::Store::compact) to checkpoint.

use crate::{Error, Result, engine::Partition};
use std::{
    collections::{BTreeMap, HashSet},
    ops::Bound::{Excluded, Included},
    path::Path,
    sync::Arc,
};

mod disk;
use disk::Directory;

#[cfg(test)]
#[path = "kv.tests.rs"]
mod tests;

/// One mutation. Empty values are distinct from deleted keys.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Change<'a> {
    Put(&'a [u8], &'a [u8]),
    Delete(&'a [u8]),
}

impl<'a> Change<'a> {
    #[must_use]
    pub const fn key(self) -> &'a [u8] {
        match self {
            Self::Put(key, _) | Self::Delete(key) => key,
        }
    }
    fn value(self) -> Option<&'a [u8]> {
        match self {
            Self::Put(_, v) => Some(v),
            Self::Delete(_) => None,
        }
    }
    pub(super) fn charge(self) -> usize {
        self.key()
            .len()
            .saturating_add(self.value().map_or(0, <[u8]>::len))
            .saturating_add(128)
    }
}

/// How a keyed merge handles existing and absent values.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Merge {
    Insert,
    Update,
    Upsert,
}

pub(super) const LIMIT: usize = 32 * 1024 * 1024;
pub(super) const ROW_LIMIT: usize = 100_000;
pub(super) fn validate(changes: &[Change<'_>]) -> Result<usize> {
    if changes.is_empty() {
        return Err(Error::ContractMismatch);
    }
    if changes.len() > ROW_LIMIT {
        return Err(Error::Backpressure);
    }
    let mut keys = HashSet::with_capacity(changes.len());
    let mut size = 0_usize;
    for &change in changes {
        let key = change.key();
        if key.is_empty() || key.len() > usize::from(u16::MAX) {
            return Err(Error::ContractMismatch);
        }
        if !keys.insert(key) {
            return Err(Error::Conflict);
        }
        size = size.saturating_add(change.charge());
        if size > LIMIT {
            return Err(Error::Backpressure);
        }
    }
    Ok(size)
}

type Data = BTreeMap<Vec<u8>, Arc<[u8]>>;

/// Immutable view of one local store. Values are shared across generations.
#[derive(Clone, Default)]
pub struct Snapshot {
    data: Arc<Data>,
    history: [u8; 32],
    revision: u64,
    bytes: usize,
}

impl Snapshot {
    /// Last published batch. Compaction preserves this number.
    #[must_use]
    pub const fn revision(&self) -> u64 {
        self.revision
    }

    /// Bytes in live keys and values, excluding allocation overhead.
    #[must_use]
    pub const fn payload_bytes(&self) -> usize {
        self.bytes
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.data.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.data.is_empty()
    }

    #[must_use]
    pub fn get(&self, key: &[u8]) -> Option<&[u8]> {
        self.data.get(key).map(AsRef::as_ref)
    }

    /// Preserve request order, duplicate keys and misses.
    #[must_use]
    pub fn multi_get(&self, keys: &[&[u8]]) -> Vec<Option<&[u8]>> {
        keys.iter().map(|key| self.get(key)).collect()
    }

    /// Bytewise ascending key order.
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = (&[u8], &[u8])> {
        self.data.iter().map(|(k, v)| (k.as_slice(), v.as_ref()))
    }

    /// Half-open range. Inverted bounds return no entries.
    pub fn range<'a>(
        &'a self,
        start: &[u8],
        end: &[u8],
    ) -> impl DoubleEndedIterator<Item = (&'a [u8], &'a [u8])> + use<'a> {
        self.data
            .range::<[u8], _>((Included(start.min(end)), Excluded(end)))
            .map(|(k, v)| (k.as_slice(), v.as_ref()))
    }

    fn apply(&mut self, change: Change<'_>) {
        let map = Arc::make_mut(&mut self.data);
        let key = change.key();
        let old = match change {
            Change::Put(_, v) => {
                self.bytes += key.len() + v.len();
                map.insert(key.to_vec(), Arc::from(v))
            }
            Change::Delete(_) => map.remove(key),
        };
        if let Some(value) = old {
            self.bytes -= key.len() + value.len();
        }
    }
}

/// Exclusive owner of an embedded keyed store. Dereferences to the last
/// acknowledged snapshot. Reopen after an unknown write outcome to reconcile.
pub struct Store {
    view: Snapshot,
    active: Partition,
    dir: Directory,
    used: usize,
    failed: bool,
}

impl std::ops::Deref for Store {
    type Target = Snapshot;
    fn deref(&self) -> &Snapshot {
        &self.view
    }
}

impl Store {
    /// Create a directory or recover all committed segments.
    ///
    /// # Errors
    /// Fails for a busy, corrupt, incompatible or unsupported directory.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_bound(path, b"mpblaze/kv/v1")
    }

    /// Bind an engine or schema descriptor permanently to this directory.
    ///
    /// # Errors
    /// As for [`Self::open`]. A changed descriptor fails before replay.
    pub fn open_bound(path: impl AsRef<Path>, descriptor: &[u8]) -> Result<Self> {
        let (dir, active, view, used) = Directory::open(path.as_ref(), descriptor)?;
        Ok(Self {
            dir,
            active,
            view,
            used,
            failed: false,
        })
    }

    /// Hold a view across writes. The first subsequent mutation copies the key directory.
    #[must_use]
    pub fn snapshot(&self) -> Snapshot {
        self.view.clone()
    }

    /// # Errors
    /// As for [`Self::write`].
    pub fn put(&mut self, key: &[u8], value: &[u8]) -> Result<u64> {
        self.write(&[Change::Put(key, value)])
    }

    /// # Errors
    /// As for [`Self::write`].
    pub fn delete(&mut self, key: &[u8]) -> Result<u64> {
        self.write(&[Change::Delete(key)])
    }

    /// Publish only if the current value (or absence) matches.
    ///
    /// # Errors
    /// A failed precondition returns [`Error::Conflict`]. See [`Self::write`].
    pub fn compare_exchange(&mut self, change: Change<'_>, expected: Option<&[u8]>) -> Result<u64> {
        if self.get(change.key()) != expected {
            return Err(Error::Conflict);
        }
        self.write(&[change])
    }

    /// Merge one input batch. Insert rejects matches, update rejects missing keys.
    ///
    /// # Errors
    /// Rejects ambiguous keys or failed preconditions before publication.
    pub fn merge(&mut self, changes: &[Change<'_>], mode: Merge) -> Result<u64> {
        for &c in changes {
            match mode {
                Merge::Insert if c.value().is_none() || self.get(c.key()).is_some() => {
                    return Err(Error::Conflict);
                }
                Merge::Update if self.get(c.key()).is_none() => return Err(Error::Conflict),
                _ => {}
            }
        }
        self.write(changes)
    }

    /// Publish up to 100,000 distinct keys and 32 MiB including row charges.
    ///
    /// # Errors
    /// Rejects empty or oversized keys, empty batches and duplicate destinations.
    /// On a storage failure, the last acknowledged snapshot remains readable.
    /// Reopen before retrying a write with an uncertain outcome.
    pub fn write(&mut self, changes: &[Change<'_>]) -> Result<u64> {
        if self.failed {
            return Err(Error::UnknownOutcome);
        }
        let bytes = validate(changes)?;
        let revision = self.revision().checked_add(1).ok_or(Error::OutOfSpace)?;
        self.failed = true;
        if self.used.saturating_add(bytes) > disk::SEGMENT {
            self.view.history = self.digest_active()?;
            self.active = self.dir.rotate()?;
            self.used = 0;
        }
        disk::append(&self.active, changes, revision)?;
        self.used += bytes;
        for &change in changes {
            self.view.apply(change);
        }
        self.view.revision = revision;
        self.failed = false;
        Ok(revision)
    }

    /// Replace the replay chain with a verified checkpoint of the current view.
    /// Old files are retained for offline reclamation.
    ///
    /// # Errors
    /// Fails if publication or validation fails. Reopen before further writes.
    pub fn compact(&mut self) -> Result<()> {
        if self.failed {
            return Err(Error::UnknownOutcome);
        }
        self.failed = true;
        (self.active, self.used, self.view.history) = self.dir.checkpoint(&self.view, ROW_LIMIT)?;
        self.failed = false;
        Ok(())
    }
}

impl Store {
    fn digest_active(&self) -> Result<[u8; 32]> {
        crate::manifest::extend(self.view.history, &self.active)
    }
    pub(crate) fn digest(&self) -> Result<[u8; 32]> {
        if self.failed {
            return Err(Error::UnknownOutcome);
        }
        self.digest_active()
    }

    pub(crate) const fn contract(&self) -> [u8; 32] {
        self.dir.contract()
    }
    /// Stable identity of this directory across checkpoints.
    #[must_use]
    pub const fn identity(&self) -> [u8; 16] {
        self.dir.identity()
    }
}

pub(crate) fn require_existing(path: &Path) -> Result<()> {
    if path.join("HEAD").is_file() {
        Ok(())
    } else {
        Err(Error::Corrupt)
    }
}
