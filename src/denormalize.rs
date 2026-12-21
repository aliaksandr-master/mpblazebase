//! Full refresh of keyed join results on a single local filesystem.
//!
//! The caller pins source snapshots and supplies a fingerprint covering their
//! identities, revisions, visibility (including expiry), schemas and join plan.
//! A refresh streams rows to a new private directory. Only a verified replay
//! may replace CURRENT. Generations and abandoned builds are retained on disk.
//! Callers can keep reading older snapshots across refreshes.
//!
//! ```
//! use mpblaze_base::denormalize::Materialized;
//!
//! # fn main() -> mpblaze_base::Result<()> {
//! let root = tempfile::tempdir()?;
//! let mut view = Materialized::open(root.path())?;
//! // Bind the actual sources and query in a production application.
//! let coverage = *blake3::hash(b"trades@5+venues@8;inner-v1").as_bytes();
//! let joined = [Ok((b"trade-1".to_vec(), b"venue-7".to_vec()))];
//! view.refresh(coverage, joined)?;
//! let pinned = view.current(coverage)?;
//! assert_eq!(pinned.rows().get(b"trade-1"), Some(b"venue-7".as_slice()));
//! # Ok(())
//! # }
//! ```

use crate::{
    Error, Key, Result, Value,
    kv::{self, Change, Snapshot, Store},
    manifest::{checked, publish, sync},
};
use std::{
    fs::{self, File},
    path::{Path, PathBuf},
};
use zerocopy::{FromBytes, Immutable, IntoBytes, little_endian::U64};

const MAGIC: [u8; 8] = *b"MPJOIN01";
const CURRENT: &str = "CURRENT";
const BATCH_ROWS: usize = 1024;

#[derive(Clone, Copy, PartialEq, Eq, FromBytes, IntoBytes, Immutable)]
#[repr(C)]
struct Manifest {
    magic: [u8; 8],
    id: U64,
    previous: U64,
    predecessor: [u8; 32],
    fingerprint: [u8; 32],
    digest: [u8; 32],
}

impl Manifest {
    const EMPTY: Self = Self {
        magic: MAGIC,
        id: U64::ZERO,
        previous: U64::ZERO,
        predecessor: [0; 32],
        fingerprint: [0; 32],
        digest: [0; 32],
    };

    fn read(path: &Path) -> Result<Self> {
        let bytes = checked::<{ size_of::<Self>() }>(path)?;
        let head = Self::read_from_bytes(&bytes).map_err(|_| Error::Corrupt)?;
        if head.magic != MAGIC || (head != Self::EMPTY && head.id <= head.previous) {
            return Err(Error::Corrupt);
        }
        Ok(head)
    }

    fn location(self, root: &Path) -> PathBuf {
        root.join(format!("join-{:016x}", self.id.get()))
    }

    fn binding(self) -> Vec<u8> {
        [MAGIC.as_slice(), self.id.as_bytes(), &self.fingerprint].concat()
    }

    fn load(self, root: &Path) -> Result<Generation> {
        let location = self.location(root);
        kv::require_existing(&location)?;
        if Self::read(&location.join("JOIN"))? != self {
            return Err(Error::Corrupt);
        }
        let rows = Store::open_bound(location, &self.binding())?;
        if digest(&rows) != self.digest {
            return Err(Error::Corrupt);
        }
        Ok(Generation {
            manifest: self,
            rows: rows.snapshot(),
        })
    }

    fn parent(self, root: &Path) -> Result<Self> {
        let path = Self {
            id: self.previous,
            ..Self::EMPTY
        }
        .location(root)
        .join("JOIN");
        let parent = Self::read(&path)?;
        if parent.id != self.previous
            || blake3::hash(parent.as_bytes()).as_bytes() != &self.predecessor
        {
            return Err(Error::Corrupt);
        }
        Ok(parent)
    }
}

/// A pinned immutable generation. Clones share the in-memory rows.
#[derive(Clone)]
pub struct Generation {
    manifest: Manifest,
    rows: Snapshot,
}

impl Generation {
    /// Local generation number. Interrupted builds can leave gaps.
    #[must_use]
    pub fn id(&self) -> u64 {
        self.manifest.id.get()
    }

    /// The caller-supplied dependency and coverage fingerprint.
    #[must_use]
    pub fn fingerprint(&self) -> [u8; 32] {
        self.manifest.fingerprint
    }

    /// Published join rows, ordered by the result key.
    #[must_use]
    pub fn rows(&self) -> &Snapshot {
        &self.rows
    }
}

/// Exclusive owner of a full-refresh materialization.
pub struct Materialized {
    root: PathBuf,
    _owner: File,
    current: Option<Generation>,
    uncertain: bool,
}

impl Materialized {
    /// Open a dedicated directory and verify the current generation.
    ///
    /// # Errors
    /// Fails for a busy directory, corrupt or missing published data, or I/O errors.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        if !path.try_exists()? {
            fs::create_dir(path)?;
        }
        let root = path.canonicalize()?;
        let owner = File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .open(root.join("join.lock"))?;
        owner.try_lock().map_err(std::io::Error::from)?;
        let path = root.join(CURRENT);
        if !path.try_exists()? {
            for entry in fs::read_dir(&root)? {
                let name = entry?.file_name();
                if name != "join.lock" && name != "CURRENT.next" {
                    return Err(Error::Corrupt);
                }
            }
            publish(&path, Manifest::EMPTY.as_bytes())?;
        }
        sync(&root)?;
        sync(root.parent().ok_or(Error::ContractMismatch)?)?;
        let head = Manifest::read(&path)?;
        let current = if head == Manifest::EMPTY {
            None
        } else {
            Some(head.load(&root)?)
        };
        Ok(Self {
            root,
            _owner: owner,
            current,
            uncertain: false,
        })
    }

    fn latest(&self) -> Result<&Generation> {
        if self.uncertain {
            return Err(Error::UnknownOutcome);
        }
        self.current.as_ref().ok_or(Error::InvalidSnapshot)
    }

    /// Select only a current result with exactly the requested coverage.
    ///
    /// # Errors
    /// Missing or stale coverage returns an invalid snapshot. An uncertain
    /// publication must be reconciled by reopening the directory.
    pub fn current(&self, fingerprint: [u8; 32]) -> Result<Generation> {
        let current = self.latest()?;
        if current.fingerprint() != fingerprint {
            return Err(Error::InvalidSnapshot);
        }
        Ok(current.clone())
    }

    /// Fetch a named historical generation with its original provenance.
    /// Only predecessors reachable from the published manifest are visible.
    ///
    /// # Errors
    /// Fails if unpublished, corrupt, unavailable or awaiting reconciliation.
    pub fn generation(&self, id: u64) -> Result<Generation> {
        let latest = self.latest()?;
        if latest.id() == id {
            return Ok(latest.clone());
        }
        let mut head = latest.manifest;
        while id != 0 && head.previous.get() >= id {
            head = head.parent(&self.root)?;
            if head.id.get() == id {
                return head.load(&self.root);
            }
        }
        Err(Error::InvalidSnapshot)
    }

    /// Build a complete replacement from one pinned input set. Each output
    /// row needs a unique binary key, including every distinct join match.
    ///
    /// # Errors
    /// Input failures, duplicate keys, invalid rows and storage errors abort
    /// the build. Reopen after an uncertain manifest publication.
    pub fn refresh(
        &mut self,
        fingerprint: [u8; 32],
        rows: impl IntoIterator<Item = Result<(Key, Value)>>,
    ) -> Result<Generation> {
        if self.uncertain {
            return Err(Error::UnknownOutcome);
        }
        let previous = self
            .current
            .as_ref()
            .map_or(Manifest::EMPTY, |g| g.manifest);
        let mut head = Manifest {
            previous: previous.id,
            id: previous.id,
            predecessor: *blake3::hash(previous.as_bytes()).as_bytes(),
            fingerprint,
            ..Manifest::EMPTY
        };
        let path = loop {
            head.id = head
                .id
                .get()
                .checked_add(1)
                .ok_or(Error::OutOfSpace)?
                .into();
            let path = head.location(&self.root);
            if !path.try_exists()? {
                fs::create_dir(&path)?;
                break path;
            }
        };
        let mut store = Store::open_bound(&path, &head.binding())?;
        write_rows(&mut store, rows)?;
        head.digest = digest(&store);
        drop(store);
        publish(&path.join("JOIN"), head.as_bytes())?;
        let verified = head.load(&self.root)?;
        sync(&self.root)?;
        self.uncertain = true;
        publish(&self.root.join(CURRENT), head.as_bytes()).map_err(|_| Error::UnknownOutcome)?;
        self.current = Some(verified.clone());
        self.uncertain = false;
        Ok(verified)
    }
}

fn digest(rows: &Store) -> [u8; 32] {
    let mut hash = blake3::Hasher::new();
    hash.update(&rows.identity());
    hash.update(&rows.revision().to_le_bytes());
    for (key, value) in rows.iter() {
        for bytes in [key, value] {
            hash.update(&(bytes.len() as u64).to_le_bytes());
            hash.update(bytes);
        }
    }
    *hash.finalize().as_bytes()
}

fn write_rows(
    store: &mut Store,
    rows: impl IntoIterator<Item = Result<(Key, Value)>>,
) -> Result<()> {
    let mut batch = Vec::new();
    let mut bytes = 0;
    for row in rows {
        let (key, value) = row?;
        let charge = Change::Put(&key, &value).charge();
        if !batch.is_empty() && (batch.len() == BATCH_ROWS || charge > kv::LIMIT - bytes) {
            flush(store, &batch)?;
            batch.clear();
            bytes = 0;
        }
        if charge > kv::LIMIT {
            return Err(Error::Backpressure);
        }
        if store.get(&key).is_some() {
            return Err(Error::Conflict);
        }
        bytes += charge;
        batch.push((key, value));
    }
    if !batch.is_empty() {
        flush(store, &batch)?;
    }
    Ok(())
}

fn flush(store: &mut Store, batch: &[(Key, Value)]) -> Result<()> {
    let changes: Vec<_> = batch
        .iter()
        .map(|(key, value)| Change::Put(key, value))
        .collect();
    store.write(&changes)?;
    Ok(())
}

#[cfg(test)]
#[path = "denormalize.tests.rs"]
mod tests;
