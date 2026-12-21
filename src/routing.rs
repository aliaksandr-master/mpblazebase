//! Persistent key placement across local directories. The caller supplies
//! the same layout on every open. The catalog binds canonical paths, slots,
//! routing, engine and ordered shard identities. Runtime limits can change.
//!
//! A batch has one commit point per touched shard. Inspect every outcome
//! before deciding whether to retry. Queries borrow independent shard views.
//!
//! ```
//! use mpblaze_base::{kv::Change, routing::{Layout, Limits, Routing, Sharded}};
//! # fn main() -> mpblaze_base::Result<()> {
//! let root = tempfile::tempdir()?;
//! let layout = Layout {
//!     roots: vec![root.path().to_owned()],
//!     slots: vec![0, 0],
//!     routing: Routing::FirstByte,
//! };
//! let mut db = Sharded::open(root.path().join("catalog"), layout, Limits::default())?;
//! for outcome in db.write(&[Change::Put(b"a", b"first"), Change::Put(&[255], b"last")])? {
//!     outcome.result?;
//! }
//! assert_eq!(db.route(&[255])?.slot, 1);
//! assert_eq!(db.get(b"a")?, Some(b"first".as_slice()));
//! # Ok(())
//! # }
//! ```

use crate::{
    Error, Result,
    doc::{Collection, Schema},
    fulltext::{Analyzer, Index},
    kv::{self, Change, Store},
    manifest::{checked, publish, sync},
    timeseries::{Series, Tick},
};
use std::{
    collections::{BTreeMap, HashSet},
    fs::{self, File},
    num::NonZeroUsize,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    thread,
};

#[cfg(test)]
#[path = "routing.tests.rs"]
mod tests;

/// Routes use the same hash and first-byte cuts as the vector engine.
pub use crate::vector::Routing;

#[derive(Clone, Copy)]
enum Engine {
    Kv,
    Documents,
    Text,
    Series(Option<i64>),
}

/// One to 64 slots. Each slot contains an index into the existing local roots.
/// Every root must be used. Time series route on big-endian instrument IDs.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Layout {
    pub roots: Vec<PathBuf>,
    pub slots: Vec<usize>,
    pub routing: Routing,
}

impl Layout {
    fn validate(&mut self, engine: Engine) -> Result<[u8; 32]> {
        let count = self.roots.len();
        if !(1..=64).contains(&self.slots.len())
            || !(1..=self.slots.len()).contains(&count)
            || self.slots.iter().any(|&i| i >= count)
            || (0..count).any(|i| !self.slots.contains(&i))
        {
            return Err(Error::ContractMismatch);
        }
        let mode = match self.routing {
            Routing::Hash => 0,
            Routing::FirstByte => 255,
            Routing::Prefix(n @ 1..=16) => n,
            Routing::Prefix(_) => return Err(Error::ContractMismatch),
        };
        let mut hash = blake3::Hasher::new();
        hash.update(b"mpblaze/routes/v1");
        match engine {
            Engine::Kv => hash.update(b"kv"),
            Engine::Documents => hash.update(b"doc"),
            Engine::Text => hash.update(b"text"),
            Engine::Series(None) => hash.update(b"series"),
            Engine::Series(Some(day)) => hash.update(b"day").update(&day.to_le_bytes()),
        };
        hash.update(&[mode]);
        hash.update(&(count as u64).to_le_bytes());
        let mut seen = HashSet::new();
        for root in &mut self.roots {
            *root = root.canonicalize()?;
            let metadata = root.metadata()?;
            if !metadata.is_dir() || !seen.insert((metadata.dev(), metadata.ino())) {
                return Err(Error::ContractMismatch);
            }
            let path = root.as_os_str().as_encoded_bytes();
            hash.update(&(path.len() as u64).to_le_bytes());
            hash.update(path);
        }
        for &root in &self.slots {
            hash.update(&(root as u64).to_le_bytes());
        }
        Ok(*hash.finalize().as_bytes())
    }

    fn slot(&self, bytes: &[u8]) -> usize {
        let count = self.slots.len();
        let input = match self.routing {
            Routing::FirstByte => return usize::from(bytes[0]) * count / 256,
            Routing::Hash => bytes,
            Routing::Prefix(n) => &bytes[..bytes.len().min(usize::from(n))],
        };
        let mut word = [0; 4];
        word.copy_from_slice(&blake3::hash(input).as_bytes()[..4]);
        u32::from_le_bytes(word) as usize % count
    }
}

/// Per-handle bounds for a dispatch. The caller is one worker. Roots with
/// the same filesystem device ID share one in-flight limit.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Limits {
    pub workers: NonZeroUsize,
    pub io_per_device: NonZeroUsize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            workers: NonZeroUsize::MIN,
            io_per_device: NonZeroUsize::MIN,
        }
    }
}

/// Actual destination for a canonical key.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Route {
    pub slot: usize,
    pub root: usize,
    pub path: PathBuf,
    pub device: u64,
}

/// One independent result. A failure leaves successful siblings committed.
#[derive(Debug)]
pub struct Outcome<T> {
    pub slot: usize,
    pub result: Result<T>,
}

/// Exclusive owner of an immutable layout and all of its local shards.
pub struct Sharded<T> {
    layout: Layout,
    limits: Limits,
    routes: Vec<Route>,
    shards: Vec<T>,
    engine: Engine,
    _owner: File,
}

// Persist the pending binding before creating shards. Only a pending catalog
// may finish creating missing directories. Publishing removes the pending name.
struct Catalog {
    owner: File,
    path: PathBuf,
    creating: bool,
    bound: bool,
    bytes: [u8; 88],
}

impl Catalog {
    fn open(path: &Path, layout: [u8; 32]) -> Result<Self> {
        if !path.try_exists()? {
            fs::create_dir(path)?;
        }
        let path = path.canonicalize()?;
        let owner = File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .open(path.join("routing.lock"))?;
        owner.try_lock().map_err(std::io::Error::from)?;
        let active = path.join("ROUTES");
        let pending = path.join("creating");
        let creating = !active.try_exists()?;
        let bytes: [u8; 88] = if !creating {
            checked(&active)?
        } else if pending.try_exists()? {
            checked(&pending)?
        } else {
            for entry in fs::read_dir(&path)? {
                let name = entry?.file_name();
                if name != "routing.lock" && name != "creating.next" {
                    return Err(Error::Corrupt);
                }
            }
            let mut data = [0; 88];
            data[..8].copy_from_slice(b"MPROUT01");
            getrandom::fill(&mut data[8..24]).map_err(|_| Error::Unsupported)?;
            data[24..56].copy_from_slice(&layout);
            publish(&pending, &data)?;
            data
        };
        if &bytes[..8] != b"MPROUT01" || bytes[24..56] != layout {
            return Err(Error::ContractMismatch);
        }
        // After the identity set is synced, recovery can finish the rename
        // but must no longer create missing shards or change their identities.
        let marker = path.join("BOUND");
        let bound = !creating || marker.try_exists()?;
        if bound && checked::<16>(&marker)? != bytes[8..24] {
            return Err(Error::Corrupt);
        }
        sync(path.parent().ok_or(Error::ContractMismatch)?)?;
        Ok(Self {
            owner,
            path,
            creating,
            bound,
            bytes,
        })
    }

    fn finish(mut self, identities: [u8; 32]) -> Result<File> {
        if self.bound && self.bytes[56..] != identities {
            return Err(Error::ContractMismatch);
        }
        if self.creating {
            let pending = self.path.join("creating");
            if !self.bound {
                self.bytes[56..].copy_from_slice(&identities);
                publish(&pending, &self.bytes)?;
                publish(&self.path.join("BOUND"), &self.bytes[8..24])?;
            }
            fs::rename(pending, self.path.join("ROUTES"))?;
        }
        sync(&self.path)?;
        Ok(self.owner)
    }
}

impl<T> Sharded<T> {
    fn bind(
        path: &Path,
        mut layout: Layout,
        limits: Limits,
        engine: Engine,
        open: impl Fn(&Path, &[u8]) -> Result<T>,
        store: fn(&T) -> &Store,
    ) -> Result<Self> {
        let catalog = Catalog::open(path, layout.validate(engine)?)?;
        let namespace = blake3::hash(catalog.path.as_os_str().as_encoded_bytes()).to_hex();
        let mut identities = blake3::Hasher::new();
        let mut routes = Vec::new();
        let mut shards = Vec::new();
        for (slot, &root) in layout.slots.iter().enumerate() {
            let path = layout.roots[root].join(format!("mpb-{namespace}-{slot:02}"));
            if catalog.bound {
                kv::require_existing(&path)?;
            }
            if path.try_exists()? && !path.symlink_metadata()?.is_dir() {
                return Err(Error::ContractMismatch);
            }
            let mut descriptor = catalog.bytes[..56].to_vec();
            descriptor.extend_from_slice(&(slot as u64).to_le_bytes());
            let shard = open(&path, &descriptor)?;
            let data = store(&shard);
            if catalog.creating && data.revision() != 0 {
                return Err(Error::Corrupt);
            }
            for (key, _) in data.iter() {
                let group = if matches!(engine, Engine::Series(_)) {
                    &key[..8]
                } else {
                    key
                };
                if layout.slot(group) != slot {
                    return Err(Error::Corrupt);
                }
            }
            identities.update(&data.identity());
            let device = path.metadata()?.dev();
            routes.push(Route {
                slot,
                root,
                path,
                device,
            });
            shards.push(shard);
        }
        let owner = catalog.finish(*identities.finalize().as_bytes())?;
        Ok(Self {
            layout,
            limits,
            routes,
            shards,
            engine,
            _owner: owner,
        })
    }

    /// Validated layout with canonical roots.
    #[must_use]
    pub const fn layout(&self) -> &Layout {
        &self.layout
    }

    #[must_use]
    pub const fn limits(&self) -> Limits {
        self.limits
    }

    /// Destinations in slot order.
    #[must_use]
    pub fn routes(&self) -> &[Route] {
        &self.routes
    }

    /// Borrow every shard, in slot order, for cross-shard operations.
    #[must_use]
    pub fn shards(&self) -> &[T] {
        &self.shards
    }

    /// Explain placement without reading data.
    ///
    /// # Errors
    /// Rejects empty keys, keys longer than 65,535 bytes and instrument
    /// keys that are not eight bytes long.
    pub fn route(&self, key: &[u8]) -> Result<&Route> {
        if key.is_empty()
            || key.len() > usize::from(u16::MAX)
            || (matches!(self.engine, Engine::Series(_)) && key.len() != 8)
        {
            return Err(Error::ContractMismatch);
        }
        Ok(&self.routes[self.layout.slot(key)])
    }

    /// Borrow the destination for one key.
    ///
    /// # Errors
    /// As for [`Self::route`].
    pub fn shard(&self, key: &[u8]) -> Result<&T> {
        Ok(&self.shards[self.route(key)?.slot])
    }

    /// Visit every shard with the configured limits. Return outcomes in slot
    /// order, including failures. Do not start nested workers inside the callback.
    pub fn read<R: Send>(&self, query: impl Fn(&Route, &T) -> Result<R> + Sync) -> Vec<Outcome<R>>
    where
        T: Sync,
    {
        dispatch(self.limits, self.routes.iter().zip(&self.shards), query)
    }
}

// Keep disjoint mutable shard borrows in the jobs. Each wave starts at most
// workers-1 threads and leaves one shard to the caller.
fn dispatch<'a, J: Send, R: Send>(
    limits: Limits,
    jobs: impl IntoIterator<Item = (&'a Route, J)>,
    run: impl Fn(&Route, J) -> Result<R> + Sync,
) -> Vec<Outcome<R>> {
    let jobs = jobs.into_iter();
    if limits.workers == NonZeroUsize::MIN {
        return jobs
            .map(|(route, job)| Outcome {
                slot: route.slot,
                result: run(route, job),
            })
            .collect();
    }
    let mut pending: Vec<_> = jobs.collect();
    let mut outcomes = Vec::with_capacity(pending.len());
    while !pending.is_empty() {
        let mut devices = BTreeMap::<u64, usize>::new();
        let mut wave = Vec::new();
        let mut rest = Vec::new();
        for job in pending {
            let count = devices.entry(job.0.device).or_default();
            if wave.len() < limits.workers.get() && *count < limits.io_per_device.get() {
                wave.push(job);
                *count += 1;
            } else {
                rest.push(job);
            }
        }
        pending = rest;
        if let Some((route, job)) = wave.pop() {
            thread::scope(|scope| {
                let mut handles = Vec::new();
                for (other, item) in wave {
                    let run = &run;
                    let handle =
                        thread::Builder::new().spawn_scoped(scope, move || run(other, item));
                    handles.push((other.slot, handle));
                }
                outcomes.push(Outcome {
                    slot: route.slot,
                    result: run(route, job),
                });
                for (slot, handle) in handles {
                    let result = handle
                        .map_err(Error::Io)
                        .and_then(|worker| worker.join().map_err(|_| Error::UnknownOutcome)?);
                    outcomes.push(Outcome { slot, result });
                }
            });
        }
    }
    outcomes.sort_unstable_by_key(|outcome| outcome.slot);
    outcomes
}

impl<T: Send> Sharded<T> {
    fn batches<I: Send>(
        &mut self,
        groups: Vec<Vec<I>>,
        submit: impl Fn(&mut T, &[I]) -> Result<u64> + Sync,
    ) -> Vec<Outcome<u64>> {
        let jobs = self
            .routes
            .iter()
            .zip(self.shards.iter_mut().zip(groups))
            .filter(|(_, (_, group))| !group.is_empty());
        dispatch(self.limits, jobs, |_, (shard, group)| submit(shard, &group))
    }

    fn write_keyed(
        &mut self,
        changes: &[Change<'_>],
        check: impl Fn(&T, &[u8]) -> Result<()>,
        submit: fn(&mut T, &[Change<'_>]) -> Result<u64>,
    ) -> Result<Vec<Outcome<u64>>> {
        kv::validate(changes)?;
        let mut groups = vec![Vec::new(); self.shards.len()];
        for &change in changes {
            let slot = self.layout.slot(change.key());
            if let Change::Put(_, bytes) = change {
                check(&self.shards[slot], bytes)?;
            }
            groups[slot].push(change);
        }
        Ok(self.batches(groups, submit))
    }
}

impl Sharded<Store> {
    /// Create or resume a binary KV catalog. Use a dedicated catalog directory
    /// and existing local roots. The records stay in per-slot directories.
    ///
    /// # Errors
    /// Rejects invalid layouts, busy owners, layout drift, missing or replaced
    /// published shards and any storage failure.
    pub fn open(path: impl AsRef<Path>, layout: Layout, limits: Limits) -> Result<Self> {
        Self::bind(
            path.as_ref(),
            layout,
            limits,
            Engine::Kv,
            |p, binding| Store::open_bound(p, binding),
            |s| s,
        )
    }

    /// Route an exact lookup. A missing record returns `None`.
    ///
    /// # Errors
    /// Rejects an invalid key.
    pub fn get(&self, key: &[u8]) -> Result<Option<&[u8]>> {
        Ok(self.shard(key)?.get(key))
    }

    /// Preserve request order, duplicate positions and misses.
    ///
    /// # Errors
    /// Rejects an invalid key.
    pub fn multi_get(&self, keys: &[&[u8]]) -> Result<Vec<Option<&[u8]>>> {
        keys.iter().map(|key| self.get(key)).collect()
    }

    /// Publish once per touched slot. The result is in slot order.
    ///
    /// # Errors
    /// Applies [`Store::write`] batch limits and rejects duplicate keys before
    /// dispatch. Storage errors are reported in the individual outcomes.
    pub fn write(&mut self, changes: &[Change<'_>]) -> Result<Vec<Outcome<u64>>> {
        self.write_keyed(changes, |_, _| Ok(()), Store::write)
    }
}

impl Sharded<Collection> {
    /// Open a typed document collection with identical schemas in every slot.
    ///
    /// # Errors
    /// Rejects incompatible schemas, invalid indexes, placement drift and storage failures.
    pub fn open_documents(
        path: impl AsRef<Path>,
        layout: Layout,
        limits: Limits,
        schema: &Schema,
        indexes: &[&str],
    ) -> Result<Self> {
        Self::bind(
            path.as_ref(),
            layout,
            limits,
            Engine::Documents,
            |p, _| Collection::open(p, schema.clone(), indexes),
            Collection::store,
        )
    }

    /// Check all documents before any shard can publish.
    ///
    /// # Errors
    /// Invalid keys, duplicate destinations, invalid JSON or a schema violation.
    /// Check individual outcomes for storage failures.
    pub fn write(&mut self, changes: &[Change<'_>]) -> Result<Vec<Outcome<u64>>> {
        self.write_keyed(
            changes,
            |shard, bytes| shard.schema().parse(bytes).map(drop),
            Collection::write,
        )
    }
}

impl Sharded<Index> {
    /// Open one text corpus per slot. Each corpus has local statistics.
    ///
    /// # Errors
    /// Rejects incompatible analyzers, placement drift and storage failures.
    pub fn open_text(
        path: impl AsRef<Path>,
        layout: Layout,
        limits: Limits,
        analyzer: Analyzer,
    ) -> Result<Self> {
        Self::bind(
            path.as_ref(),
            layout,
            limits,
            Engine::Text,
            |p, _| Index::open(p, analyzer),
            Index::store,
        )
    }

    /// Check all source texts before any shard can publish.
    ///
    /// # Errors
    /// Rejects invalid UTF-8, invalid keys and duplicate destinations.
    /// Check individual outcomes for storage failures.
    pub fn write(&mut self, changes: &[Change<'_>]) -> Result<Vec<Outcome<u64>>> {
        self.write_keyed(
            changes,
            |_, bytes| {
                str::from_utf8(bytes).map_err(|_| Error::InvalidSchema)?;
                Ok(())
            },
            Index::write,
        )
    }
}

impl Sharded<Series> {
    /// Open a multi-day series per slot. All observations for an instrument
    /// route together using its eight-byte big-endian ID.
    ///
    /// # Errors
    /// Rejects placement drift, corrupt records and storage failures.
    pub fn open_series(path: impl AsRef<Path>, layout: Layout, limits: Limits) -> Result<Self> {
        Self::bind(
            path.as_ref(),
            layout,
            limits,
            Engine::Series(None),
            |p, _| Series::open(p),
            Series::store,
        )
    }

    /// Bind every slot of one catalog to the same UTC day number.
    /// Select a distinct catalog for each day, even on shared roots.
    ///
    /// # Errors
    /// Rejects invalid days, placement drift, corrupt records and storage failures.
    pub fn open_day(
        path: impl AsRef<Path>,
        layout: Layout,
        limits: Limits,
        day: i64,
    ) -> Result<Self> {
        Series::validate_day(day)?;
        Self::bind(
            path.as_ref(),
            layout,
            limits,
            Engine::Series(Some(day)),
            |p, _| Series::open_day(p, day),
            Series::store,
        )
    }

    /// Publish once per instrument shard.
    ///
    /// # Errors
    /// Rejects empty, oversized and ambiguous batches before dispatch.
    /// Check individual outcomes for storage failures.
    pub fn upsert_batch(&mut self, ticks: &[Tick]) -> Result<Vec<Outcome<u64>>> {
        if ticks.is_empty() {
            return Err(Error::ContractMismatch);
        }
        if ticks.len() > kv::ROW_LIMIT {
            return Err(Error::Backpressure);
        }
        let mut identities = HashSet::with_capacity(ticks.len());
        let mut groups = vec![Vec::new(); self.shards.len()];
        for &tick in ticks {
            if let Engine::Series(Some(day)) = self.engine
                && tick.utc_day() != day
            {
                return Err(Error::ContractMismatch);
            }
            if !identities.insert((tick.instrument_id, tick.event_ns, tick.sequence)) {
                return Err(Error::Conflict);
            }
            groups[self.layout.slot(&tick.instrument_id.to_be_bytes())].push(tick);
        }
        Ok(self.batches(groups, Series::upsert_batch))
    }
}
