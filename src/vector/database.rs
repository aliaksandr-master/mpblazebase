use super::{
    Error, Hit, Key, Layout, Outcome, Point, Record, Result, Search,
    catalog::Catalog,
    index::Top,
    storage::{self, Change, Shard},
    validate_json, validate_vector,
};
use std::{collections::HashSet, path::Path, thread};

/// One exclusive directory owner. Share immutable references across readers.
pub struct Database {
    // Drop partition handles before unlocking the catalog.
    shards: Vec<Shard>,
    catalog: Catalog,
    workers: usize,
    space: Option<(usize, super::Metric, [u8; 32])>,
}

impl Database {
    /// Create a default layout in a new or empty directory, or recover its stored layout.
    ///
    /// # Errors
    /// Fails for a busy, unsupported, damaged or unreadable database.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::load(path.as_ref(), None, None, &[])
    }

    /// Create with an explicit placement policy or require an exact match on reopen.
    ///
    /// # Errors
    /// Also rejects invalid or mismatched layouts. Never repartitions existing files.
    pub fn open_with(path: impl AsRef<Path>, layout: Layout) -> Result<Self> {
        Self::load(path.as_ref(), Some(layout), None, &[])
    }

    /// Bind one store to a model identifier, dimension and metric.
    ///
    /// # Errors
    /// Rejects empty model IDs, zero dimensions and mismatched or unbound stores.
    pub fn open_space(
        path: impl AsRef<Path>,
        layout: Layout,
        model: &str,
        dimension: usize,
        metric: super::Metric,
    ) -> Result<Self> {
        Self::open_placed(path, layout, &[], Some((model, dimension, metric)))
    }

    /// Supply one existing directory per shard, in slot order. Repeated roots
    /// are permitted. An empty slice stores all pairs under the catalog.
    ///
    /// # Errors
    /// Rejects changed root order, invalid spaces and unavailable directories.
    pub fn open_placed(
        path: impl AsRef<Path>,
        layout: Layout,
        roots: &[std::path::PathBuf],
        space: Option<(&str, usize, super::Metric)>,
    ) -> Result<Self> {
        let Some((model, dimension, metric)) = space else {
            return Self::load(path.as_ref(), Some(layout), None, roots);
        };
        if model.is_empty() || dimension == 0 {
            return Err(Error::Config);
        }
        let mut hash = blake3::Hasher::new();
        hash.update(&(dimension as u64).to_le_bytes());
        hash.update(&[match metric {
            super::Metric::Cosine => 1,
            super::Metric::Dot => 2,
            super::Metric::Euclid => 3,
        }]);
        hash.update(model.as_bytes());
        Self::load(
            path.as_ref(),
            Some(layout),
            Some((dimension, metric, *hash.finalize().as_bytes())),
            roots,
        )
    }

    fn validate(&self, v: &[f32]) -> Result<()> {
        if self.space.is_some_and(|(d, _, _)| d != v.len()) {
            return Err(Error::Vector);
        }
        validate_vector(v)
    }

    /// Stable identity of the vector directory.
    #[must_use]
    pub fn identity(&self) -> [u8; 16] {
        self.catalog.id
    }

    /// Iterate over the live keys in unspecified order.
    ///
    /// # Errors
    /// Requires recovery after a failed write.
    pub fn keys(&self) -> Result<impl Iterator<Item = Key>> {
        self.ready()?;
        Ok(self.shards.iter().flat_map(|s| s.index.keys()))
    }

    fn load(
        path: &Path,
        layout: Option<Layout>,
        space: Option<(usize, super::Metric, [u8; 32])>,
        roots: &[std::path::PathBuf],
    ) -> Result<Self> {
        let (catalog, shards) = Catalog::open(path, layout, space.map(|s| s.2), roots)?;
        let workers = thread::available_parallelism()
            .map_or(1, usize::from)
            .min(shards.len());
        Ok(Self {
            shards,
            catalog,
            workers,
            space,
        })
    }

    /// Cap concurrent lanes per operation, including the caller. This is a runtime setting.
    ///
    /// # Errors
    /// Accepts 1 through 64 workers.
    pub fn set_workers(&mut self, workers: usize) -> Result<()> {
        if !(1..=64).contains(&workers) {
            return Err(Error::Config);
        }
        self.workers = workers;
        Ok(())
    }

    #[must_use]
    pub const fn workers(&self) -> usize {
        self.workers
    }

    #[must_use]
    pub const fn layout(&self) -> Layout {
        self.catalog.layout
    }

    /// Stable, zero-based destination shard of a key.
    #[must_use]
    pub fn route(&self, key: Key) -> usize {
        self.layout().slot(key)
    }

    /// Current segment in the key's shard. The next batch may rotate it.
    #[must_use]
    pub fn segment(&self, key: Key) -> u32 {
        self.shards[self.route(key)].segment()
    }

    pub(crate) fn stamps(&self) -> Result<([u8; 32], [u8; 32])> {
        self.ready()?;
        let mut h = blake3::Hasher::new();
        h.update(b"mpblaze/vector/v1");
        if let Some((_, _, tag)) = self.space {
            h.update(&tag);
        }
        let contract = *h.finalize().as_bytes();
        h.update(&self.identity());
        for shard in &self.shards {
            h.update(&shard.digest()?);
        }
        Ok((contract, *h.finalize().as_bytes()))
    }

    fn ready(&self) -> Result<()> {
        if self.shards.iter().any(|shard| shard.failed) {
            return Err(Error::Reopen);
        }
        Ok(())
    }

    /// Total live points across all dimensions.
    ///
    /// # Errors
    /// Requires recovery after a failed write.
    pub fn len(&self) -> Result<usize> {
        self.ready()?;
        Ok(self.shards.iter().map(|s| s.index.len()).sum())
    }

    /// # Errors
    /// Requires recovery after a failed write.
    pub fn is_empty(&self) -> Result<bool> {
        Ok(self.len()? == 0)
    }

    /// Fetch by key without decoding or copying the payload.
    ///
    /// # Errors
    /// Requires recovery after a failed write.
    pub fn get(&self, key: Key) -> Result<Option<Record<'_>>> {
        self.ready()?;
        Ok(self.shards[self.route(key)]
            .index
            .get(key)
            .map(|(vector, json)| Record { key, vector, json }))
    }

    /// Replace a point or generate a fresh `UUIDv7` when the key is absent.
    ///
    /// # Errors
    /// Rejects invalid points. On storage failure [`Error::Write`] retains the assigned key.
    pub fn upsert(&mut self, key: Option<Key>, vector: &[f32], json: &str) -> Result<Key> {
        self.ready()?;
        self.validate(vector)?;
        validate_json(json)?;
        let key = self.assign(key, &HashSet::new())?;
        self.single(&Change { key, vector, json })?;
        Ok(key)
    }

    fn assign(&self, supplied: Option<Key>, reserved: &HashSet<Key>) -> Result<Key> {
        if let Some(key) = supplied {
            return Ok(key);
        }
        for _ in 0..16 {
            let key = Key::generate()?;
            if !reserved.contains(&key) && self.shards[self.route(key)].index.get(key).is_none() {
                return Ok(key);
            }
        }
        Err(Error::Generator)
    }

    fn single(&mut self, change: &Change<'_>) -> Result<()> {
        let key = change.key;
        let slot = self.route(key);
        let changes = std::slice::from_ref(change);
        storage::budget(changes)?;
        self.shards[slot]
            .write(changes)
            .map_err(|source| Error::Write {
                key,
                source: Box::new(source),
            })
    }

    /// Remove both parts of a point. Returns false if already absent.
    ///
    /// # Errors
    /// Propagates storage errors. Reopen to reconcile a failed publication.
    pub fn delete(&mut self, key: Key) -> Result<bool> {
        if self.get(key)?.is_none() {
            return Ok(false);
        }
        self.single(&Change {
            key,
            vector: &[],
            json: "",
        })?;
        Ok(true)
    }

    /// Validate everything first, then publish once per active shard in parallel.
    /// Repeated explicit keys reject the batch. Check every [`Outcome::result`].
    ///
    /// # Errors
    /// Request errors occur before any writes. Storage errors are per shard.
    pub fn upsert_batch(&mut self, points: &[Point<'_>]) -> Result<Vec<Outcome>> {
        self.ready()?;
        let mut reserved: HashSet<_> = points.iter().filter_map(|p| p.key).collect();
        if reserved.len() != points.iter().filter(|p| p.key.is_some()).count() {
            return Err(Error::Duplicate);
        }
        let mut groups: Vec<_> = (0..self.shards.len())
            .map(|shard| {
                (
                    Vec::new(),
                    Outcome {
                        shard,
                        keys: Vec::new(),
                        result: Err(Error::Worker),
                    },
                )
            })
            .collect();
        for (i, p) in points.iter().enumerate() {
            self.validate(p.vector)?;
            validate_json(p.json)?;
            let key = self.assign(p.key, &reserved)?;
            reserved.insert(key);
            let (changes, outcome) = &mut groups[self.route(key)];
            changes.push(Change {
                key,
                vector: p.vector,
                json: p.json,
            });
            outcome.keys.push((i, key));
        }
        let mut jobs: Vec<_> = self
            .shards
            .iter_mut()
            .zip(groups)
            .filter(|(_, (changes, _))| !changes.is_empty())
            .collect();
        for (_, (changes, _)) in &jobs {
            storage::budget(changes)?;
        }
        parallel(&mut jobs, self.workers, |(shard, (changes, outcome))| {
            outcome.result = shard.write(changes);
        });
        Ok(jobs.into_iter().map(|(_, (_, result))| result).collect())
    }

    /// Exact global top-k over points with the query's dimension.
    ///
    /// # Errors
    /// Rejects invalid input and unavailable shards or workers.
    pub fn search(&self, query: &[f32], search: Search) -> Result<Vec<Hit>> {
        self.search_where(query, search, |_| true)
    }

    /// Apply eligibility before ranking. The predicate may run on several workers.
    ///
    /// # Errors
    /// Rejects invalid input and unavailable shards or workers.
    pub fn search_where(
        &self,
        query: &[f32],
        search: Search,
        eligible: impl Fn(Key) -> bool + Sync,
    ) -> Result<Vec<Hit>> {
        self.ready()?;
        self.validate(query)?;
        if self
            .space
            .is_some_and(|(_, metric, _)| metric != search.metric)
        {
            return Err(Error::Config);
        }
        if search.threshold.is_some_and(|t| !t.is_finite()) {
            return Err(Error::Threshold);
        }
        let mut active: Vec<_> = self
            .shards
            .iter()
            .filter(|s| s.index.count(query.len()) != 0)
            .collect();
        if active.is_empty() || search.limit == 0 {
            return Ok(Vec::new());
        }
        let workers = self.workers.min(active.len());
        let mut top = Top::new(query, search);
        if workers == 1 {
            for shard in active {
                top.scan(&shard.index, &eligible);
            }
        } else {
            active.sort_unstable_by_key(|s| std::cmp::Reverse(s.index.count(query.len())));
            let mut lanes: Vec<_> = (0..workers).map(|n| (n, None)).collect();
            parallel(&mut lanes, workers, |(n, result)| {
                let mut local = Top::new(query, search);
                for shard in active.iter().skip(*n).step_by(workers) {
                    local.scan(&shard.index, &eligible);
                }
                *result = Some(local.finish());
            });
            for (_, result) in lanes {
                top.merge(result.ok_or(Error::Worker)?);
            }
        }
        Ok(top.finish())
    }
}

// Unstarted jobs retain their failure status if the OS refuses a thread.
fn parallel<T: Send>(jobs: &mut [T], workers: usize, run: impl Fn(&mut T) + Sync) {
    if jobs.len() <= 1 || workers == 1 {
        jobs.iter_mut().for_each(run);
        return;
    }
    let width = jobs.len().div_ceil(workers);
    thread::scope(|scope| {
        let (first, rest) = jobs.split_at_mut(width);
        let run = &run;
        for chunk in rest.chunks_mut(width) {
            let _worker =
                thread::Builder::new().spawn_scoped(scope, move || chunk.iter_mut().for_each(run));
        }
        first.iter_mut().for_each(run);
    });
}
