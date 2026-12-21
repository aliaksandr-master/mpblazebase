//! Composite placement for strict append-only daily roots.
use super::{Active, DailyTable, Submission, admitted, day_of, id_for};
use crate::{
    Error, PartitionId, Result, Ticket,
    config::Settings,
    engine::{Cell, Local, Row, TableRoot, data},
    query::TableFactory,
    schema::{FieldId, Record},
    write::Batch,
};
use std::{collections::BTreeMap, num::NonZeroUsize, path::PathBuf, sync::Arc, thread};

mod owner;
mod policy;
mod read;
pub use owner::{ShardLease, ShardWriter};
pub use policy::ShardPolicy;
pub use read::{ShardOhlcv, ShardQuery, ShardReadStats, ShardRows, ShardWork};

#[cfg(test)]
#[path = "shards.tests.rs"]
mod tests;

/// Immutable ordered roots and the key columns used to select one of them.
/// Call [`Self::provision`] on dedicated roots before the first open.
pub struct ShardLayout {
    settings: Vec<Settings>,
    indices: Vec<usize>,
    policy: Option<ShardPolicy>,
}

impl ShardLayout {
    /// Build a v1 layout without I/O. Use dedicated, distinct, trusted roots.
    /// The timestamp and every hash field must be part of the record key.
    ///
    /// # Errors
    /// Rejects invalid daily schemas, empty or repeated hash fields, non-u64
    /// fields, duplicate paths and root counts outside 1..=64.
    pub fn new(
        roots: &[PathBuf],
        table_id: [u8; 16],
        schema: &Record,
        timestamp: FieldId,
        fields: &[FieldId],
    ) -> Result<Self> {
        Self::build(roots, table_id, schema, timestamp, fields, None)
    }

    /// Build a v2 layout. Call [`Self::provision`] on fresh roots.
    /// Use [`Self::claim`] for writes and [`Self::open`] for queries.
    ///
    /// # Errors
    /// Rejects inconsistent policies, ambiguous mappings and invalid schemas.
    pub fn with_policy(
        roots: &[PathBuf],
        table_id: [u8; 16],
        schema: &Record,
        timestamp: FieldId,
        fields: &[FieldId],
        policy: ShardPolicy,
    ) -> Result<Self> {
        Self::build(roots, table_id, schema, timestamp, fields, Some(policy))
    }

    fn build(
        roots: &[PathBuf],
        table_id: [u8; 16],
        schema: &Record,
        timestamp: FieldId,
        fields: &[FieldId],
        policy: Option<ShardPolicy>,
    ) -> Result<Self> {
        if !(1..=64).contains(&roots.len())
            || (fields.is_empty() && policy.is_none())
            || fields.len() > schema.fields.len()
        {
            return Err(Error::InvalidSchema);
        }
        let mut identity = blake3::Hasher::new();
        let descriptor = policy
            .as_ref()
            .map(|p| p.descriptor(fields, roots.len()))
            .transpose()?;
        if let Some(text) = &descriptor {
            identity
                .update(b"MPB2/shards/v2")
                .update(blake3::hash(text.as_bytes()).as_bytes());
        } else {
            identity.update(b"MPB2/shards/v1");
        }
        identity
            .update(&table_id)
            .update(&timestamp.to_le_bytes())
            .update(
                &u32::try_from(fields.len())
                    .map_err(|_| Error::InvalidSchema)?
                    .to_le_bytes(),
            );
        let mut indices = Vec::with_capacity(fields.len());
        for id in fields {
            let index = schema
                .fields
                .iter()
                .position(|f| f.id == *id && f.data_type.name == "u64" && !f.nullable)
                .ok_or(Error::InvalidSchema)?;
            if indices.contains(&index) || !schema.key_fields.contains(id) {
                return Err(Error::InvalidSchema);
            }
            indices.push(index);
            identity.update(&id.to_le_bytes());
        }
        let count = u32::try_from(roots.len()).map_err(|_| Error::InvalidSchema)?;
        identity.update(&count.to_le_bytes());
        let mut settings = Vec::with_capacity(roots.len());
        for (slot, root) in (0..count).zip(roots) {
            if roots[..slot as usize].contains(root) {
                return Err(Error::InvalidSchema);
            }
            let digest = identity.clone().update(&slot.to_le_bytes()).finalize();
            let mut id = [0; 16];
            id.copy_from_slice(&digest.as_bytes()[..16]);
            let mut config = Settings::daily(root, id, schema.clone(), timestamp)?;
            if let Some(text) = &descriptor {
                // Mandatory: a legacy daily writer must not bypass placement.
                config.toml.push_str("\n[shards]\npolicy = \"");
                config.toml.push_str(text);
                config.toml.push_str("\"\nslot = ");
                config.toml.push_str(&slot.to_string());
                config.toml.push('\n');
                if config.toml.len() > crate::config::MAX_CONFIG_BYTES {
                    return Err(Error::Unsupported);
                }
            }
            settings.push(config);
        }
        Ok(Self {
            settings,
            indices,
            policy,
        })
    }

    /// The position of a setting is the permanent shard number.
    #[must_use]
    pub fn settings(&self) -> &[Settings] {
        &self.settings
    }

    /// Create missing configurations in existing dedicated directories.
    /// Each publication is independent. A retry accepts identical files.
    ///
    /// # Errors
    /// Never replaces a different layout. An I/O error can leave earlier
    /// slots configured. Fix the cause and resume with the same layout.
    pub fn provision(&self) -> Result<()> {
        for config in &self.settings {
            let root = TableRoot::open(&config.root)?;
            match root.read_config() {
                Ok(text) if text == config.toml => root.confirm_publication()?,
                Ok(_) => return Err(Error::ContractMismatch),
                Err(Error::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => {
                    root.write_config(None, &config.toml)?;
                }
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    /// Verify and pin every provisioned root without scanning data files.
    ///
    /// # Errors
    /// Rejects inaccessible roots and any mismatched settings or slot order.
    pub fn open(&self) -> Result<ShardedTable> {
        self.open_with_lock(false)
    }

    fn open_with_lock(&self, exclusive: bool) -> Result<ShardedTable> {
        use std::fs::TryLockError;
        let mut slots = Vec::with_capacity(self.settings.len());
        for config in &self.settings {
            let table = if self.policy.is_some() {
                let root = TableRoot::open(&config.root)?;
                if exclusive {
                    root.directory().try_lock().map_err(|e| match e {
                        TryLockError::WouldBlock => Error::Conflict,
                        TryLockError::Error(e) => Error::Io(e),
                    })?;
                }
                if root.read_config()? != config.toml {
                    return Err(Error::ContractMismatch);
                }
                if exclusive {
                    root.confirm_publication()?;
                }
                // Only parse the daily portion of the locally generated,
                // byte-matched descriptor. The shard rule is checked above.
                let (daily, _) = config
                    .toml
                    .rsplit_once("\n[shards]\n")
                    .ok_or(Error::InvalidSchema)?;
                let (_, def) = Settings::from_toml(config.root.clone(), daily.to_owned())?;
                if def.ttl.is_some() {
                    return Err(Error::Unsupported);
                }
                DailyTable::new(root, config.clone(), def)?
            } else {
                if super::settings::parse(config)?.ttl.is_some() {
                    return Err(Error::Unsupported);
                }
                Local.open(config)?
            };
            let active = table.current()?;
            slots.push((table, active));
        }
        Ok(ShardedTable {
            slots,
            indices: self.indices.clone(),
            policy: self.policy.clone(),
        })
    }
}

/// A UTC partition and zero-based logical shard. Independent of worker count.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct ShardRoute {
    pub partition: PartitionId,
    pub shard: usize,
}

/// One strict submission. Reconcile ambiguous results only in this file.
#[derive(Debug)]
pub struct ShardOutcome {
    pub route: ShardRoute,
    pub result: Result<Ticket>,
}

/// Shared query entry point. V1 accepts strict submissions directly.
/// V2 requires an exclusive [`ShardWriter`].
pub struct ShardedTable {
    slots: Vec<(DailyTable, Arc<Active>)>,
    indices: Vec<usize>,
    policy: Option<ShardPolicy>,
}

impl ShardedTable {
    fn slot(&self, row: &Row) -> Result<usize> {
        let Some(Cell::I64(ns)) = row.get(self.slots[0].1.definition.index) else {
            return Err(Error::ContractMismatch);
        };
        self.slot_by(*ns, |index| match row.get(index) {
            Some(Cell::U64(value)) => Ok(*value),
            _ => Err(Error::ContractMismatch),
        })
    }

    fn slot_by(&self, ns: i64, value: impl FnMut(usize) -> Result<u64>) -> Result<usize> {
        match &self.policy {
            None => policy::hash_slot(
                blake3::Hasher::new(),
                &self.indices,
                value,
                self.slots.len(),
            ),
            Some(policy) => policy.select(&self.indices, ns, value, self.slots.len()),
        }
    }

    /// Resolve only the placement fields of a row without opening any file.
    ///
    /// # Errors
    /// Rejects missing or mistyped routing fields.
    pub fn route(&self, row: &Row) -> Result<ShardRoute> {
        let index = self.slots[0].1.definition.index;
        let Some(Cell::I64(ns)) = row.get(index) else {
            return Err(Error::ContractMismatch);
        };
        Ok(ShardRoute {
            partition: id_for(*ns)?,
            shard: self.slot(row)?,
        })
    }

    /// Publish once per (day, shard), in input order within each file.
    /// At most one worker per active shard, including the calling thread.
    /// Results are in day then shard order. No cross-file transaction or retry.
    ///
    /// # Errors
    /// Invalid batches, identity mismatches and budget excess fail before writes.
    /// Individual file failures are returned in [`ShardOutcome`].
    /// V2 layouts return [`Error::StaleOwner`]. Use [`ShardWriter::append`].
    pub fn append(
        &mut self,
        batch: Batch<Row>,
        workers: NonZeroUsize,
    ) -> Result<Vec<ShardOutcome>> {
        if self.policy.is_some() {
            return Err(Error::StaleOwner);
        }
        self.submit_groups(batch, workers, None)
    }

    fn submit_groups(
        &self,
        batch: Batch<Row>,
        workers: NonZeroUsize,
        owners: Option<&[usize]>,
    ) -> Result<Vec<ShardOutcome>> {
        admitted(&batch)?;
        let def = &self.slots[0].1.definition;
        if batch.operations.len() > def.max_rows.min(data::MAX_CELLS / def.schema.fields.len()) {
            return Err(Error::Backpressure);
        }
        let mut groups = BTreeMap::<(usize, i64), Vec<Row>>::new();
        for row in batch.operations {
            groups
                .entry((self.slot(&row)?, day_of(&row, def.index)?))
                .or_default()
                .push(row);
        }
        let mut outcomes = Vec::with_capacity(groups.len());
        let mut work = BTreeMap::<usize, Vec<(usize, Submission)>>::new();
        let mut remaining = data::MAX_BYTES;
        for ((shard, day), rows) in groups {
            let (table, active) = &self.slots[shard];
            let (partition, job) = table.prepare(active, day, rows)?;
            match job {
                Ok(job) => {
                    remaining = remaining.checked_sub(job.size).ok_or(Error::Backpressure)?;
                    let lane = owners.map_or(shard, |map| map[shard]);
                    work.entry(lane).or_default().push((shard, job));
                }
                Err(error) => outcomes.push(ShardOutcome {
                    route: ShardRoute { partition, shard },
                    result: Err(error),
                }),
            }
        }
        let tasks: Vec<_> = work.into_iter().collect();
        dispatch(&tasks, workers, &mut outcomes, |(_, jobs), output| {
            for (shard, job) in jobs {
                let (table, active) = &self.slots[*shard];
                output.push(ShardOutcome {
                    route: ShardRoute {
                        partition: job.partition,
                        shard: *shard,
                    },
                    result: table.submit(active, job),
                });
            }
        });
        outcomes.sort_unstable_by_key(|outcome| outcome.route);
        Ok(outcomes)
    }
}

// One lane always runs on the caller. A failed spawn executes that lane
// synchronously so no in-flight publication can lose its outcome.
fn dispatch<T: Sync, R: Send>(
    tasks: &[T],
    workers: NonZeroUsize,
    out: &mut Vec<R>,
    run: impl Fn(&T, &mut Vec<R>) + Sync,
) {
    let count = workers.get().min(tasks.len());
    if count <= 1 {
        for task in tasks {
            run(task, out);
        }
        return;
    }
    thread::scope(|scope| {
        let mut handles = Vec::with_capacity(count - 1);
        let run = &run;
        for lane in 1..count {
            let execute = move || {
                let mut results = Vec::new();
                for task in tasks.iter().skip(lane).step_by(count) {
                    run(task, &mut results);
                }
                results
            };
            match thread::Builder::new().spawn_scoped(scope, execute) {
                Ok(handle) => handles.push(handle),
                Err(_) => out.extend(execute()),
            }
        }
        for task in tasks.iter().step_by(count) {
            run(task, out);
        }
        for handle in handles {
            out.extend(
                handle
                    .join()
                    .unwrap_or_else(|panic| std::panic::resume_unwind(panic)),
            );
        }
    });
}
