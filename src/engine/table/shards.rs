//! Composite placement for strict append-only daily roots.
use super::{Active, DailyTable, Submission, admitted, day_of, id_for};
use crate::{
    Error, PartitionId, Result, Ticket,
    config::Settings,
    engine::{Cell, Local, Row, data},
    query::TableFactory,
    schema::{FieldId, Record},
    write::Batch,
};
use std::{collections::BTreeMap, num::NonZeroUsize, path::PathBuf, sync::Arc, thread};

mod read;
pub use read::{ShardOhlcv, ShardQuery, ShardReadStats, ShardRows};

#[cfg(test)]
#[path = "shards.tests.rs"]
mod tests;

/// Immutable ordered roots and the key columns used to select one of them.
/// Provision each returned setting with [`TableFactory::create`] once.
pub struct ShardLayout {
    settings: Vec<Settings>,
    indices: Vec<usize>,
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
        if !(1..=64).contains(&roots.len())
            || fields.is_empty()
            || fields.len() > schema.fields.len()
        {
            return Err(Error::InvalidSchema);
        }
        let mut identity = blake3::Hasher::new();
        identity
            .update(b"MPB2/shards/v1")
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
            settings.push(Settings::daily(root, id, schema.clone(), timestamp)?);
        }
        Ok(Self { settings, indices })
    }

    /// The position of a setting is the permanent shard number.
    #[must_use]
    pub fn settings(&self) -> &[Settings] {
        &self.settings
    }

    /// Verify and pin every provisioned root without scanning data files.
    ///
    /// # Errors
    /// Rejects inaccessible roots and any mismatched settings or slot order.
    pub fn open(&self) -> Result<ShardedTable> {
        let mut slots = Vec::with_capacity(self.settings.len());
        for config in &self.settings {
            let table = Local.open(config)?;
            let active = table.current()?;
            slots.push((table, active));
        }
        Ok(ShardedTable {
            slots,
            indices: self.indices.clone(),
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

/// Use this handle as the sole writer for all dedicated roots.
/// Direct writes to a daily root bypass hash placement.
pub struct ShardedTable {
    slots: Vec<(DailyTable, Arc<Active>)>,
    indices: Vec<usize>,
}

impl ShardedTable {
    fn slot(&self, row: &Row) -> Result<usize> {
        self.slot_by(|index| match row.get(index) {
            Some(Cell::U64(value)) => Ok(*value),
            _ => Err(Error::ContractMismatch),
        })
    }

    fn slot_by(&self, mut value: impl FnMut(usize) -> Result<u64>) -> Result<usize> {
        let mut hash = blake3::Hasher::new();
        for &index in &self.indices {
            hash.update(&value(index)?.to_le_bytes());
        }
        let mut bytes = [0; 8];
        bytes.copy_from_slice(&hash.finalize().as_bytes()[..8]);
        usize::try_from(u64::from_le_bytes(bytes) % self.slots.len() as u64)
            .map_err(|_| Error::InvalidSchema)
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
    pub fn append(
        &mut self,
        batch: Batch<Row>,
        workers: NonZeroUsize,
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
        let mut work = BTreeMap::<usize, Vec<Submission>>::new();
        let mut remaining = data::MAX_BYTES;
        for ((shard, day), rows) in groups {
            let (table, active) = &self.slots[shard];
            let (partition, job) = table.prepare(active, day, rows)?;
            match job {
                Ok(job) => {
                    remaining = remaining.checked_sub(job.size).ok_or(Error::Backpressure)?;
                    work.entry(shard).or_default().push(job);
                }
                Err(error) => outcomes.push(ShardOutcome {
                    route: ShardRoute { partition, shard },
                    result: Err(error),
                }),
            }
        }
        let tasks: Vec<_> = work.into_iter().collect();
        dispatch(&tasks, workers, &mut outcomes, |(shard, jobs), output| {
            let (table, active) = &self.slots[*shard];
            for job in jobs {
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
