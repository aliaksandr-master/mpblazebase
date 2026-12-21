//! Daily UTC routing. The schema and routing key are immutable across reloads.
mod evolution;
mod settings;
mod shards;
mod ttl;
pub use evolution::{DayMigration, EvolvingDay};
pub use shards::{
    ShardLayout, ShardLease, ShardOhlcv, ShardOutcome, ShardPolicy, ShardQuery, ShardReadStats,
    ShardRoute, ShardRows, ShardWork, ShardWriter, ShardedTable,
};
pub(in crate::engine) use ttl::TtlBinding;
pub use ttl::TtlMaintenanceStatus;

use std::{
    collections::BTreeMap,
    convert::Infallible,
    io,
    path::Path,
    sync::{Arc, Mutex, RwLock},
};

use jiff::{
    Timestamp,
    civil::{Date, date},
    tz::Offset,
};

use super::{
    Cell, Guard, Local, Partition, Row, SealedFile, TableRoot, admitted, data,
    disk::{Disk, Phase},
    metadata::Header,
    validate_open,
};
use crate::{
    Error, Key, PartitionId, Result, Ticket,
    accelerators::{FileFactory, Values},
    concurrency::Snapshots,
    config::{Control, Settings},
    partition::Router,
    query::{Query, Reader, SealedPartition, Table, TableFactory, Versioned},
    write::Batch,
};
use settings::Definition;

const DAY_NS: i64 = 86_400_000_000_000;

fn day_of(row: &Row, index: usize) -> Result<i64> {
    match row.get(index) {
        Some(Cell::I64(ns)) => Ok(ns.div_euclid(DAY_NS)),
        _ => Err(Error::ContractMismatch),
    }
}

fn id_for(ns: i64) -> Result<PartitionId> {
    let timestamp =
        Timestamp::from_nanosecond(i128::from(ns)).map_err(|_| Error::ContractMismatch)?;
    let dt = Offset::UTC.to_datetime(timestamp);
    Ok(u64::from(dt.year().unsigned_abs()) * 10_000
        + u64::from(dt.month().unsigned_abs()) * 100
        + u64::from(dt.day().unsigned_abs()))
}

fn route(id: PartitionId) -> Result<(i64, String)> {
    let year = i16::try_from(id / 10_000).map_err(|_| Error::ContractMismatch)?;
    let month = i8::try_from(id / 100 % 100).map_err(|_| Error::ContractMismatch)?;
    let day = i8::try_from(id % 100).map_err(|_| Error::ContractMismatch)?;
    let date_value = Date::new(year, month, day).map_err(|_| Error::ContractMismatch)?;
    let bucket = date_value.duration_since(date(1970, 1, 1)).as_secs() / 86_400;
    if !(i64::MIN.div_euclid(DAY_NS)..=i64::MAX.div_euclid(DAY_NS)).contains(&bucket) {
        return Err(Error::ContractMismatch);
    }
    Ok((bucket, format!("{year:04}/{month:02}/{day:02}.mpart")))
}

#[derive(Clone, Copy)]
pub(super) struct Binding {
    index: usize,
    day: i64,
    max_rows: usize,
}

impl Binding {
    pub(super) fn check_rows(self, rows: &[Row]) -> Result<()> {
        if rows.len() > self.max_rows {
            return Err(Error::Backpressure);
        }
        for row in rows {
            if day_of(row, self.index)? != self.day {
                return Err(Error::ContractMismatch);
            }
        }
        Ok(())
    }

    pub(super) fn check_columns(self, plan: &data::ColumnPlan<'_>) -> Result<()> {
        if plan.rows > self.max_rows {
            return Err(Error::Backpressure);
        }
        for batch in &plan.fragments {
            let Values::I64(values) = batch.columns[self.index].values else {
                return Err(Error::ContractMismatch);
            };
            if values.iter().any(|ns| ns.div_euclid(DAY_NS) != self.day) {
                return Err(Error::ContractMismatch);
            }
        }
        Ok(())
    }
}

struct Active {
    settings: Settings,
    definition: Definition,
}

/// A table with an immutable timestamp key and one strict, raw file per UTC day.
/// The caller controls the root and its contents as required by [`TableRoot`].
pub struct DailyTable {
    root: Arc<TableRoot>,
    active: Arc<RwLock<Arc<Active>>>,
    gate: Arc<Mutex<()>>,
    maintenance: Option<ttl::Maintenance>,
}

/// One independent submission. A ticket is meaningful only in its partition.
#[derive(Debug)]
pub struct RouteOutcome {
    pub partition: PartitionId,
    pub result: Result<Ticket>,
}

struct Submission {
    partition: PartitionId,
    rows: Vec<Row>,
    size: usize,
    create: bool,
}

impl TableFactory for Local {
    type Table = DailyTable;

    fn create(&self, settings: &Settings) -> Result<DailyTable> {
        let definition = settings::parse(settings)?;
        DailyTable::create(settings, definition)
    }

    fn open(&self, settings: &Settings) -> Result<DailyTable> {
        let root = TableRoot::open(&settings.root)?;
        let (stored, definition) = Settings::from_toml(settings.root.clone(), root.read_config()?)?;
        if settings.version != stored.version || settings.toml != stored.toml {
            return Err(Error::ContractMismatch);
        }
        DailyTable::new(root, stored, definition)
    }
}

impl Control for DailyTable {
    fn generate(&self) -> Result<Settings> {
        Ok(self.current()?.settings.clone())
    }

    fn reload(&self, candidate: &Settings) -> Result<()> {
        let next = settings::parse(candidate)?;
        let mut current = self.active.write().map_err(|_| Error::UnknownOutcome)?;
        if candidate.root != current.settings.root
            || next.table_id != current.definition.table_id
            || next.field != current.definition.field
            || next.sealing != current.definition.sealing
            || next.schema != current.definition.schema
            || next.ttl.is_some() != current.definition.ttl.is_some()
        {
            return Err(Error::ContractMismatch);
        }
        if candidate.version <= current.settings.version {
            return Err(Error::Conflict);
        }
        self.root
            .write_config(Some(&current.settings.toml), &candidate.toml)?;
        *current = Arc::new(Active {
            settings: candidate.clone(),
            definition: next,
        });
        Ok(())
    }
}

impl Router for DailyTable {
    fn partition(&self, key: &Key) -> Result<PartitionId> {
        let bytes = key
            .as_slice()
            .try_into()
            .map_err(|_| Error::ContractMismatch)?;
        id_for(i64::from_le_bytes(bytes))
    }

    fn file(&self, id: PartitionId) -> Result<String> {
        Ok(route(id)?.1)
    }
}

impl DailyTable {
    fn create(settings: &Settings, definition: Definition) -> Result<Self> {
        let root = TableRoot::open(&settings.root)?;
        root.write_config(None, &settings.toml)?;
        Self::new(root, settings.clone(), definition)
    }

    fn new(root: TableRoot, settings: Settings, definition: Definition) -> Result<Self> {
        let managed = definition.ttl.is_some();
        let mut table = Self {
            root: Arc::new(root),
            active: Arc::new(RwLock::new(Arc::new(Active {
                settings,
                definition,
            }))),
            gate: Arc::new(Mutex::new(())),
            maintenance: None,
        };
        if managed {
            table.maintenance = Some(ttl::Maintenance::start(&table)?);
        }
        Ok(table)
    }

    fn current(&self) -> Result<Arc<Active>> {
        Ok(Arc::clone(
            &*self.active.read().map_err(|_| Error::UnknownOutcome)?,
        ))
    }

    /// Load the persisted `mpblaze.toml` without opening any partition.
    ///
    /// # Errors
    /// Reports invalid settings, unsupported storage or inaccessible paths.
    pub fn load(root: &Path) -> Result<Self> {
        let directory = TableRoot::open(root)?;
        let (settings, definition) =
            Settings::from_toml(root.to_owned(), directory.read_config()?)?;
        Self::new(directory, settings, definition)
    }

    /// Show the effective route for a signed Unix timestamp in nanoseconds.
    ///
    /// # Errors
    /// Fails if the configuration lock is poisoned or the date is invalid.
    pub fn inspect_route(&self, timestamp_ns: i64) -> Result<String> {
        let active = self.current()?;
        let id = id_for(timestamp_ns)?;
        Ok(format!(
            "partition={id} generation={} path={} storage=Positioned ignored_hints={:?}",
            active.settings.version,
            self.file(id)?,
            active.definition.ignored_hints
        ))
    }

    fn access(&self, active: &Active, id: PartitionId, create: bool) -> Result<Partition> {
        let _gate = self.gate.lock().map_err(|_| Error::UnknownOutcome)?;
        self.access_unlocked(active, id, create)
    }

    fn access_unlocked(&self, active: &Active, id: PartitionId, create: bool) -> Result<Partition> {
        let (day, path) = route(id)?;
        let spec = active.definition.options(id)?;
        let mut file = if create {
            self.root.create_file(Path::new(&path), &spec)?
        } else {
            self.root.open_file(Path::new(&path), &spec)?
        };
        file.route = Some(Binding {
            day,
            index: active.definition.index,
            max_rows: active.definition.max_rows,
        });
        file.ttl_binding = active
            .definition
            .ttl
            .as_ref()
            .map(|rules| TtlBinding::new(self, active, Arc::clone(rules)));
        Ok(file)
    }

    /// Group rows by UTC day and submit each group once, in date order.
    /// The table never retries another group when a route fails. A batch has
    /// no cross-file atomicity. Reconcile uncertain outcomes before replay.
    ///
    /// # Errors
    /// Rejects invalid requests and detectable identity collisions before writes.
    /// Per-route access and write failures are returned in [`RouteOutcome`].
    pub fn append(&self, batch: Batch<Row>) -> Result<Vec<RouteOutcome>> {
        admitted(&batch)?;
        let active = self.current()?;
        let definition = &active.definition;
        if batch.operations.len() > definition.max_rows {
            return Err(Error::Backpressure);
        }
        let mut groups = BTreeMap::<i64, Vec<Row>>::new();
        for row in batch.operations {
            groups
                .entry(day_of(&row, definition.index)?)
                .or_default()
                .push(row);
        }
        let mut pending = Vec::with_capacity(groups.len());
        for (day, rows) in groups {
            let (partition, request) = self.prepare(&active, day, rows)?;
            pending.push((partition, request));
        }
        Ok(pending
            .into_iter()
            .map(|(partition, request)| RouteOutcome {
                partition,
                result: request.and_then(|job| self.submit(&active, &job)),
            })
            .collect())
    }

    fn prepare(
        &self,
        active: &Active,
        day: i64,
        rows: Vec<Row>,
    ) -> Result<(PartitionId, Result<Submission>)> {
        let size = data::encoded_size(&active.definition.schema, &rows)?;
        // The first representable timestamp of the minimum day is i64::MIN.
        let partition = id_for(day.saturating_mul(DAY_NS))?;
        let job = self.preflight(active, partition)?.map(|create| Submission {
            partition,
            rows,
            size,
            create,
        });
        Ok((partition, job))
    }

    fn submit(&self, active: &Active, job: &Submission) -> Result<Ticket> {
        let file = self.access(active, job.partition, job.create)?;
        file.publish(job.rows.len(), job.size, || {
            data::encode_rows(file.schema(), &job.rows, job.size)
        })
    }

    // Validate identity before reporting a closed day. No rows are exposed
    // here, so a late arrival need not verify an entire archive.
    fn probe(&self, active: &Active, id: PartitionId) -> Result<Phase> {
        let _gate = self.gate.lock().map_err(|_| Error::UnknownOutcome)?;
        let mut spec = active.definition.options(id)?;
        spec.storage.read_only = true;
        let expected = Header::requested(&spec)?;
        let disk = Disk::open_at(&self.root, Path::new(&self.file(id)?), true)?;
        validate_open(&disk, &expected, true)?;
        Ok(disk.phase())
    }

    // Only missing routes may be created. A failed open never truncates a file.
    fn preflight(&self, active: &Active, id: PartitionId) -> Result<Result<bool>> {
        match self.probe(active, id) {
            Ok(Phase::Open) => Ok(Ok(false)),
            Ok(Phase::Sealing | Phase::Sealed) => Ok(Err(Error::Sealed)),
            Err(Error::Io(e)) if e.kind() == io::ErrorKind::NotFound => Ok(Ok(true)),
            Err(Error::Conflict) => Ok(Err(Error::Conflict)),
            Err(Error::Io(e))
                if e.raw_os_error() != Some(rustix::io::Errno::LOOP.raw_os_error()) =>
            {
                Ok(Err(Error::Io(e)))
            }
            Err(error) => Err(error),
        }
    }
}

impl Table for DailyTable {
    type Open = Partition;
    type Sealed = Infallible;

    fn create_partition(&self, key: &Key) -> Result<Partition> {
        self.access(&*self.current()?, self.partition(key)?, true)
    }

    fn open_partition(&self, id: PartitionId) -> Result<Partition> {
        self.access(&*self.current()?, id, false)
    }

    fn sealed_partition(&self, _: PartitionId) -> Result<Infallible> {
        Err(Error::Unsupported)
    }
}

/// Daily UTC routing with verified, read-only access to sealed days.
/// Enable [`Settings::enable_sealing`] before creating a new table.
pub struct ArchiveTable(DailyTable);

impl ArchiveTable {
    /// Create a new table in an existing root under application control.
    ///
    /// # Errors
    /// Rejects an existing configuration, invalid settings or a missing opt-in.
    pub fn create(settings: &Settings) -> Result<Self> {
        let definition = settings::parse(settings)?;
        if !definition.sealing {
            return Err(Error::Unsupported);
        }
        DailyTable::create(settings, definition).map(Self)
    }

    /// Reopen a sealable table with the exact persisted configuration.
    ///
    /// # Errors
    /// Rejects inaccessible, incompatible or unconfigured tables.
    pub fn open(settings: &Settings) -> Result<Self> {
        let table = Local.open(settings)?;
        if !table.current()?.definition.sealing {
            return Err(Error::Unsupported);
        }
        Ok(Self(table))
    }

    /// Submit each UTC day once. A closed day returns [`Error::Sealed`]
    /// in its own [`RouteOutcome`]. Inspect every outcome before retrying.
    ///
    /// # Errors
    /// Invalid requests and identity mismatches fail before any submission.
    pub fn append(&self, batch: Batch<Row>) -> Result<Vec<RouteOutcome>> {
        self.0.append(batch)
    }
}

impl Router for ArchiveTable {
    fn partition(&self, key: &Key) -> Result<PartitionId> {
        self.0.partition(key)
    }

    fn file(&self, id: PartitionId) -> Result<String> {
        self.0.file(id)
    }
}

impl Control for ArchiveTable {
    fn generate(&self) -> Result<Settings> {
        self.0.generate()
    }

    fn reload(&self, candidate: &Settings) -> Result<()> {
        self.0.reload(candidate)
    }
}

impl Table for ArchiveTable {
    type Open = Partition;
    type Sealed = SealedFile;

    fn create_partition(&self, key: &Key) -> Result<Partition> {
        self.0.create_partition(key)
    }

    fn open_partition(&self, id: PartitionId) -> Result<Partition> {
        self.0.open_partition(id)
    }

    fn sealed_partition(&self, id: PartitionId) -> Result<SealedFile> {
        let mut options = self.0.current()?.definition.options(id)?;
        options.storage.read_only = true;
        let file = self
            .0
            .root
            .open_file(Path::new(&self.file(id)?), &options)?;
        SealedFile::verified(file)
    }
}

// DailyTable retains its original associated type. A regular partition must not satisfy
// the sealed reader contract just because a table requires an associated type.
impl SealedPartition for Infallible {}
impl Snapshots for Infallible {
    type Guard<'a> = Guard<'a>;
    fn snapshot(&self) -> Result<Guard<'_>> {
        match *self {}
    }
}
impl Reader for Infallible {
    type Row = Row;
    type Rows<'a> = std::iter::Empty<Result<Row>>;
    fn get(&self, _: &Guard<'_>, _: &Key) -> Result<Option<Versioned<Row>>> {
        match *self {}
    }
    fn read<'a>(&'a self, _: &'a Guard<'a>, _: &Query) -> Result<Self::Rows<'a>> {
        match *self {}
    }
}

#[cfg(test)]
#[path = "table.tests.rs"]
mod tests;
