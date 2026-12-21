//! A separate one-day catalog. A reader pins both the schema and the file.
//! Replacement does not modify any bytes of the previous generation.
use super::{Binding, Definition, route, settings};
use crate::{
    Error, PartitionId, Result,
    accelerators::FileOptions,
    concurrency::{Snapshot, Snapshots},
    config::Settings,
    engine::{
        Access, Disk, Partition, TableRoot, TransferReport, create_with, open_with, transfer,
    },
    migration::{ConfigurationMigrator, ConfigurationPlan, Migrator, Plan},
    write::Writer,
};
use std::{
    fs::File,
    hash::{BuildHasher, RandomState},
    path::Path,
    sync::{Arc, RwLock},
};

#[cfg(test)]
#[path = "evolution.tests.rs"]
mod tests;

struct Day {
    settings: Settings,
    nonce: u64,
    file: Arc<Partition>,
}

impl Day {
    fn head(&self) -> (PartitionId, u64, &str) {
        (self.file.header.partition, self.nonce, &self.settings.toml)
    }
}

/// A single strict UTC partition with an atomically published settings document.
///
/// The caller controls the root and must use this owner for all access. Each
/// change requires space for another file. Retired files remain on disk.
pub struct EvolvingDay {
    root: TableRoot,
    _lease: File,
    active: RwLock<Day>,
}

fn options(def: &Definition, id: PartitionId) -> Result<(FileOptions, Binding)> {
    if def.sealing || def.ttl.is_some() {
        return Err(Error::Unsupported);
    }
    let mut options = def.options(id)?;
    if def.schema.revision_field.is_none() {
        options.enable_compaction()?;
        // The two mandatory MPC1 feature entries also consume descriptor space.
        crate::engine::Header::requested(&options)?.encode()?;
    }
    let binding = Binding {
        day: route(id)?.0,
        index: def.index,
        max_rows: def.max_rows,
    };
    Ok((options, binding))
}

fn create(root: &TableRoot, options: &FileOptions) -> Result<(u64, Partition)> {
    let nonce = RandomState::new().hash_one(options.partition);
    let file = create_with(options, |bytes| {
        Disk::create_day(root, options.partition, nonce, bytes)
    })?;
    Ok((nonce, file))
}

fn validate(from: &Settings, plan: &ConfigurationPlan) -> Result<Definition> {
    let old = settings::parse(from)?;
    let next = settings::parse(&plan.to)?;
    let a = &old.schema;
    let b = &next.schema;
    if from.version != plan.from.version
        || from.root != plan.from.root
        || from.toml != plan.from.toml
        || plan.to.version <= from.version
    {
        return Err(Error::Conflict);
    }
    if plan.to.root != from.root
        || &plan.schema.from != a
        || &plan.schema.to != b
        || plan.to.toml.len() > TableRoot::DAY_TEXT_LIMIT
        || old.field != next.field
        || a.name != b.name
        || b.version <= a.version
        || a.revision_field != b.revision_field
        || !b.fields.starts_with(&a.fields)
        || b.fields[a.fields.len()..]
            .iter()
            .any(|field| !field.nullable || field.historical_default.is_some())
    {
        return Err(Error::ContractMismatch);
    }
    let changed = a.key_fields != b.key_fields || a.sort_key != b.sort_key;
    if plan.schema.rebuild {
        if old.table_id == next.table_id || a.revision_field.is_some() {
            return Err(Error::Unsupported);
        }
    } else if old.table_id != next.table_id || changed || a.fields.len() == b.fields.len() {
        return Err(Error::ContractMismatch);
    }
    Ok(next)
}

/// A schema operation bound to a specific pair of daily configurations.
pub struct DayMigration<'a> {
    owner: &'a EvolvingDay,
    proposal: &'a ConfigurationPlan,
}

impl Migrator for DayMigration<'_> {
    fn validate(&self, plan: &Plan) -> Result<()> {
        let expected = &self.proposal.schema;
        if expected.from != plan.from || expected.to != plan.to || expected.rebuild != plan.rebuild
        {
            return Err(Error::ContractMismatch);
        }
        self.owner.validate(self.proposal)
    }

    fn migrate(&self, plan: &Plan) -> Result<()> {
        self.validate(plan)?;
        self.owner.migrate(self.proposal)
    }

    fn rebuild(&self, plan: &Plan) -> Result<()> {
        self.validate(plan)?;
        if !plan.rebuild {
            return Err(Error::Unsupported);
        }
        self.owner.execute(self.proposal).map(drop)
    }
}

impl EvolvingDay {
    /// Use the schema migration trait with an explicit settings proposal.
    #[must_use]
    pub fn migration<'a>(&'a self, proposal: &'a ConfigurationPlan) -> DayMigration<'a> {
        DayMigration {
            owner: self,
            proposal,
        }
    }

    /// Initialize an independent owner in an existing local directory.
    ///
    /// # Errors
    /// Rejects competing owners, an existing head, invalid dates and unsupported profiles.
    pub fn create(settings: Settings, id: PartitionId) -> Result<Self> {
        let (opts, binding) = options(&settings::parse(&settings)?, id)?;
        if settings.toml.len() > TableRoot::DAY_TEXT_LIMIT {
            return Err(Error::Unsupported);
        }
        let root = TableRoot::open(&settings.root)?;
        let lease = root.lock_day()?;
        match root.day_head() {
            Err(Error::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
            Ok(_) => return Err(Error::Conflict),
        }
        let (nonce, mut file) = create(&root, &opts)?;
        file.route = Some(binding);
        let day = Day {
            settings,
            nonce,
            file: Arc::new(file),
        };
        day.file.state()?.disk.recheck_day()?;
        root.switch_day(None, day.head())?;
        Ok(Self {
            root,
            _lease: lease,
            active: RwLock::new(day),
        })
    }

    /// Reopen the last published day without scanning data pages.
    ///
    /// # Errors
    /// Rejects competing owners, an invalid pointer and mismatched descriptors.
    pub fn open(path: &Path) -> Result<Self> {
        let root = TableRoot::open(path)?;
        let lease = root.lock_day()?;
        let (id, nonce, text) = root.day_head()?;
        let (settings, def) = Settings::from_toml(path.to_owned(), text)?;
        let (opts, binding) = options(&def, id)?;
        let mut file = open_with(&opts, |_| Disk::open_day(&root, id, nonce))?;
        file.route = Some(binding);
        let day = Day {
            settings,
            nonce,
            file: Arc::new(file),
        };
        Ok(Self {
            root,
            _lease: lease,
            active: RwLock::new(day),
        })
    }

    /// Pin a matching configuration and file. A retired handle stays readable.
    ///
    /// # Errors
    /// Reopen after an uncertain switch or a failed writer.
    pub fn current(&self) -> Result<(Settings, Arc<Partition>)> {
        let day = self.active.read().map_err(|_| Error::UnknownOutcome)?;
        if day.file.state()?.access == Access::Failed {
            return Err(Error::UnknownOutcome);
        }
        Ok((day.settings.clone(), Arc::clone(&day.file)))
    }

    /// Bind proposed daily TOML to this exact source generation.
    ///
    /// # Errors
    /// Rejects malformed settings and unsupported transitions.
    pub fn candidate(&self, text: &str, rebuild: bool) -> Result<ConfigurationPlan> {
        let (from, source) = self.current()?;
        let (to, def) = Settings::from_toml(from.root.clone(), text.to_owned())?;
        let schema = Plan {
            from: source.schema().clone(),
            to: def.schema,
            rebuild,
        };
        let plan = ConfigurationPlan { from, to, schema };
        ConfigurationMigrator::validate(self, &plan)?;
        Ok(plan)
    }

    /// Inspect a candidate settings document stored next to the active one.
    ///
    /// # Errors
    /// Only a single relative filename is allowed. Validation is identical to [`Self::candidate`].
    pub fn proposed(&self, path: &Path, rebuild: bool) -> Result<ConfigurationPlan> {
        if path.file_name() != Some(path.as_os_str()) {
            return Err(Error::Unsupported);
        }
        self.candidate(&self.root.read_document(path)?, rebuild)
    }

    /// Show the effective table identity, limits and advisory hints on both sides.
    ///
    /// # Errors
    /// Rejects stale or incompatible proposals without scanning the partition.
    pub fn explain(&self, plan: &ConfigurationPlan) -> Result<String> {
        let (from, file) = self.current()?;
        let new = validate(&from, plan)?;
        options(&new, file.header.partition)?;
        let old = settings::parse(&from)?;
        Ok(format!(
            "table={:032x}->{:032x} max_rows={}->{} ignored_hints={:?}->{:?}",
            u128::from_be_bytes(old.table_id),
            u128::from_be_bytes(new.table_id),
            old.max_rows,
            new.max_rows,
            old.ignored_hints,
            new.ignored_hints
        ))
    }

    /// Check the source snapshot and compute transformed values without writing.
    ///
    /// # Errors
    /// Rejects stale plans, corrupt inputs, resource limits and concurrent rewrites.
    pub fn preview(&self, plan: &ConfigurationPlan) -> Result<TransferReport> {
        let (from, file) = self.current()?;
        let next = validate(&from, plan)?;
        options(&next, file.header.partition)?;
        let _job = file.rewrite.try_lock().map_err(|_| Error::Conflict)?;
        {
            let mut state = file.state()?;
            state.writable()?;
            state.disk.recheck_day()?;
        }
        transfer::preview(&file, &file.snapshot()?, &next.schema)
    }

    /// Copy the pinned prefix and switch the document after verification.
    ///
    /// # Errors
    /// A concurrent append can cause a conflict. After an uncertain switch
    /// drop all handles and reopen to determine which generation was published.
    pub fn execute(&self, plan: &ConfigurationPlan) -> Result<TransferReport> {
        self.install(plan, |root, old, next| {
            root.switch_day(Some(old.head()), next.head())
        })
    }

    fn install(
        &self,
        plan: &ConfigurationPlan,
        publish: impl FnOnce(&TableRoot, &Day, &Day) -> Result<()>,
    ) -> Result<TransferReport> {
        let (from, file) = self.current()?;
        let def = validate(&from, plan)?;
        let (opts, binding) = options(&def, file.header.partition)?;
        let _job = file.rewrite.try_lock().map_err(|_| Error::Conflict)?;
        {
            let mut state = file.state()?;
            state.writable()?;
            state.disk.recheck_day()?;
        }
        let guard = file.snapshot()?;
        let (nonce, mut target) = create(&self.root, &opts)?;
        let report = transfer::transfer(&file, &guard, &target)?;
        target.sync_all()?;
        target.route = Some(binding);
        let next = Day {
            settings: plan.to.clone(),
            nonce,
            file: Arc::new(target),
        };
        self.cutover(&file, &guard, next, publish)?;
        Ok(report)
    }

    fn cutover(
        &self,
        file: &Arc<Partition>,
        guard: &crate::engine::Guard<'_>,
        next: Day,
        publish: impl FnOnce(&TableRoot, &Day, &Day) -> Result<()>,
    ) -> Result<()> {
        let mut day = self.active.write().map_err(|_| Error::UnknownOutcome)?;
        let mut state = file.state()?;
        state.writable()?;
        if !Arc::ptr_eq(file, &day.file)
            || state.disk.generation() != guard.visible_through()
            || state.disk.epoch() != guard.generation()
        {
            return Err(Error::Conflict);
        }
        state.disk.recheck_day()?;
        next.file.state()?.disk.recheck_day()?;
        if let Err(error) = publish(&self.root, &day, &next) {
            if matches!(error, Error::UnknownOutcome) {
                state.access = Access::Failed;
            }
            return Err(error);
        }
        state.access = Access::Closed;
        *day = next;
        Ok(())
    }
}

impl ConfigurationMigrator for EvolvingDay {
    fn validate(&self, plan: &ConfigurationPlan) -> Result<()> {
        let (from, file) = self.current()?;
        options(&validate(&from, plan)?, file.header.partition).map(drop)
    }
    fn migrate(&self, plan: &ConfigurationPlan) -> Result<()> {
        if plan.schema.rebuild {
            return Err(Error::Unsupported);
        }
        self.execute(plan).map(drop)
    }
}
