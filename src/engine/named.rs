//! A validated, process-local set of named views for one file contract.
use super::{Guard, Inspector, Partition, Row, TableRoot};
use crate::{
    Error, Result, Value,
    concurrency::Snapshot,
    query::{Query, Reader},
    schema::Record,
    views::{Executor, Plan},
};
use std::{
    collections::BTreeMap,
    path::Path,
    sync::{Arc, RwLock},
};

mod artifact;
mod binding;
mod compiler;
mod emit;
mod fingerprint;
mod ledger;
mod parser;
mod projected;
mod rollup;
mod saved;
mod syntax;
mod typed;

pub use artifact::ViewArtifact;
pub use binding::{ViewFunctions, ViewValue};
pub use compiler::ViewCompiler;
pub use projected::ProjectedCatalog;
pub use rollup::{AggregateReport, AggregateStats};
pub use saved::{RefreshReport, SavedReport, SavedView};

struct Generation {
    number: u64,
    plans: BTreeMap<String, Arc<Plan>>,
}

impl Generation {
    fn build(schema: &Record, source: &str) -> Result<Self> {
        let (number, plans) = parser::parse(schema, source)?;
        let mut ready = BTreeMap::new();
        for (name, mut plan) in plans {
            binding::validate(schema, &plan)?;
            fingerprint::seal(schema, &mut plan)?;
            ready.insert(name, Arc::new(plan));
        }
        Ok(Self {
            number,
            plans: ready,
        })
    }
}

fn document(path: &Path) -> Result<String> {
    let dir = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    TableRoot::open(dir)?.read_document(path)
}

/// Reusable TOML definitions. A successful reload changes future bindings only.
/// The owner supplies a separate document and controls its parent directory.
pub struct ViewCatalog {
    schema: Record,
    active: RwLock<Generation>,
}

impl ViewCatalog {
    fn new(schema: &Record, source: &str) -> Result<Self> {
        Ok(Self {
            schema: schema.clone(),
            active: RwLock::new(Generation::build(schema, source)?),
        })
    }

    /// Parse and validate every view against the partition descriptor.
    ///
    /// # Errors
    /// Rejects malformed documents, unsupported functions and incompatible types.
    pub fn from_toml(file: &Partition, source: &str) -> Result<Self> {
        Self::new(file.schema(), source)
    }

    /// Read a standalone local views file. Changes on disk require an explicit reload.
    ///
    /// # Errors
    /// Reports invalid definitions, unsupported files and read failures.
    pub fn load(file: &Partition, path: &Path) -> Result<Self> {
        Self::from_toml(file, &document(path)?)
    }

    /// Install a complete newer generation in memory without modifying any file.
    ///
    /// # Errors
    /// A rejected document or a conflicting generation keeps the current views.
    pub fn reload(&self, source: &str) -> Result<()> {
        let next = Generation::build(&self.schema, source)?;
        let mut active = self.active.write().map_err(|_| Error::Conflict)?;
        if next.number <= active.number {
            return Err(Error::Conflict);
        }
        let old = std::mem::replace(&mut *active, next);
        drop(active);
        drop(old);
        Ok(())
    }

    fn lookup(&self, name: &str) -> Result<(u64, Arc<Plan>)> {
        let active = self.active.read().map_err(|_| Error::Conflict)?;
        let plan = active.plans.get(name).ok_or(Error::Unsupported)?;
        Ok((active.number, Arc::clone(plan)))
    }

    /// Describe the active plan, function versions and dependencies without a scan.
    ///
    /// # Errors
    /// Rejects missing views or an unavailable catalog.
    pub fn explain(&self, name: &str) -> Result<String> {
        let (generation, plan) = self.lookup(name)?;
        Ok(format!(
            "generation={generation} {}",
            fingerprint::explain(&self.schema, &plan)
        ))
    }

    /// Pin the current plan to a concrete snapshot. Catalog reloads do not affect it.
    ///
    /// # Errors
    /// Rejects mismatched schemas, foreign guards and unknown names.
    pub fn bind<'a>(
        &self,
        name: &str,
        file: &'a Partition,
        guard: &'a Guard<'a>,
    ) -> Result<ViewBinding<'a>> {
        file.check_guard(guard)?;
        let schema = file.schema();
        if schema.contract_hash != self.schema.contract_hash
            || schema.schema_hash != self.schema.schema_hash
        {
            return Err(Error::ContractMismatch);
        }
        self.pin(name, file, guard, schema)
    }

    fn pin<'a>(
        &self,
        name: &str,
        file: &'a Partition,
        guard: &'a Guard<'a>,
        plan_schema: &'a Record,
    ) -> Result<ViewBinding<'a>> {
        let (generation, plan) = self.lookup(name)?;
        Ok(ViewBinding {
            file,
            guard,
            plan_schema,
            plan,
            generation,
        })
    }
}

impl Inspector {
    /// Check every definition against the file header and describe one named view.
    ///
    /// # Errors
    /// Reports configuration errors, unsupported views and file access failures.
    pub fn explain_view(&self, path: &Path, name: &str) -> Result<String> {
        ViewCatalog::new(&self.header.schema, &document(path)?)?.explain(name)
    }
}

/// A plan and its snapshot. Arguments belong to individual calls.
pub struct ViewBinding<'a> {
    file: &'a Partition,
    guard: &'a Guard<'a>,
    // The descriptor that sealed the plan, even when the file has more fields.
    plan_schema: &'a Record,
    plan: Arc<Plan>,
    generation: u64,
}

impl ViewBinding<'_> {
    /// Catalog generation at the time of binding.
    #[must_use]
    pub const fn generation(&self) -> u64 {
        self.generation
    }

    /// Immutable typed definition retained by this binding.
    #[must_use]
    pub fn plan(&self) -> &Plan {
        &self.plan
    }

    /// Bind a row view without touching data pages. Aggregate views require
    /// [`Self::aggregate`] or [`Self::read`].
    ///
    /// # Errors
    /// Rejects missing, extra, malformed or incompatible values.
    pub fn query(&self, parameters: &[Value]) -> Result<Query> {
        binding::query(self.plan_schema, &self.plan, parameters)
    }

    /// Materialize projected rows at the pinned snapshot.
    ///
    /// # Errors
    /// Reports argument, snapshot and scan errors.
    pub fn read(&self, parameters: &[Value]) -> Result<Vec<Row>> {
        if self.plan.definition.aggregate {
            return Ok(self
                .aggregate(parameters, std::num::NonZeroUsize::MIN)?
                .rows);
        }
        self.file
            .read(self.guard, &self.query(parameters)?)?
            .materialize()
    }
}

impl Executor for ViewBinding<'_> {
    type Output = Vec<Row>;

    fn execute(
        &self,
        snapshot: &impl Snapshot,
        plan: &Plan,
        parameters: &[Value],
    ) -> Result<Self::Output> {
        // Snapshot coordinates alone cannot establish handle identity.
        if !std::ptr::addr_eq(snapshot, self.guard)
            || snapshot.partition() != self.guard.partition()
            || snapshot.visible_through() != self.guard.visible_through()
            || snapshot.generation() != self.guard.generation()
        {
            return Err(Error::InvalidSnapshot);
        }
        if !std::ptr::eq(plan, self.plan()) {
            fingerprint::verify(self.plan_schema, plan, self.plan())?;
        }
        // Only execute the immutable definition retained during binding.
        self.read(parameters)
    }
}
