//! Explicit materialization for immutable snapshot inputs.
use super::{ViewBinding, ViewCatalog, binding, ledger::Ledger, rollup::Groups};
use crate::{
    CommitSeq, Error, Result, Value,
    concurrency::{Snapshot, Snapshots},
    engine::{CompactionOptions, Guard, Partition, Row, data, disk::saved::Record, index::Catalog},
    materialization::{Materializer, Policy},
    views::{Expr, Plan},
};
use std::{collections::BTreeSet, num::NonZeroUsize, sync::Arc};

/// One aggregate, fixed arguments and a pinned catalog generation.
pub struct SavedView<'a> {
    file: &'a Partition,
    plan: Arc<Plan>,
    generation: u64,
    parameters: Vec<Value>,
    key: [u8; 32],
    policy: Policy,
}

/// A materialized read, including the amount of source data used.
#[derive(Debug)]
#[non_exhaustive]
pub struct SavedReport {
    pub rows: Vec<Row>,
    /// Commit covered by a matching record, zero for an uncovered query.
    pub through: u64,
    /// Encoded group state block used for this read, excluding the version ledger.
    pub state_bytes: usize,
    /// Number of groups that retained their prior contributions.
    pub reused: usize,
    /// Old groups invalidated by a removal or replacement.
    pub invalidated: usize,
    /// Visible rows decoded for reduction, excluding directory construction.
    pub source_rows: usize,
    /// Entries added since the stored snapshot.
    pub added: usize,
    /// Entries superseded or deleted since the stored snapshot.
    pub removed: usize,
    /// How this result was obtained.
    pub reason: &'static str,
}

/// Work performed for one synchronous refresh.
#[derive(Debug)]
#[non_exhaustive]
pub struct RefreshReport {
    pub through: u64,
    pub source_rows: usize,
    /// Stored page bytes read by the reduction, counting rereads but excluding directory construction.
    pub page_bytes: u64,
    /// Optional record traffic, excluding compaction or sealing itself.
    pub written: usize,
}

fn request(plan: &Plan, parameters: &[Value]) -> [u8; 32] {
    let mut hash = blake3::Hasher::new();
    hash.update(b"MPBlazeBase/materialized/v1");
    hash.update(&plan.view_hash);
    for value in parameters {
        hash.update(&(value.len() as u64).to_le_bytes())
            .update(value);
    }
    *hash.finalize().as_bytes()
}

impl ViewCatalog {
    /// Select a materialization strategy for one aggregate and argument set.
    ///
    /// # Errors
    /// Rejects incompatible files, arguments, aggregate operations or policies.
    pub fn materialized<'a>(
        &self,
        name: &str,
        file: &'a Partition,
        policy: Policy,
        parameters: &[Value],
    ) -> Result<SavedView<'a>> {
        let (generation, plan) = self.lookup(name)?;
        if self.schema.schema_hash != file.schema().schema_hash
            || self.schema.contract_hash != file.schema().contract_hash
        {
            return Err(Error::ContractMismatch);
        }
        match policy {
            Policy::Incremental => return Err(Error::Unsupported),
            Policy::Disabled => {}
            Policy::OnCompaction | Policy::OnSeal => {
                let ordered = plan.definition.expressions.iter().any(|e| {
                    matches!(e, Expr::Call {function,..} if matches!(function.as_str(), "open" | "close"))
                });
                if !file.header.compactable()
                    || file.header.journal()
                    || matches!(policy, Policy::OnSeal) && !file.header.sealable()
                    || plan.group_by.is_empty()
                    || plan.filter.is_some()
                    || !plan.order.is_empty()
                    || ordered
                {
                    return Err(Error::Unsupported);
                }
            }
        }
        binding::input(file.schema(), &plan, parameters)?;
        Ok(SavedView {
            file,
            key: request(&plan, parameters),
            plan,
            generation,
            policy,
            parameters: parameters.to_vec(),
        })
    }
}

impl SavedView<'_> {
    fn setup(&self) -> Result<(Groups, Vec<usize>)> {
        let schema = self.file.schema();
        let (query, intervals) = binding::input(schema, &self.plan, &self.parameters)?;
        let groups = Groups::new(&self.plan, &query.projection, &intervals)?;
        let map = data::field_indices(schema);
        Ok((groups, query.projection.iter().map(|id| map[id]).collect()))
    }

    fn visit(
        &self,
        guard: &Guard<'_>,
        catalog: &Catalog,
        positions: &[usize],
        columns: &[usize],
        mut apply: impl FnMut(usize, &Row) -> Result<()>,
    ) -> Result<u64> {
        let mut reader = catalog.reader(self.file.schema(), self.file.frames(guard)?);
        for chunk in positions.chunks(1024) {
            let rows = reader.project(chunk, columns)?;
            for (&pos, row) in chunk.iter().zip(&rows) {
                apply(pos, row)?;
            }
        }
        Ok(reader.page_bytes)
    }

    fn build(&self, guard: &Guard<'_>, catalog: &Catalog) -> Result<(Vec<u8>, u64)> {
        if catalog.by_sort.len() > data::MAX_CELLS {
            return Err(Error::Backpressure);
        }
        let (mut groups, columns) = self.setup()?;
        let mut ledger = Ledger::new();
        let page_bytes = self.visit(guard, catalog, &catalog.by_sort, &columns, |pos, row| {
            ledger.push(catalog.version(pos)?, groups.track(row, pos as u64)?)
        })?;
        Ok((ledger.encode(&groups.export()?)?, page_bytes))
    }

    fn stored(&self) -> Result<Option<Record>> {
        let disk = self.file.state()?.disk.read_view();
        let result = disk.saved();
        // A writer may have installed the header but failed its last barrier.
        if self.file.state()?.access == crate::engine::Access::Failed {
            return Err(Error::UnknownOutcome);
        }
        result
    }

    fn compatible(&self, record: &Record) -> bool {
        record.key == self.key && record.seal == matches!(self.policy, Policy::OnSeal)
    }

    fn check_name(&self, name: &str) -> Result<()> {
        if self.plan.definition.name != name {
            return Err(Error::Unsupported);
        }
        Ok(())
    }

    fn fallback(&self, guard: &Guard<'_>, reason: &'static str) -> Result<SavedReport> {
        let view = ViewBinding {
            file: self.file,
            guard,
            plan_schema: self.file.schema(),
            plan: Arc::clone(&self.plan),
            generation: self.generation,
        };
        let result = view.aggregate(&self.parameters, NonZeroUsize::MIN)?;
        Ok(SavedReport {
            rows: result.rows,
            through: 0,
            state_bytes: 0,
            reused: 0,
            invalidated: 0,
            source_rows: if result.stats.exact_count {
                0
            } else {
                result
                    .stats
                    .input_rows
                    .try_into()
                    .map_err(|_| Error::Corrupt)?
            },
            added: 0,
            removed: 0,
            reason,
        })
    }

    /// Evaluate this view at exactly the supplied snapshot. No cache writes occur.
    ///
    /// # Errors
    /// Reports an invalid snapshot, corrupt source or an aggregate error.
    pub fn read(&self, guard: &Guard<'_>) -> Result<SavedReport> {
        self.file.check_guard(guard)?;
        if matches!(self.policy, Policy::Disabled) {
            return self.fallback(guard, "disabled");
        }
        let record = match self.stored() {
            Ok(Some(record)) if self.compatible(&record) => record,
            Ok(Some(_)) => return self.fallback(guard, "dependencies"),
            Ok(None) => return self.fallback(guard, "missing"),
            Err(Error::UnknownOutcome) => return Err(Error::UnknownOutcome),
            Err(_) => return self.fallback(guard, "unavailable"),
        };
        let through = guard.visible_through();
        if through < record.through {
            return self.fallback(guard, "older_snapshot");
        }
        let catalog = self.file.catalog(guard)?;
        if catalog.by_sort.len() > data::MAX_CELLS {
            return self.fallback(guard, "capacity");
        }
        let cold = self.file.state()?.saved_digest != Some(record.digest);
        if cold {
            if through != record.through {
                return self.fallback(guard, "unverified_prefix");
            }
            match self.build(guard, catalog) {
                Ok((payload, _)) if payload == record.payload => {}
                Ok(_) | Err(Error::Backpressure) => {
                    return self.fallback(guard, "unverified_state");
                }
                Err(error) => return Err(error),
            }
            self.file.state()?.saved_digest = Some(record.digest);
        }
        if through == record.through {
            let (mut groups, _) = self.setup()?;
            let states = Ledger::states(&record.payload)?;
            let reused = groups.restore(states, &BTreeSet::new())?;
            return Ok(SavedReport {
                rows: groups.finish()?.0,
                state_bytes: states.len(),
                through,
                reused,
                invalidated: 0,
                source_rows: if cold { catalog.by_sort.len() } else { 0 },
                added: 0,
                removed: 0,
                reason: if cold { "verified" } else { "exact" },
            });
        }
        self.reconcile(guard, catalog, &record)
    }

    fn reconcile(
        &self,
        guard: &Guard<'_>,
        catalog: &Catalog,
        record: &Record,
    ) -> Result<SavedReport> {
        let (delta, states) = Ledger::changes(&record.payload, record.through, catalog)?;
        let (mut groups, columns) = self.setup()?;
        let reused = groups.restore(states, &delta.dirty)?;
        self.visit(guard, catalog, &delta.pending, &columns, |pos, row| {
            groups.push(row, pos as u64)
        })?;
        Ok(SavedReport {
            rows: groups.finish()?.0,
            state_bytes: states.len(),
            through: record.through,
            reused,
            invalidated: delta.dirty.len(),
            source_rows: delta.pending.len(),
            added: delta.added,
            removed: delta.removed,
            reason: "reconciled",
        })
    }

    /// Compact or seal and install a single optional result at the requested commit.
    ///
    /// # Errors
    /// Refuses stale requests, busy owners, incompatible tails and unavailable capacity.
    /// A failed cache write may follow a completed compaction. Reopen after lost I/O.
    pub fn refresh_report(&self, through: CommitSeq) -> Result<RefreshReport> {
        let seal = match self.policy {
            Policy::OnSeal => true,
            Policy::OnCompaction => false,
            _ => return Err(Error::Unsupported),
        };
        {
            let state = self.file.state()?;
            state.writable()?;
            state.disk.check_saved_tail()?;
        }
        let ((payload, page_bytes), source_rows) = {
            let guard = self.file.snapshot()?;
            if guard.visible_through() != through {
                return Err(Error::Conflict);
            }
            let catalog = self.file.catalog(&guard)?;
            (self.build(&guard, catalog)?, catalog.by_sort.len())
        };
        let mut written = 0;
        let mut save = |state: &mut crate::engine::State| {
            if state.disk.generation() != through {
                return Err(Error::Conflict);
            }
            state.disk.check_saved_tail()?;
            let mut digest = None;
            state.persist_owned(|disk| {
                let record = disk.write_saved(self.key, through, seal, &payload)?;
                written = record.written;
                digest = Some(record.digest);
                Ok(())
            })?;
            state.saved_digest = digest;
            Ok(())
        };
        if seal {
            self.file
                .finalize_with(self.file.header.partition, false, Some(&mut save))?;
        } else {
            self.file.rewrite(&CompactionOptions::default(), false)?;
            let _job = self.file.rewrite.try_lock().map_err(|_| Error::Conflict)?;
            let mut state = self.file.state()?;
            state.writable()?;
            save(&mut state)?;
        }
        Ok(RefreshReport {
            through,
            source_rows,
            page_bytes,
            written,
        })
    }
}

impl Materializer for SavedView<'_> {
    fn refresh(&self, name: &str, through: CommitSeq) -> Result<()> {
        self.check_name(name)?;
        self.refresh_report(through).map(drop)
    }
    fn progress(&self, name: &str) -> Result<CommitSeq> {
        self.check_name(name)?;
        if matches!(self.policy, Policy::Disabled) {
            return Ok(0);
        }
        Ok(self
            .stored()?
            .filter(|r| self.compatible(r))
            .map_or(0, |r| r.through))
    }
}
