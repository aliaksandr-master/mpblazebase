//! A single job builds a bounded replacement from a pinned run set. The
//! foreground owner stays free to publish until the short root switch.
use super::{Disk, Header, Inspector, Partition, Usage, data, disk, inspect_usage, pack};
use crate::{
    Error, PartitionId, Result,
    accelerators::{CompactionControl, CompactionStrategy, RewriteBudget},
    compaction::{Control, Policy},
    concurrency::{Snapshot, Snapshots},
    maintenance::{Command, CommandControl, Diagnostic, Mode},
};
use std::{
    path::Path,
    sync::Arc,
    thread::{self, JoinHandle},
};

mod options;
pub use options::CompactionOptions;
#[cfg(test)]
#[path = "maintenance.tests.rs"]
mod tests;

// Reserve room for one checkpoint before accepting an append. Already
// checkpointed rows have their origin and marker in the payload.
pub(super) fn bound(usage: Usage, width: usize, packed: u64) -> Result<()> {
    let extra = usage
        .rows
        .checked_sub(usize::try_from(packed).map_err(|_| Error::Corrupt)?)
        .ok_or(Error::Corrupt)?;
    let overhead = extra
        .saturating_mul(13)
        .saturating_add(if packed == 0 { 20 } else { 0 });
    if usage.rows.saturating_mul(width) > data::MAX_CELLS
        || usage.bytes.saturating_add(overhead) > data::MAX_BYTES
    {
        return Err(Error::Backpressure);
    }
    Ok(())
}

/// Measurements for a completed rewrite, rejected automatic candidate
/// or preview. Output includes the replacement frame and both root slots.
#[derive(Debug, Default)]
#[non_exhaustive]
pub struct CompactionReport {
    pub published: bool,
    pub source_epoch: u64,
    /// Address space available for a replacement at the source epoch.
    pub reserve_bytes: u64,
    /// Estimated memory required for this pass, excluding file cache.
    pub scratch_bytes: usize,
    pub input_groups: u64,
    pub delta_groups: usize,
    pub input_rows: usize,
    pub retained_rows: usize,
    /// Unique occurrences removed by TTL (or selected in a dry run).
    pub ttl_deleted: usize,
    pub live_bytes: u64,
    pub output_bytes: u64,
    pub obsolete_bytes: u64,
    pub score: u64,
    /// Unprotected tail bytes that could be released without a bank move.
    pub trimmable_bytes: u64,
    pub truncated_bytes: u64,
}

impl CompactionReport {
    fn diagnostic(&self) -> Diagnostic {
        let milli = if self.live_bytes == 0 {
            0
        } else {
            self.output_bytes
                .saturating_mul(1000)
                .div_ceil(self.live_bytes)
        };
        Diagnostic {
            component: "compaction".into(),
            message: format!(
                "published={} source_epoch={} reserve_bytes={} scratch_bytes={} groups={} delta_groups={} input_rows={} retained_rows={} live_bytes={} output_bytes={} obsolete_bytes={} amplification_milli={milli} score={} trimmable_bytes={} truncated_bytes={}",
                self.published,
                self.source_epoch,
                self.reserve_bytes,
                self.scratch_bytes,
                self.input_groups,
                self.delta_groups,
                self.input_rows,
                self.retained_rows,
                self.live_bytes,
                self.output_bytes,
                self.obsolete_bytes,
                self.score,
                self.trimmable_bytes,
                self.truncated_bytes
            ),
        }
    }
}

fn space(disk: &Disk) -> Result<Diagnostic> {
    let s = disk.space()?;
    let internal = if s.bank == 1 { s.bank_bytes } else { 0 };
    let arena = internal + s.active_bytes;
    let fragmentation = (s.internal_free * 1000)
        .checked_div(arena)
        .map_or_else(|| "empty".into(), |v| v.to_string());
    Ok(Diagnostic {
        component: "arena".into(),
        message: format!(
            "epoch={} bank={} file_bytes={} active_bytes={} pinned_bytes={} reusable_bytes={} reserve_bytes={} internal_free={} tail_bytes={} fragmentation_milli={fragmentation}",
            disk.epoch(),
            s.bank,
            s.file_bytes,
            s.active_bytes,
            s.pinned_bytes,
            s.reusable_bytes,
            s.reserve_bytes,
            s.internal_free,
            s.tail_bytes
        ),
    })
}

impl Inspector {
    pub(super) fn analyze(&self) -> Result<Vec<Diagnostic>> {
        if !self.header.compactable() {
            return Err(Error::Unsupported);
        }
        let usage = inspect_usage(&self.disk, &self.header)?;
        let header = Header::decode(self.disk.header(), true)?;
        Partition::new(header, self.disk.read_view(), usage, true).execute(
            Command::Analyze,
            Mode::ReadOnly,
            true,
        )
    }
}

impl Partition {
    fn require_compaction(&self, id: PartitionId) -> Result<()> {
        if !self.header.compactable() {
            return Err(Error::Unsupported);
        }
        if self.header.partition != id {
            return Err(Error::ContractMismatch);
        }
        Ok(())
    }

    /// Preview or execute one explicit rewrite, even with manual scheduling.
    /// A preview reads the pinned input and validates the output budget.
    ///
    /// # Errors
    /// Reports contention, a stale generation, invalid inputs, exhausted
    /// limits or failure to make the new roots durable.
    pub fn rewrite(&self, options: &CompactionOptions, dry_run: bool) -> Result<CompactionReport> {
        self.run(options, dry_run, false, false)
    }

    /// Start one automatic scoring pass on a dedicated thread. Manual mode
    /// starts no worker. Join the returned handle to observe the outcome.
    ///
    /// # Errors
    /// Rejects unsupported files, inactive writers and thread startup failure.
    pub fn schedule(
        self: &Arc<Self>,
        options: CompactionOptions,
    ) -> Result<Option<JoinHandle<Result<CompactionReport>>>> {
        self.require_compaction(self.header.partition)?;
        self.state()?.writable()?;
        if matches!(options.policy, Policy::Manual) {
            return Ok(None);
        }
        let owner = Arc::clone(self);
        Ok(Some(
            thread::Builder::new()
                .name("mpblaze-compact".into())
                .spawn(move || owner.run(&options, false, true, false))?,
        ))
    }

    fn run(
        &self,
        options: &CompactionOptions,
        dry_run: bool,
        automatic: bool,
        defrag: bool,
    ) -> Result<CompactionReport> {
        self.require_compaction(self.header.partition)?;
        if self.header.ttl() {
            return self.rewrite_ttl(options, dry_run, automatic, defrag);
        }
        let _job = self.rewrite.try_lock().map_err(|_| Error::Conflict)?;
        let guard = self.snapshot()?;
        let epoch = guard.generation();
        let (space, groups) = {
            let state = self.state()?;
            if state.disk.phase() != disk::Phase::Open {
                return Err(Error::Sealed);
            }
            if !dry_run {
                state.writable()?;
            }
            if state.disk.epoch() != epoch {
                return Err(Error::Conflict);
            }
            (state.disk.space()?, state.disk.frame_count())
        };
        let mut report = CompactionReport {
            source_epoch: epoch,
            reserve_bytes: space.reserve_bytes,
            trimmable_bytes: if space.bank == 0 && space.reserve_bytes != 0 {
                space.tail_bytes
            } else {
                0
            },
            input_groups: groups,
            input_rows: guard.usage.rows,
            ..Default::default()
        };
        if groups == 0 || (automatic && groups < 2) {
            return Ok(report);
        }
        let cells = guard.usage.rows.saturating_mul(self.schema().fields.len());
        let scratch = guard
            .usage
            .bytes
            .saturating_mul(5)
            .saturating_add(cells.saturating_mul(384));
        report.scratch_bytes = scratch;
        if space.active_bytes > options.max_input_bytes as u64
            || scratch > options.max_scratch_bytes
        {
            return Err(Error::Backpressure);
        }
        if defrag && space.bank == 0 {
            // Validate the active prefix before releasing any discarded tail.
            self.catalog(&guard)?;
            report.truncated_bytes = if dry_run { 0 } else { self.trim()? };
            return Ok(report);
        }
        // A retired bank cannot acquire new pins. Avoid a full pass
        // while a previous reader or recovery root still holds it.
        if !dry_run && space.reserve_bytes == 0 {
            return Err(Error::Backpressure);
        }
        let output = pack::build(self, &guard, options.strategy, &options.budget)?;
        report.retained_rows = output.rows;
        report.delta_groups = output.delta_groups;
        report.live_bytes = output.live_bytes;
        report.output_bytes = output.output_bytes;
        report.obsolete_bytes = space
            .active_bytes
            .saturating_sub(output.payload.len() as u64 + disk::FRAME_OVERHEAD);
        // Prefer overlap and reclaimable bytes. Deep run stacks and
        // repeated deltas can also justify a rewrite with no size saving.
        report.score = u64::from(report.input_rows > output.rows) * 4
            + u64::from(report.obsolete_bytes > 0) * 2
            + groups.saturating_sub(1).min(4)
            + (output.delta_groups as u64).min(2);
        if dry_run || automatic && report.score < 4 {
            return Ok(report);
        }
        let reservation = {
            let state = self.state()?;
            state.writable()?;
            state
                .disk
                .reserve(epoch, output.payload.len(), output.rows)?
        };
        let prepared = reservation.write(&output.payload)?;
        pack::check_budget(output.live_bytes, output.output_bytes, &options.budget)?;
        self.install(epoch, prepared)?;
        report.published = true;
        drop(guard);
        if defrag {
            report.truncated_bytes = self.trim()?;
        }
        Ok(report)
    }

    fn install(&self, epoch: u64, prepared: disk::Prepared<super::disk::LocalFile>) -> Result<()> {
        let mut state = self.state()?;
        state.writable()?;
        if state.disk.epoch() != epoch {
            return Err(Error::Conflict);
        }
        state.persist(|disk| disk.publish(prepared))?;
        state.usage = state.disk.usage()?;
        state.maximum = None;
        Ok(())
    }

    pub(super) fn trim(&self) -> Result<u64> {
        let state = self.state()?;
        state.writable()?;
        state.disk.trim()
    }

    /// Run one administrative operation on a closed, compactable file.
    /// Previews and analysis take a shared lock. Apply takes exclusive ownership.
    ///
    /// # Errors
    /// Rejects other profiles, conflicting owners and unsupported operations.
    pub fn maintain_file(path: &Path, command: Command, dry_run: bool) -> Result<Vec<Diagnostic>> {
        if matches!(command, Command::Seal) {
            return Ok(vec![Self::seal_file(path, dry_run)?.diagnostic()]);
        }
        let read_only = dry_run || matches!(command, Command::Analyze);
        let mut disk = Disk::open(path, read_only)?;
        let header = Header::decode(disk.header(), read_only)?;
        if !header.compactable() {
            return Err(Error::Unsupported);
        }
        let usage = inspect_usage(&disk, &header)?;
        if !read_only {
            disk.confirm_recovery()?;
            if header.ttl() && !header.table_ttl() {
                disk.finish_ttl_switch(&header)?;
            }
        }
        Self::new(header, disk, usage, read_only).execute(command, Mode::Administrative, dry_run)
    }
}

impl Control for Partition {
    fn compact(&self, id: PartitionId, policy: Policy) -> Result<()> {
        self.require_compaction(id)?;
        self.run(
            &CompactionOptions::default(),
            false,
            matches!(policy, Policy::Automatic),
            false,
        )
        .map(drop)
    }
    fn defragment(&self, id: PartitionId) -> Result<()> {
        self.require_compaction(id)?;
        self.run(&CompactionOptions::default(), false, false, true)
            .map(drop)
    }
    fn seal(&self, id: PartitionId) -> Result<()> {
        self.finalize(id, false).map(drop)
    }
}

impl CompactionControl for Partition {
    fn compact_with(
        &self,
        id: PartitionId,
        strategy: CompactionStrategy,
        budget: &RewriteBudget,
    ) -> Result<()> {
        self.require_compaction(id)?;
        let options = CompactionOptions {
            strategy,
            budget: RewriteBudget {
                max_output_bytes: budget.max_output_bytes,
                max_amplification_milli: budget.max_amplification_milli,
            },
            ..CompactionOptions::default()
        };
        self.rewrite(&options, false).map(drop)
    }
}

impl CommandControl for Partition {
    fn execute(&self, command: Command, mode: Mode, dry_run: bool) -> Result<Vec<Diagnostic>> {
        self.require_compaction(self.header.partition)?;
        if matches!(command, Command::Seal) && matches!(mode, Mode::Administrative) {
            return Ok(vec![
                self.finalize(self.header.partition, dry_run)?.diagnostic(),
            ]);
        }
        let mut diagnostics = Vec::new();
        if matches!(command, Command::Analyze) {
            let state = self.state()?;
            diagnostics.push(space(&state.disk)?);
            if state.disk.phase() != disk::Phase::Open {
                return Ok(diagnostics);
            }
            drop(state);
            let preview = self.rewrite(&CompactionOptions::default(), true)?;
            diagnostics.push(preview.diagnostic());
            return Ok(diagnostics);
        }
        if !matches!(mode, Mode::Administrative)
            || !matches!(
                command,
                Command::Compact | Command::Optimize | Command::Defragment
            )
        {
            return Err(Error::Unsupported);
        }
        let report = self.run(
            &CompactionOptions::default(),
            dry_run,
            false,
            matches!(command, Command::Defragment),
        )?;
        diagnostics.push(report.diagnostic());
        diagnostics.push(space(&self.state()?.disk)?);
        Ok(diagnostics)
    }
}
