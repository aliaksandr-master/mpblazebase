//! Finalize a strict file without accepting a write past its logical cutoff.
use super::{
    Access, Disk, Guard, Header, Inspector, Partition, Row, Rows, State, Usage, archive, data,
    disk::Phase, inspect_usage, verify,
};
use crate::{
    Error, Key, PartitionId, Result, Ticket,
    accelerators::FileOptions,
    concurrency::{Snapshot, Snapshots},
    maintenance::Diagnostic,
    query::{Query, Reader, SealedPartition, Versioned},
};
use std::path::Path;

#[cfg(test)]
#[path = "seal.tests.rs"]
mod tests;

pub(super) fn phase_name(phase: Phase) -> &'static str {
    match phase {
        Phase::Open => "OPEN",
        Phase::Sealing => "SEALING",
        Phase::Sealed => "SEALED",
    }
}

/// Logical contents and final publication status. A preview has `sealed=false`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct SealReport {
    pub sealed: bool,
    pub through: Ticket,
    pub visible_rows: u64,
    pub digest: [u8; 32],
}

impl SealReport {
    pub(super) fn diagnostic(&self) -> Diagnostic {
        Diagnostic {
            component: "archive".into(),
            message: format!(
                "sealed={} through={} visible_rows={} digest={}",
                self.sealed,
                self.through,
                self.visible_rows,
                blake3::Hash::from(self.digest)
            ),
        }
    }

    fn from_disk(disk: &Disk) -> Result<Self> {
        if disk.phase() != Phase::Sealed {
            return Err(Error::Unsupported);
        }
        let (visible_rows, digest) = disk.seal_info()?;
        Ok(Self {
            sealed: true,
            through: disk.generation(),
            visible_rows,
            digest,
        })
    }
}

/// A verified immutable partition. Its descriptor holds a shared lock.
pub struct SealedFile {
    file: Partition,
    report: SealReport,
}

impl SealedFile {
    /// Borrow the verified, read-only partition for queries and named views.
    #[must_use]
    pub const fn partition(&self) -> &Partition {
        &self.file
    }

    // All read-only opens of a sealed file verify its logical contents.
    pub(super) fn verified(file: Partition) -> Result<Self> {
        let report = {
            let state = file.state()?;
            if state.access != Access::Reader {
                return Err(Error::Unsupported);
            }
            SealReport::from_disk(&state.disk)?
        };
        Ok(Self { file, report })
    }

    /// Final row count, digest and last durable ticket.
    #[must_use]
    pub const fn report(&self) -> SealReport {
        self.report
    }

    /// The immutable schema in storage order.
    #[must_use]
    pub fn schema(&self) -> &crate::schema::Record {
        self.file.schema()
    }
}

impl SealedPartition for SealedFile {}

impl Snapshots for SealedFile {
    type Guard<'a> = Guard<'a>;

    fn snapshot(&self) -> Result<Guard<'_>> {
        self.file.snapshot()
    }
}

impl Reader for SealedFile {
    type Row = Row;
    type Rows<'a> = Rows;

    fn get(&self, guard: &Guard<'_>, key: &Key) -> Result<Option<Versioned<Row>>> {
        self.file.get(guard, key)
    }

    fn read<'a>(&'a self, guard: &'a Guard<'a>, query: &Query) -> Result<Rows> {
        self.file.read(guard, query)
    }
}

impl Inspector {
    pub(super) fn archive_report(&self, usage: Usage, check: bool) -> Result<Diagnostic> {
        let report = SealReport::from_disk(&self.disk)?;
        if check {
            let header = Header::decode(self.disk.header(), true)?;
            let view = Partition::new(header, self.disk.read_view(), usage, true);
            archive::verify(&view, &view.snapshot()?, report.visible_rows, report.digest)?;
        }
        let mut diagnostic = report.diagnostic();
        diagnostic.message.push_str(if check {
            " verified=true"
        } else {
            " verified=false"
        });
        Ok(diagnostic)
    }
}

// Strict admission and root publication share the same state lock. Once
// draining starts, all earlier accepted operations are already durable.
struct Drain<'a>(&'a Partition);

impl Drop for Drain<'_> {
    fn drop(&mut self) {
        if let Ok(mut state) = self.0.state() {
            state.draining = false;
        }
    }
}

type BeforeSeal<'a> = &'a mut dyn FnMut(&mut State) -> Result<()>;

impl State {
    fn seal_owner(&self) -> Result<()> {
        match self.access {
            Access::Reader => Err(Error::Unsupported),
            Access::Closed => Err(Error::StaleOwner),
            Access::Failed => Err(Error::UnknownOutcome),
            Access::Writer => self.disk.check_writer(),
        }
    }
}

impl Partition {
    /// Validate the requested identity, both recovery chains and the content
    /// digest, then return a read-only archive. Options remain unchanged.
    ///
    /// # Errors
    /// Rejects unfinished seals, unsupported profiles, lost locks and corruption.
    pub fn open_sealed(path: &Path, options: &FileOptions) -> Result<SealedFile> {
        let expected = Header::requested(options)?;
        let disk = Disk::open(path, true)?;
        let (header, usage) = super::validate_open(&disk, &expected, true)?;
        let file = Self::new(header, disk, usage, true);
        let report = file.verify_archive()?;
        Ok(SealedFile { file, report })
    }

    /// Finalize or resume a closed partition. A preview uses a shared lock.
    ///
    /// # Errors
    /// Rejects unsupported profiles, competing owners and corrupt inputs.
    /// After an uncertain response reopen and verify before resuming.
    pub fn seal_file(path: &Path, dry_run: bool) -> Result<SealReport> {
        Self::seal_disk(Disk::open(path, dry_run)?, dry_run)
    }

    pub(super) fn seal_disk(disk: Disk, dry_run: bool) -> Result<SealReport> {
        let header = Header::decode(disk.header(), dry_run)?;
        if !header.sealable() {
            return Err(Error::Unsupported);
        }
        let usage = inspect_usage(&disk, &header)?;
        let partition = header.partition;
        // A failed barrier may leave even a complete SEALED root in cache.
        if !dry_run {
            disk.confirm_recovery()?;
        }
        Self::new(header, disk, usage, dry_run).finalize(partition, dry_run)
    }

    pub(super) fn verify_archive(&self) -> Result<SealReport> {
        let report = {
            let state = self.state()?;
            let report = SealReport::from_disk(&state.disk)?;
            verify(&state.disk, &self.header)?;
            report
        };
        archive::verify(self, &self.snapshot()?, report.visible_rows, report.digest)?;
        Ok(report)
    }

    fn drain(&self) -> Result<Drain<'_>> {
        let mut state = self.state()?;
        state.seal_owner()?;
        state.draining = true;
        Ok(Drain(self))
    }

    pub(super) fn finalize(&self, id: PartitionId, dry_run: bool) -> Result<SealReport> {
        self.finalize_with(id, dry_run, None)
    }

    pub(super) fn finalize_with(
        &self,
        id: PartitionId,
        dry_run: bool,
        save: Option<BeforeSeal<'_>>,
    ) -> Result<SealReport> {
        if !self.header.sealable() {
            return Err(Error::Unsupported);
        }
        if self.header.partition != id {
            return Err(Error::ContractMismatch);
        }
        let _job = self.rewrite.try_lock().map_err(|_| Error::Conflict)?;
        if self.state()?.disk.phase() == Phase::Sealed {
            if save.is_some() {
                return Err(Error::Sealed);
            }
            if !dry_run {
                self.state()?.seal_owner()?;
            }
            return self.verify_archive();
        }
        let _drain = if dry_run { None } else { Some(self.drain()?) };
        let before = self.snapshot()?;
        let source = self.state()?.disk.read_view();
        verify(&source, &self.header)?;
        let output = archive::build(self, &before)?;
        self.publish_archive(&before, output, dry_run, save)
    }

    fn publish_archive(
        &self,
        before: &Guard<'_>,
        output: archive::Output,
        dry_run: bool,
        save: Option<BeforeSeal<'_>>,
    ) -> Result<SealReport> {
        if output.rows > data::MAX_CELLS || output.payload.len() > data::MAX_BYTES {
            return Err(Error::Backpressure);
        }
        let report = SealReport {
            sealed: !dry_run,
            through: before.visible_through(),
            visible_rows: output.count,
            digest: output.digest,
        };
        let (prepared, view) = {
            let mut state = self.state()?;
            if state.disk.epoch() != before.generation() {
                return Err(Error::Conflict);
            }
            state.disk.check_seal()?;
            if dry_run {
                return Ok(report);
            }
            state.seal_owner()?;
            state.persist_owned(|disk| disk.discard_pending())?;
            if let Some(save) = save {
                save(&mut state)?;
            }
            state.persist_owned(Disk::begin_seal)?;
            let prepared = state.disk.prepare_seal(&output.payload, output.rows)?;
            let view = state.disk.prepared_view(&prepared)?;
            (prepared, view)
        };
        drop(output.payload);
        let usage = verify(&view, &self.header)?.0;
        let header = Header::decode(view.header(), true)?;
        let candidate = Self::new(header, view, usage, true);
        let after = candidate.snapshot()?;
        archive::verify(&candidate, &after, report.visible_rows, report.digest)?;
        archive::compare_tokens(self, before, &candidate, &after)?;
        let mut state = self.state()?;
        state.seal_owner()?;
        state
            .persist_owned(|disk| disk.finish_seal(prepared, report.visible_rows, report.digest))?;
        state.usage = usage;
        state.maximum = None;
        Ok(report)
    }
}
