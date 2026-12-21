//! Expiry is a partition rewrite. Recovery records share its checksummed
//! checkpoint and its two publication slots, never an independently synced log.
mod codec;
mod expire;
pub(super) mod policy;
mod restore;
mod rules;
#[cfg(test)]
#[path = "ttl.tests.rs"]
mod tests;

use super::{
    CompactionOptions, CompactionReport, Guard, Header, Local, Partition, Row, checkpoint, data,
    delta::{self, Mark},
    disk,
    index::Catalog,
    pack,
};
use crate::{
    Error, PartitionId, Result,
    compaction::ttl::{Control, Preview, Rule, TableRules},
    concurrency::{Snapshot, Snapshots},
    config::Settings,
    mutation::Version,
    schema::Record,
};
use std::time::{SystemTime, UNIX_EPOCH};

type Origin = (u64, u32);
type Digest = [u8; 32];

#[derive(Default)]
struct Ledger {
    managed: bool,
    revision: u64,
    rules: Vec<Rule>,
    events: Vec<Event>,
}

struct Event {
    sequence: u64,
    policy_revision: u64,
    published: i64,
    rules: Vec<Matched>,
    entries: Vec<Entry>,
}

struct Matched {
    index: u32,
    name: Option<String>,
    identity: Digest,
    until: Option<i64>,
    expired: bool,
}

struct Entry {
    origin: Origin,
    // The point tombstone uses the original revision and a new operation.
    barrier: Option<(Digest, u64, u32)>,
    hits: Vec<u32>,
    payload: Vec<u8>,
    restored: Option<Origin>,
    protected: bool,
}

struct Image {
    rows: Vec<Row>,
    marks: Vec<Mark>,
    origins: Vec<Origin>,
}

fn now() -> Result<i64> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|d| i64::try_from(d.as_nanos()).ok())
        .ok_or(Error::Unsupported)
}

pub(super) fn validate_metadata(header: &Header, metadata: &[u8]) -> Result<()> {
    codec::decode(&header.schema, metadata).map(drop)
}

impl TableRules for Local {
    fn bind_ttl(&self, settings: &Settings, schema: &Record) -> Result<Option<Vec<Rule>>> {
        policy::bind(settings, schema)
    }
}

impl Image {
    // The catalog has already checked the complete pinned prefix. Keep all
    // deletion floors, and only the rows selected by normal winner resolution.
    fn read(file: &Partition, guard: &Guard<'_>, catalog: &Catalog) -> Result<Self> {
        let positions = catalog.rewrite_rows();
        let mut frames = file.frames(guard)?;
        let mut stream = checkpoint::Stream::new(&frames);
        let mut rows = Vec::with_capacity(positions.len());
        let mut marks = Vec::with_capacity(positions.len());
        let mut origins = Vec::with_capacity(positions.len());
        let mut base = 0;
        while let Some((_, payload)) = frames.next_payload()? {
            let (pages, tags, _) = stream.next(&file.header, payload, None)?;
            if pages.is_empty() {
                continue;
            }
            let mut tags = tags.into_iter();
            for row in data::decode(file.schema(), pages)? {
                let mark = tags.next().unwrap_or(Mark::Put);
                if positions.get(rows.len()) == Some(&base) {
                    let token = catalog.version(base)?;
                    origins.push((token.commit_seq, token.op_index));
                    marks.push(mark);
                    rows.push(row);
                }
                base += 1;
            }
        }
        if rows.len() != positions.len() {
            return Err(Error::Corrupt);
        }
        Ok(Self {
            rows,
            marks,
            origins,
        })
    }

    fn live_input(&self, file: &Partition, ledger: &Ledger) -> Result<u64> {
        // Count logical input, including still retained recovery values.
        // Rule text, history, positions and frame headers are output overhead.
        let mut live: usize = ledger
            .events
            .iter()
            .flat_map(|e| &e.entries)
            .map(|e| e.payload.len())
            .sum();
        if !self.rows.is_empty() {
            let schema = file.schema();
            live += data::encoded_size(schema, &self.rows)?
                - data::pages::pack::overhead(schema.fields.len());
            if file.header.mutations() {
                live += delta::prefix(schema, &self.marks, data::MAX_BYTES)?.len()
                    - delta::HEADER_BYTES;
            }
        }
        Ok(live as u64)
    }

    fn encode(&self, file: &Partition, ledger: &Ledger) -> Result<Vec<u8>> {
        let schema = file.schema();
        let body = if self.rows.is_empty() {
            Vec::new()
        } else if file.header.mutations() {
            delta::encode(schema, &self.rows, &self.marks)?
        } else {
            data::encode_rows(schema, &self.rows, data::encoded_size(schema, &self.rows)?)?
        };
        checkpoint::encode_ttl(&codec::encode(ledger)?, &self.origins, &body)
    }
}

struct Change {
    logical: bool,
    changed: bool,
    valid_until: Option<i64>,
    deleted: usize,
}

impl Change {
    fn metadata(changed: bool) -> Self {
        Self {
            logical: false,
            changed,
            valid_until: None,
            deleted: 0,
        }
    }
}

impl Partition {
    fn ttl_guard(&self, id: PartitionId) -> Result<Guard<'_>> {
        if !self.header.ttl() {
            return Err(Error::Unsupported);
        }
        if self.header.table_ttl() != self.ttl_binding.is_some() {
            return Err(Error::Conflict);
        }
        if self.header.partition != id {
            return Err(Error::ContractMismatch);
        }
        if let Some(binding) = &self.ttl_binding {
            // Pin the row generation while reload is still excluded.
            binding.with_current(|| self.snapshot())
        } else {
            self.snapshot()
        }
    }

    fn ledger(&self, guard: &Guard<'_>) -> Result<Ledger> {
        // Validate the entire chain up to the pinned root even for history-only reads.
        self.catalog(guard)?;
        let mut frames = self.frames(guard)?;
        let mut ledger = match frames.next_payload()? {
            Some((_, payload)) => checkpoint::ttl_metadata(payload)?
                .map(|bytes| codec::decode(self.schema(), bytes))
                .transpose()?
                .unwrap_or_default(),
            None => Ledger::default(),
        };
        if ledger
            .events
            .last()
            .is_some_and(|e| e.sequence > guard.visible_through())
        {
            return Err(Error::Corrupt);
        }
        if let Some(binding) = &self.ttl_binding {
            if ledger.revision > binding.revision || (!ledger.managed && ledger.revision != 0) {
                return Err(Error::Conflict);
            }
            ledger.managed = true;
            ledger.revision = binding.revision;
            ledger.rules.clone_from(binding.rules.as_ref());
        } else if ledger.managed {
            return Err(Error::Conflict);
        }
        Ok(ledger)
    }

    fn publish_image(
        &self,
        guard: &Guard<'_>,
        payload: &[u8],
        rows: usize,
        change: &Change,
    ) -> Result<()> {
        let epoch = guard.generation();
        let reservation = {
            let state = self.state()?;
            state.writable()?;
            state.disk.reserve_ttl(
                epoch,
                payload.len(),
                rows,
                change.logical || guard.visible_through() == 0,
            )?
        };
        let prepared = reservation.write(payload)?;
        let install = || {
            let mut state = self.state()?;
            state.writable()?;
            if state.disk.epoch() != epoch
                || change
                    .valid_until
                    .is_some_and(|until| now().map_or(true, |v| v >= until))
            {
                return Err(Error::Conflict);
            }
            state.persist(|disk| disk.publish(prepared))?;
            state.usage = state.disk.usage()?;
            state.maximum = None;
            Ok(())
        };
        if let Some(binding) = &self.ttl_binding {
            binding.with_current(install)
        } else {
            install()
        }
    }

    fn modify_ledger<T>(
        &self,
        id: PartitionId,
        edit: impl FnOnce(&mut Ledger, &mut Image, &Catalog, u64) -> Result<(Change, T)>,
    ) -> Result<T> {
        let _job = self.rewrite.try_lock().map_err(|_| Error::Conflict)?;
        let guard = self.ttl_guard(id)?;
        self.state()?.writable()?;
        let mut ledger = self.ledger(&guard)?;
        let catalog = self.catalog(&guard)?;
        let mut image = Image::read(self, &guard, catalog)?;
        let (change, result) = edit(
            &mut ledger,
            &mut image,
            catalog,
            guard
                .visible_through()
                .checked_add(1)
                .ok_or(Error::OutOfSpace)?,
        )?;
        if change.changed {
            let payload = image.encode(self, &ledger)?;
            self.publish_image(&guard, &payload, image.rows.len(), &change)?;
        }
        Ok(result)
    }

    /// Apply due TTL rules and reclaim expired recovery copies, even for one run.
    /// Also compact obsolete versions when there are multiple input groups.
    ///
    /// # Errors
    /// Reports an unsupported profile, stale binding, budget or publication failure.
    pub fn run_ttl(&self) -> Result<CompactionReport> {
        // A small new batch may have a long history. This scheduled operation
        // has no caller-supplied ratio cap and retains the absolute byte cap.
        let mut options = CompactionOptions::default();
        options.budget.max_amplification_milli = std::num::NonZeroU32::MAX;
        self.rewrite_ttl(&options, false, true, false)
    }

    pub(super) fn rewrite_ttl(
        &self,
        options: &CompactionOptions,
        dry_run: bool,
        automatic: bool,
        defrag: bool,
    ) -> Result<CompactionReport> {
        let _job = self.rewrite.try_lock().map_err(|_| Error::Conflict)?;
        if !matches!(
            options.strategy,
            crate::accelerators::CompactionStrategy::Automatic
        ) {
            return Err(Error::Unsupported);
        }
        let guard = self.ttl_guard(self.header.partition)?;
        let (space, groups) = {
            let state = self.state()?;
            if !dry_run {
                state.writable()?;
            }
            if state.disk.epoch() != guard.generation() {
                return Err(Error::Conflict);
            }
            (state.disk.space()?, state.disk.frame_count())
        };
        let scratch = guard.usage.bytes.saturating_mul(6).saturating_add(
            guard
                .usage
                .rows
                .saturating_mul(self.schema().fields.len())
                .saturating_mul(384),
        );
        if space.active_bytes > options.max_input_bytes as u64
            || scratch > options.max_scratch_bytes
        {
            return Err(Error::Backpressure);
        }
        let mut report = CompactionReport {
            source_epoch: guard.generation(),
            input_groups: groups,
            input_rows: guard.usage.rows,
            reserve_bytes: space.reserve_bytes,
            scratch_bytes: scratch,
            trimmable_bytes: if space.bank == 0 { space.tail_bytes } else { 0 },
            ..CompactionReport::default()
        };
        let mut ledger = self.ledger(&guard)?;
        let catalog = self.catalog(&guard)?;
        let mut image = Image::read(self, &guard, catalog)?;
        report.live_bytes = image.live_input(self, &ledger)?;
        let change = if defrag {
            Change::metadata(false)
        } else {
            ledger.expire(
                self.schema(),
                &mut image,
                guard
                    .visible_through()
                    .checked_add(1)
                    .ok_or(Error::OutOfSpace)?,
                now()?,
            )?
        };
        report.ttl_deleted = change.deleted;
        report.retained_rows = image.rows.len();
        if groups == 0 || (defrag && space.bank == 0) {
            if defrag && !dry_run {
                report.truncated_bytes = self.trim()?;
            }
            return Ok(report);
        }
        if automatic && !change.changed && (groups < 2 || image.rows.len() == guard.usage.rows) {
            return Ok(report);
        }
        let payload = image.encode(self, &ledger)?;
        report.output_bytes = payload.len() as u64 + disk::REWRITE_OVERHEAD;
        report.obsolete_bytes = space
            .active_bytes
            .saturating_sub(payload.len() as u64 + disk::FRAME_OVERHEAD);
        report.score = u64::from(change.changed || report.retained_rows < report.input_rows) * 4;
        pack::check_budget(report.live_bytes, report.output_bytes, &options.budget)?;
        if !dry_run {
            self.publish_image(&guard, &payload, image.rows.len(), &change)?;
            report.published = true;
            drop(guard);
            if defrag {
                report.truncated_bytes = self.trim()?;
            }
        }
        Ok(report)
    }
}

impl Control for Partition {
    fn revision(&self, id: PartitionId) -> Result<u64> {
        Ok(self.ledger(&self.ttl_guard(id)?)?.revision)
    }

    fn replace(&self, id: PartitionId, expected_revision: u64, rules: Vec<Rule>) -> Result<u64> {
        if self.ttl_binding.is_some() {
            return Err(Error::Conflict);
        }
        policy::validate(self.schema(), &rules)?;
        self.modify_ledger(id, |ledger, _, _, _| {
            if expected_revision != ledger.revision {
                return Err(Error::Conflict);
            }
            ledger.revision = ledger.revision.checked_add(1).ok_or(Error::OutOfSpace)?;
            ledger.rules = rules;
            Ok((Change::metadata(true), ledger.revision))
        })
    }

    fn preview(&self, id: PartitionId, cutoff_utc_ns: i64) -> Result<Preview> {
        let guard = self.ttl_guard(id)?;
        let ledger = self.ledger(&guard)?;
        let image = Image::read(self, &guard, self.catalog(&guard)?)?;
        Ok(Preview {
            cutoff_utc_ns,
            snapshot_generation: guard.generation(),
            policy_revision: ledger.revision,
            deletion_candidates: ledger.preview(self.schema(), &image, cutoff_utc_ns)?,
        })
    }
}
