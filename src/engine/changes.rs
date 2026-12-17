//! Conditional writes against an immutable prefix. Stage only winning row
//! indices, so a series of patches never needs a second copy of the batch.

use super::{
    Cell, Guard, Partition, Row, Submission, admitted,
    data::{self, Kind},
    delta::{self, Mark},
    expression::{KeyDecoder, decode_key},
    ordered::compare_keys,
};
use crate::{
    Error, Key, Result, Ticket, Value,
    accelerators::{RangeDelete, RangeWriter, RetryPolicy},
    concurrency::{Snapshot, Snapshots},
    mutation::Version,
    schema::Record,
    write::{Batch, Operation},
};
use std::{borrow::Cow, collections::HashMap};

#[cfg(test)]
#[path = "changes.tests.rs"]
mod tests;
mod values;

fn target(operation: &Operation) -> (&Key, u64, Option<Version>) {
    match operation {
        Operation::Put {
            key,
            revision,
            expected,
            ..
        }
        | Operation::Delete {
            key,
            revision,
            expected,
        } => (key, *revision, *expected),
        Operation::Patch {
            key,
            revision,
            patch,
        } => (key, *revision, Some(patch.base)),
    }
}

#[derive(Default)]
struct Base {
    version: Option<Version>,
    live: bool,
    stored: Option<Row>,
}

impl Partition {
    // Resolve only conditional keys. A token check needs just the catalog.
    // Read each touched column page once for all patches on that page.
    fn bases<'a>(
        &self,
        guard: &Guard<'_>,
        ops: &'a [Operation],
        codec: &KeyDecoder,
    ) -> Result<HashMap<&'a Key, Base>> {
        let mut bases = HashMap::new();
        let mut positions = Vec::new();
        let mut requested = Vec::new();
        for op in ops {
            let (key, _, expected) = target(op);
            let Some(token) = expected else { continue };
            // A successful conditional always advances the token. Any
            // subsequent conditional on this key must use a staged row.
            let std::collections::hash_map::Entry::Vacant(entry) = bases.entry(key) else {
                continue;
            };
            let base = entry.insert(Base::default());
            let catalog = self.catalog(guard)?;
            let identity = codec.decode(key)?;
            if let Some(position) = catalog.lookup(&identity)? {
                let current = catalog.version(position)?;
                base.version = Some(current);
                base.live = true;
                if matches!(op, Operation::Patch { .. }) && token == current {
                    positions.push(position);
                    requested.push(key);
                }
            } else {
                base.version = catalog.floor(&identity);
            }
        }
        if !positions.is_empty() {
            let mut reader = self
                .catalog(guard)?
                .reader(self.schema(), self.frames(guard)?);
            let fields: Vec<_> = (0..self.schema().fields.len()).collect();
            for (key, row) in requested
                .into_iter()
                .zip(reader.project(&positions, &fields)?)
            {
                bases.get_mut(key).ok_or(Error::Corrupt)?.stored = Some(row);
            }
        }
        Ok(bases)
    }

    fn require_mutations(&self) -> Result<()> {
        if self.route.is_some() || !self.header.mutations() {
            return Err(Error::Unsupported);
        }
        Ok(())
    }

    /// Apply an ordered, durable batch on a mutable partition. Each operation
    /// sees the preceding operations. Only unconditional writes may arrive late.
    ///
    /// # Errors
    /// A missing, stale or newer base returns [`Error::Conflict`] for the entire
    /// batch. Invalid keys, values or masks return [`Error::ContractMismatch`].
    /// Also reports unsupported options, capacity and persistence failures.
    pub fn mutate(&self, batch: Batch<Operation>) -> Result<Ticket> {
        self.require_mutations()?;
        admitted(&batch)?;
        let operations = batch.operations;
        self.publish_changes(operations.len(), |guard, group| {
            self.points(guard, group, &operations)
        })
    }

    fn publish_changes(
        &self,
        count: usize,
        prepare: impl Fn(&Guard<'_>, &mut Group) -> Result<()>,
    ) -> Result<Ticket> {
        let schema = self.schema();
        let width = schema.fields.len();
        let budget = data::pages::budget(schema, count)?;
        self.state()?.admit(width, count, 0)?;
        loop {
            let guard = self.snapshot()?;
            let mut group = Group::new(schema, budget)?;
            prepare(&guard, &mut group)?;
            let payload = delta::encode(schema, &group.rows, &group.marks)?;
            let mut state = self.state()?;
            if state.disk.epoch() != guard.generation() {
                // A concurrent publication may have changed a base or the
                // commit sequence used for a later operation in this batch.
                continue;
            }
            let usage = state.admit(width, count, payload.len())?;
            let (order, maximum) = Submission::General.check_boundary(&self.header, &mut state)?;
            state.persist(|disk| disk.append(&payload, count))?;
            state.usage = usage;
            state.last_ingest = Some(order);
            state.maximum = maximum;
            return Ok(state.disk.generation());
        }
    }

    fn points(&self, guard: &Guard<'_>, group: &mut Group, operations: &[Operation]) -> Result<()> {
        let commit_seq = guard
            .visible_through()
            .checked_add(1)
            .ok_or(Error::OutOfSpace)?;
        let schema = self.schema();
        let codec = KeyDecoder::new(schema)?;
        let mut staged = self.bases(guard, operations, &codec)?;
        for operation in operations {
            let (key, revision, expected) = target(operation);
            let identity = codec.decode(key)?;
            let mut slot = staged.get_mut(key);
            if let Some(token) = expected
                && (revision < token.revision
                    || !slot
                        .as_ref()
                        .is_some_and(|s| s.live && s.version == Some(token)))
            {
                return Err(Error::Conflict);
            }
            let version = Version {
                revision,
                commit_seq,
                op_index: u32::try_from(group.rows.len()).map_err(|_| Error::Backpressure)?,
            };
            let (row, mark) = match operation {
                Operation::Put { value, .. } => {
                    let row = values::decode(schema, value)?;
                    if row[group.revision] != Cell::U64(revision)
                        || !group.keys.iter().map(|&i| &row[i]).eq(&identity)
                    {
                        return Err(Error::ContractMismatch);
                    }
                    (row, Mark::Put)
                }
                Operation::Patch { patch, .. } => {
                    let base = if patch.base.commit_seq == commit_seq {
                        Cow::Borrowed(group.rows[patch.base.op_index as usize].as_slice())
                    } else {
                        Cow::Owned(
                            slot.as_mut()
                                .and_then(|s| s.stored.take())
                                .ok_or(Error::Conflict)?,
                        )
                    };
                    let row = values::apply(schema, base, patch, group.remaining)?;
                    (row, Mark::Patch(patch.field_mask.clone()))
                }
                Operation::Delete { .. } => (group.marker(schema, identity)?, Mark::Delete),
            };
            if let Some(slot) = slot
                && slot.version.is_none_or(|v| version > v)
            {
                slot.version = Some(version);
                slot.live = !matches!(mark, Mark::Delete);
            }
            group.push(row, revision, mark)?;
        }
        Ok(())
    }
}

impl RangeWriter for Partition {
    fn delete_ranges(&self, batch: Batch<RangeDelete>, retry: &RetryPolicy) -> Result<Ticket> {
        self.require_mutations()?;
        admitted(&batch)?;
        if !matches!(retry, RetryPolicy::Disabled) {
            return Err(Error::Unsupported);
        }
        let schema = self.schema();
        self.publish_changes(batch.operations.len(), |_, group| {
            for change in &batch.operations {
                let start = decode_key(schema, &change.range.start)?;
                let end = decode_key(schema, &change.range.end)?;
                if compare_keys(&start, &end).is_gt() {
                    return Err(Error::ContractMismatch);
                }
                group.remaining = group
                    .remaining
                    .checked_sub(change.range.end.len())
                    .ok_or(Error::Backpressure)?;
                group.push(
                    group.marker(schema, start)?,
                    change.revision,
                    Mark::Range(end),
                )?;
            }
            Ok(())
        })
    }
}

struct Group {
    revision: usize,
    keys: Vec<usize>,
    remaining: usize,
    rows: Vec<Row>,
    marks: Vec<Mark>,
}

impl Group {
    fn new(schema: &Record, remaining: usize) -> Result<Self> {
        let indices = data::field_indices(schema);
        Ok(Self {
            revision: indices[&schema.revision_field.ok_or(Error::InvalidSchema)?],
            keys: schema.key_fields.iter().map(|id| indices[id]).collect(),
            remaining,
            rows: Vec::new(),
            marks: Vec::new(),
        })
    }

    fn marker(&self, schema: &Record, identity: Row) -> Result<Row> {
        let mut row = schema
            .fields
            .iter()
            .map(|f| Kind::parse(f).map(Kind::empty))
            .collect::<Result<Row>>()?;
        for (&index, cell) in self.keys.iter().zip(identity) {
            row[index] = cell;
        }
        Ok(row)
    }

    fn push(&mut self, mut row: Row, revision: u64, mark: Mark) -> Result<()> {
        self.remaining = values::remaining(self.remaining, &row)?;
        row[self.revision] = Cell::U64(revision);
        self.rows.push(row);
        self.marks.push(mark);
        Ok(())
    }
}
