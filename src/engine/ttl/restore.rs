use super::{Catalog, Change, Digest, Entry, Event, Image, Ledger, Mark, Partition, Version, now};
use crate::{
    Error, PartitionId, Result,
    compaction::ttl::recovery::{
        DeletionEvent, OperationId, RecoveryControl, RestoreReport, RestoreTarget, RuleMatch,
    },
    engine::{
        Row, data,
        expression::{KeyDecoder, restored_row},
    },
    schema::Record,
};
use std::{collections::HashSet, num::NonZeroUsize};

impl Image {
    // Replace only the exact TTL point barriers consumed by this restore.
    // Their fresh Put tokens supersede the same revisions. Keep all explicit
    // point and range barriers, including any older ones for these keys.
    fn consume_barriers(&mut self, mut consumed: HashSet<super::Origin>) -> Result<()> {
        if consumed.is_empty() {
            return Ok(());
        }
        let mut kept = 0;
        for i in 0..self.rows.len() {
            if consumed.remove(&self.origins[i]) {
                if !matches!(self.marks[i], Mark::Delete) {
                    return Err(Error::Corrupt);
                }
                continue;
            }
            if kept != i {
                self.rows.swap(kept, i);
                self.origins.swap(kept, i);
                self.marks.swap(kept, i);
            }
            kept += 1;
        }
        if !consumed.is_empty() {
            return Err(Error::Corrupt);
        }
        self.rows.truncate(kept);
        self.origins.truncate(kept);
        self.marks.truncate(kept);
        Ok(())
    }
}

impl Event {
    fn history(&self) -> DeletionEvent {
        let mut rules: Vec<_> = self
            .rules
            .iter()
            .map(|r| RuleMatch {
                index: r.index as usize,
                name: r.name.clone(),
                matched_rows: 0,
                restore_until_utc_ns: r.until,
            })
            .collect();
        let mut retained_bytes = 0;
        for entry in &self.entries {
            for &i in &entry.hits {
                rules[i as usize].matched_rows += 1;
            }
            retained_bytes += entry.payload.len() as u64;
        }
        DeletionEvent {
            operation: OperationId(self.sequence),
            policy_revision: self.policy_revision,
            published_utc_ns: self.published,
            deleted_rows: self.entries.len() as u64,
            retained_bytes,
            rules,
        }
    }
}

impl Ledger {
    pub(super) fn purge(&mut self, cutoff: i64) -> bool {
        let mut changed = false;
        for event in &mut self.events {
            if !event.entries.iter().any(|entry| !entry.payload.is_empty()) {
                continue;
            }
            for rule in &mut event.rules {
                if !rule.expired && rule.until.is_some_and(|t| t <= cutoff) {
                    rule.expired = true;
                    changed = true;
                }
            }
            for entry in &mut event.entries {
                if !entry.payload.is_empty()
                    && entry.hits.iter().all(|&i| {
                        let r = &event.rules[i as usize];
                        r.until.is_none() || r.expired
                    })
                {
                    entry.payload = Vec::new();
                    changed = true;
                }
            }
        }
        changed
    }
}

struct Filter<'a> {
    target: &'a RestoreTarget,
    key: Option<Digest>,
}

impl<'a> Filter<'a> {
    fn new(schema: &Record, target: &'a RestoreTarget, ledger: &Ledger) -> Result<Self> {
        let mut key = None;
        let operation = match target {
            RestoreTarget::Operation(id) => id,
            RestoreTarget::Rule { through, .. } => through,
            RestoreTarget::Key {
                operation,
                key: bytes,
            } if schema.revision_field.is_some() => {
                KeyDecoder::new(schema)?.decode(bytes)?;
                key = Some(*blake3::hash(bytes).as_bytes());
                operation
            }
            RestoreTarget::Occurrence { operation, .. } if schema.revision_field.is_none() => {
                operation
            }
            _ => return Err(Error::ContractMismatch),
        };
        if ledger
            .events
            .binary_search_by_key(&operation.0, |e| e.sequence)
            .is_err()
        {
            return Err(Error::ContractMismatch);
        }
        Ok(Self { target, key })
    }

    fn includes(&self, event: &Event) -> bool {
        match self.target {
            RestoreTarget::Operation(id)
            | RestoreTarget::Key { operation: id, .. }
            | RestoreTarget::Occurrence { operation: id, .. } => id.0 == event.sequence,
            RestoreTarget::Rule {
                policy_revision,
                through,
                ..
            } => event.policy_revision == *policy_revision && event.sequence <= through.0,
        }
    }

    fn selects(&self, entry: &Entry) -> bool {
        match self.target {
            RestoreTarget::Occurrence {
                commit_seq,
                op_index,
                ..
            } => entry.origin == (*commit_seq, *op_index),
            RestoreTarget::Key { .. } => entry.barrier.map(|b| b.0) == self.key,
            _ => true,
        }
    }
}

fn current(
    schema: &Record,
    catalog: &Catalog,
    row: &Row,
    event: u64,
    entry: &Entry,
) -> Result<bool> {
    let Some((digest, revision, op_index)) = entry.barrier else {
        return Ok(true);
    };
    let indices = data::field_indices(schema);
    let key: Row = schema
        .key_fields
        .iter()
        .map(|id| row[indices[id]].clone())
        .collect();
    if *blake3::hash(&KeyDecoder::new(schema)?.encode(&key)?).as_bytes() != digest {
        return Err(Error::Corrupt);
    }
    Ok(catalog.lookup(&key)?.is_none()
        && catalog.floor(&key)
            == Some(Version {
                revision,
                commit_seq: event,
                op_index,
            }))
}

impl Ledger {
    fn restore(
        &mut self,
        schema: &Record,
        image: &mut Image,
        catalog: &Catalog,
        sequence: u64,
        target: &RestoreTarget,
    ) -> Result<(Change, RestoreReport)> {
        let filter = Filter::new(schema, target, self)?;
        let cutoff = now()?;
        let mut result = RestoreReport::default();
        let mut consumed = HashSet::new();
        let mut change = Change::metadata(self.purge(cutoff));
        for event in &mut self.events {
            if !filter.includes(event) {
                continue;
            }
            for entry in &mut event.entries {
                if !filter.selects(entry) {
                    continue;
                }
                let mut selected = false;
                let mut deadline = None;
                for &hit in &entry.hits {
                    let rule = &event.rules[hit as usize];
                    if let RestoreTarget::Rule { name, .. } = target
                        && rule.name.as_ref() != Some(name)
                    {
                        continue;
                    }
                    selected = true;
                    deadline = deadline.max(if rule.expired {
                        Some(i64::MIN)
                    } else {
                        rule.until
                    });
                }
                if !selected {
                    continue;
                }
                if entry.restored.is_some() {
                    result.skipped_already_restored += 1;
                    continue;
                }
                let Some(until) = deadline else {
                    result.skipped_unrecoverable += 1;
                    continue;
                };
                if cutoff >= until {
                    result.skipped_expired += 1;
                    continue;
                }
                let row = restored_row(schema, &entry.payload).map_err(|_| Error::Corrupt)?;
                if !current(schema, catalog, &row, event.sequence, entry)? {
                    result.skipped_conflict += 1;
                    continue;
                }
                let origin = (
                    sequence,
                    u32::try_from(result.restored).map_err(|_| Error::Backpressure)?,
                );
                if let Some((_, _, op)) = entry.barrier {
                    if !consumed.insert((event.sequence, op)) {
                        return Err(Error::Corrupt);
                    }
                } else if (image.rows.len() + 1).saturating_mul(schema.fields.len())
                    > data::MAX_CELLS
                {
                    return Err(Error::Backpressure);
                }
                image.rows.push(row);
                image.origins.push(origin);
                image.marks.push(Mark::Put);
                entry.protected = true;
                entry.restored = Some(origin);
                entry.payload = Vec::new();
                result.restored += 1;
                change.valid_until = Some(change.valid_until.unwrap_or(until).min(until));
            }
        }
        image.consume_barriers(consumed)?;
        change.logical = result.restored != 0;
        change.changed |= change.logical;
        Ok((change, result))
    }
}

impl RecoveryControl for Partition {
    fn history(
        &self,
        id: PartitionId,
        after: Option<OperationId>,
        limit: NonZeroUsize,
    ) -> Result<Vec<DeletionEvent>> {
        let ledger = self.ledger(&self.ttl_guard(id)?)?;
        let start = match after {
            None => 0,
            Some(cursor) => {
                ledger
                    .events
                    .binary_search_by_key(&cursor.0, |e| e.sequence)
                    .map_err(|_| Error::ContractMismatch)?
                    + 1
            }
        };
        Ok(ledger.events[start..]
            .iter()
            .take(limit.get())
            .map(Event::history)
            .collect())
    }

    fn restore(&self, id: PartitionId, target: RestoreTarget) -> Result<RestoreReport> {
        self.modify_ledger(id, |ledger, image, catalog, sequence| {
            ledger.restore(self.schema(), image, catalog, sequence, &target)
        })
    }

    fn release_protection(&self, id: PartitionId, operation: OperationId) -> Result<()> {
        self.modify_ledger(id, |ledger, _, _, _| {
            let event = ledger
                .events
                .iter_mut()
                .find(|e| e.sequence == operation.0)
                .ok_or(Error::ContractMismatch)?;
            let mut changed = false;
            for entry in &mut event.entries {
                changed |= std::mem::take(&mut entry.protected);
            }
            Ok((Change::metadata(changed), ()))
        })
    }

    fn purge_expired(&self, id: PartitionId) -> Result<()> {
        self.modify_ledger(id, |ledger, _, _, _| {
            Ok((Change::metadata(ledger.purge(now()?)), ()))
        })
    }
}
