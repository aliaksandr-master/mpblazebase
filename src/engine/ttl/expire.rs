use super::{
    Change, Digest, Entry, Event, Image, Ledger, Mark, Matched, Origin, data, policy, rules,
};
use crate::{
    Error, Result,
    compaction::ttl::{Recovery, Rule},
    engine::{
        Cell, Row,
        expression::{KeyDecoder, retained_row},
    },
    schema::Record,
};
use std::collections::HashMap;

struct Selection {
    identities: Vec<Digest>,
    ids: Vec<u32>,
    protected: HashMap<Origin, Vec<u32>>,
}

impl Selection {
    fn new(ledger: &Ledger) -> Result<Self> {
        let identities = ledger
            .rules
            .iter()
            .map(rules::identity)
            .collect::<Result<Vec<_>>>()?;
        // A single occurrence may match thousands of rules. Store one compact
        // index per hit rather than duplicating hashes in a per-hit hash set.
        let mut active = HashMap::new();
        let mut ids = Vec::with_capacity(identities.len());
        for identity in &identities {
            let next = u32::try_from(active.len()).map_err(|_| Error::Backpressure)?;
            ids.push(*active.entry(*identity).or_insert(next));
        }
        let mut protected = HashMap::new();
        for event in &ledger.events {
            for entry in &event.entries {
                if let Some(origin) = entry.restored
                    && entry.protected
                {
                    let mut matches: Vec<_> = entry
                        .hits
                        .iter()
                        .filter_map(|&hit| active.get(&event.rules[hit as usize].identity).copied())
                        .collect();
                    matches.sort_unstable();
                    if !matches.is_empty() && protected.insert(origin, matches).is_some() {
                        return Err(Error::Corrupt);
                    }
                }
            }
        }
        Ok(Self {
            identities,
            ids,
            protected,
        })
    }

    fn eligible(&self, index: usize, origin: Origin) -> bool {
        self.protected.is_empty()
            || self
                .protected
                .get(&origin)
                .is_none_or(|hits| hits.binary_search(&self.ids[index]).is_err())
    }
}

fn matched(index: usize, rule: &Rule, identity: Digest, published: i64) -> Result<Matched> {
    let (name, until) = if let Rule::NamedDelete { name, recovery, .. } = rule {
        let until = match recovery {
            Recovery::Disabled => None,
            Recovery::RetainFor(period) => Some(
                i64::try_from(i128::from(published) + i128::from(period.get()) * 1_000_000_000)
                    .map_err(|_| Error::ContractMismatch)?,
            ),
        };
        (Some(name.clone()), until)
    } else {
        (None, None)
    };
    Ok(Matched {
        index: u32::try_from(index).map_err(|_| Error::Corrupt)?,
        name,
        identity,
        until,
        expired: false,
    })
}

impl Image {
    fn push(&mut self, row: Row, mark: Mark, origin: Origin) {
        self.rows.push(row);
        self.marks.push(mark);
        self.origins.push(origin);
    }

    fn empty() -> Self {
        Self {
            rows: Vec::new(),
            marks: Vec::new(),
            origins: Vec::new(),
        }
    }
}

struct Selector<'a> {
    schema: &'a Record,
    indices: HashMap<u32, usize>,
    keys: Option<KeyDecoder>,
    selection: Selection,
    cutoff: i64,
    rules: &'a [Rule],
}

impl Selector<'_> {
    fn select(
        &self,
        row: &Row,
        origin: Origin,
        hits: &mut Vec<u32>,
        resets: &mut Vec<usize>,
    ) -> Result<()> {
        for (i, rule) in self.rules.iter().enumerate() {
            if self.selection.eligible(i, origin)
                && policy::matches(self.schema, rule, row, self.cutoff)?
            {
                match rule {
                    Rule::ResetColumn { field, .. } => resets.push(self.indices[field]),
                    Rule::DeleteWhere(_) | Rule::Delete { .. } | Rule::NamedDelete { .. } => {
                        hits.push(u32::try_from(i).map_err(|_| Error::Corrupt)?);
                    }
                    _ => return Err(Error::Unsupported),
                }
            }
        }
        Ok(())
    }

    fn barrier(
        &self,
        mut row: Row,
        additions: &mut Image,
        sequence: u64,
    ) -> Result<Option<(Digest, u64, u32)>> {
        let Some(codec) = &self.keys else {
            return Ok(None);
        };
        let revision = self.schema.revision_field.ok_or(Error::Corrupt)?;
        let Cell::U64(value) = row[self.indices[&revision]] else {
            return Err(Error::Corrupt);
        };
        let key: Row = self
            .schema
            .key_fields
            .iter()
            .map(|id| row[self.indices[id]].clone())
            .collect();
        let digest = *blake3::hash(&codec.encode(&key)?).as_bytes();
        for (cell, field) in row.iter_mut().zip(&self.schema.fields) {
            if field.id != revision && !self.schema.key_fields.contains(&field.id) {
                *cell = data::Kind::parse(field)?.empty();
            }
        }
        let index = u32::try_from(additions.rows.len()).map_err(|_| Error::Backpressure)?;
        additions.push(row, Mark::Delete, (sequence, index));
        Ok(Some((digest, value, index)))
    }
}

impl Ledger {
    pub(super) fn preview(&self, schema: &Record, image: &Image, cutoff: i64) -> Result<u64> {
        let selection = Selection::new(self)?;
        let mut count = 0;
        for ((row, mark), &origin) in image.rows.iter().zip(&image.marks).zip(&image.origins) {
            if matches!(mark, Mark::Delete | Mark::Range(_)) {
                continue;
            }
            for (i, rule) in self.rules.iter().enumerate() {
                if !matches!(rule, Rule::ResetColumn { .. })
                    && selection.eligible(i, origin)
                    && policy::matches(schema, rule, row, cutoff)?
                {
                    count += 1;
                    break;
                }
            }
        }
        Ok(count)
    }

    pub(super) fn expire(
        &mut self,
        schema: &Record,
        image: &mut Image,
        sequence: u64,
        cutoff: i64,
    ) -> Result<Change> {
        let purged = self.purge(cutoff);
        let mut change = Change::metadata(purged);
        if self.rules.is_empty() || image.rows.is_empty() {
            return Ok(change);
        }
        let selector = Selector {
            schema,
            indices: data::field_indices(schema),
            keys: schema
                .revision_field
                .map(|_| KeyDecoder::new(schema))
                .transpose()?,
            selection: Selection::new(self)?,
            cutoff,
            rules: &self.rules,
        };
        let mut additions = Image::empty();
        let mut entries = Vec::new();
        let mut used = vec![false; self.rules.len()];
        let mut hit_bytes = 0usize;
        let old = std::mem::replace(image, Image::empty());
        let mut resets = Vec::new();
        for ((mut row, mark), origin) in old.rows.into_iter().zip(old.marks).zip(old.origins) {
            if matches!(mark, Mark::Delete | Mark::Range(_)) {
                image.push(row, mark, origin);
                continue;
            }
            resets.clear();
            let mut hits = Vec::new();
            selector.select(&row, origin, &mut hits, &mut resets)?;
            if !hits.is_empty() {
                hit_bytes = hit_bytes.saturating_add(hits.len() * 4);
                if hit_bytes > data::MAX_BYTES {
                    return Err(Error::Backpressure);
                }
                let mut recover = false;
                for &hit in &hits {
                    used[hit as usize] = true;
                    recover |= matches!(
                        self.rules[hit as usize],
                        Rule::NamedDelete {
                            recovery: Recovery::RetainFor(_),
                            ..
                        }
                    );
                }
                let payload = if recover {
                    retained_row(&row)?
                } else {
                    Vec::new()
                };
                let barrier = selector.barrier(row, &mut additions, sequence)?;
                entries.push(Entry {
                    origin,
                    barrier,
                    hits,
                    payload,
                    restored: None,
                    protected: false,
                });
                continue;
            }
            let mut changed = false;
            for &i in &resets {
                let field = &schema.fields[i];
                let default = if field.nullable {
                    Cell::Null
                } else {
                    data::Kind::parse(field)?.empty()
                };
                if row[i] != default {
                    row[i] = default;
                    changed = true;
                }
            }
            if changed {
                let index = u32::try_from(additions.rows.len()).map_err(|_| Error::Backpressure)?;
                additions.push(row, Mark::Put, (sequence, index));
            } else {
                image.push(row, mark, origin);
            }
        }
        change.deleted = entries.len();
        change.logical = !entries.is_empty() || !additions.rows.is_empty();
        change.changed |= change.logical;
        image.rows.append(&mut additions.rows);
        image.origins.append(&mut additions.origins);
        image.marks.append(&mut additions.marks);
        if !entries.is_empty() {
            let identities = selector.selection.identities;
            // If preparation or the ownership fence consumes even the shortest
            // promised window, discard this candidate and retry from fresh time.
            change.valid_until = self.record(sequence, entries, &used, &identities)?;
        }
        Ok(change)
    }

    fn record(
        &mut self,
        sequence: u64,
        mut entries: Vec<Entry>,
        used: &[bool],
        identities: &[Digest],
    ) -> Result<Option<i64>> {
        let published = super::now()?;
        let mut rules = Vec::new();
        let mut map = vec![0; used.len()];
        for (index, &active) in used.iter().enumerate() {
            if active {
                map[index] = u32::try_from(rules.len()).map_err(|_| Error::Corrupt)?;
                rules.push(matched(
                    index,
                    &self.rules[index],
                    identities[index],
                    published,
                )?);
            }
        }
        for entry in &mut entries {
            for hit in &mut entry.hits {
                *hit = map[*hit as usize];
            }
        }
        let earliest = rules.iter().filter_map(|rule| rule.until).min();
        self.events.push(Event {
            sequence,
            policy_revision: self.revision,
            published,
            rules,
            entries,
        });
        Ok(earliest)
    }
}
