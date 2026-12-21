//! Mutation summaries are derived from the exact pinned prefix, never used
//! as permission to skip an unresolved group.
use super::{
    Disk, Guard, Header, Partition, Row, Usage, checked_prefix, checkpoint, data,
    delta::{self, Mark},
    disk::Backend,
    expression::decode_key,
    ordered::compare_keys,
};
use crate::{CommitSeq, Error, Result, maintenance::Diagnostic, mutation::Range, schema::FieldId};
use std::collections::BTreeSet;

/// Physical contributions overlapping the requested identity interval.
/// A checkpoint groups its retained operations at the rewrite's logical cutoff.
#[derive(Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct MutationGroup {
    pub commit: CommitSeq,
    pub puts: usize,
    pub patches: usize,
    pub deletes: usize,
    pub ranges: usize,
    /// Field IDs in ascending order. Membership changes affect every field.
    pub fields: Vec<FieldId>,
}

/// Changes intersecting a half-open interval of a single snapshot.
/// The watermark identifies the last overlapping physical group's cutoff.
/// No group is certified clean, even after compaction.
#[derive(Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct MutationCoverage {
    pub through: CommitSeq,
    pub watermark: Option<CommitSeq>,
    pub groups: Vec<MutationGroup>,
}

impl MutationGroup {
    fn record(&mut self, mark: &Mark) {
        match mark {
            Mark::Put => self.puts += 1,
            Mark::Patch(_) => self.patches += 1,
            Mark::Delete => self.deletes += 1,
            Mark::Range(_) => self.ranges += 1,
        }
    }
}

#[derive(Default)]
pub(super) struct Stats {
    total: MutationGroup,
    groups: usize,
    deltas: usize,
}

impl Stats {
    pub(super) fn update(&mut self, rows: usize, marks: &[Mark]) {
        self.groups += 1;
        if marks.is_empty() {
            self.total.puts += rows;
        } else {
            self.deltas += usize::from(marks.iter().any(|m| !matches!(m, Mark::Put)));
            for mark in marks {
                self.total.record(mark);
            }
        }
    }

    pub(super) fn report(&self) -> Diagnostic {
        let Self {
            total,
            groups,
            deltas,
        } = self;
        Diagnostic {
            component: "mutations".into(),
            message: format!(
                "groups={groups} delta_groups={deltas} puts={} patches={} deletes={} deleted_ranges={} clean_groups=0",
                total.puts, total.patches, total.deletes, total.ranges
            ),
        }
    }
}

pub(super) fn verify_mutations(
    disk: &Disk<impl Backend>,
    header: &Header,
) -> Result<(Usage, Option<Diagnostic>)> {
    let mut stats = Stats::default();
    let usage = checked_prefix(disk, header, |payload| {
        let (pages, marks) = delta::decode(&header.schema, payload)?;
        let rows = data::validate_payload(&header.schema, pages)?;
        stats.update(rows, &marks);
        Ok(rows)
    })?;
    Ok((usage, Some(stats.report())))
}

struct Interval {
    start: Row,
    end: Row,
    identity: Vec<usize>,
    revision: FieldId,
}

impl Interval {
    fn intersects(&self, key: &Row, mark: &Mark) -> Result<bool> {
        let left = match mark {
            Mark::Range(end) => match compare_keys(key, end) {
                std::cmp::Ordering::Greater => return Err(Error::Corrupt),
                std::cmp::Ordering::Equal => return Ok(false),
                std::cmp::Ordering::Less => compare_keys(&self.start, end).is_lt(),
            },
            _ => !compare_keys(key, &self.start).is_lt(),
        };
        Ok(left && compare_keys(key, &self.end).is_lt())
    }

    fn collect(
        &self,
        file: &Partition,
        pages: &[u8],
        marks: &[Mark],
        output: &mut MutationCoverage,
    ) -> Result<usize> {
        let schema = file.schema();
        let rows = data::decode(schema, pages)?;
        let mut group = MutationGroup {
            commit: output.through,
            ..MutationGroup::default()
        };
        let mut changed = BTreeSet::new();
        let mut all = false;
        let mut key = Vec::with_capacity(self.identity.len());
        for (i, row) in rows.iter().enumerate() {
            let mark = marks.get(i).unwrap_or(&Mark::Put);
            key.clear();
            key.extend(self.identity.iter().map(|&field| row[field].clone()));
            if self.intersects(&key, mark)? {
                group.record(mark);
                if let Mark::Patch(fields) = mark {
                    changed.extend(fields.iter().copied());
                    changed.insert(self.revision);
                } else {
                    all = true;
                }
            }
        }
        if all {
            changed.extend(schema.fields.iter().map(|f| f.id));
        }
        if !changed.is_empty() {
            group.fields = changed.into_iter().collect();
            output.watermark = Some(output.through);
            output.groups.push(group);
        }
        Ok(rows.len())
    }
}

impl Partition {
    /// Decode the pinned prefix and summarize changes inside `range`.
    /// Counts include retained superseded operations and overlapping range
    /// markers. Compaction discards superseded data rows.
    ///
    /// # Errors
    /// Requires a mutation profile, a guard from this file, non-reversed
    /// encoded identity bounds and a readable, valid committed prefix.
    pub fn mutation_coverage(&self, guard: &Guard<'_>, range: &Range) -> Result<MutationCoverage> {
        self.check_guard(guard)?;
        if !self.header.mutations() {
            return Err(Error::Unsupported);
        }
        let schema = self.schema();
        let indices = data::field_indices(schema);
        let interval = Interval {
            start: decode_key(schema, &range.start)?,
            end: decode_key(schema, &range.end)?,
            identity: schema.key_fields.iter().map(|f| indices[f]).collect(),
            revision: schema.revision_field.ok_or(Error::Corrupt)?,
        };
        let mut output = MutationCoverage::default();
        match compare_keys(&interval.start, &interval.end) {
            std::cmp::Ordering::Greater => return Err(Error::ContractMismatch),
            std::cmp::Ordering::Equal => {
                output.through = guard.prefix.generation;
                return Ok(output);
            }
            std::cmp::Ordering::Less => {}
        }
        let mut frames = self.frames(guard)?;
        let mut stream = checkpoint::Stream::new(&frames);
        let mut usage = Usage::default();
        while frames.advance()? {
            let payload = frames.payload();
            let (pages, marks, _) = stream.next(&self.header, payload, None)?;
            output.through = stream.commit;
            let rows = if pages.is_empty() {
                0
            } else {
                interval.collect(self, pages, &marks, &mut output)?
            };
            usage = usage
                .extend(schema.fields.len(), rows, payload.len())
                .map_err(|_| Error::Corrupt)?;
        }
        if usage != guard.usage {
            return Err(Error::Corrupt);
        }
        Ok(output)
    }
}
