//! A directory built once from the verified immutable prefix of a guard.
use super::{
    Cell, Guard, Header, Partition, Row, Usage, checkpoint,
    data::{
        self,
        pages::index::{describe, gather, page_bytes},
    },
    disk::Frames,
    expression::{KeyDecoder, Predicate, decode_key},
};
use crate::{
    Error, Key, Result,
    accelerators::{IndexScope, IndexedReader, LookupResult, MultiGet, PageOffset, ScanIndexes},
    mutation::Version,
    query::Versioned,
    schema::Record,
};
use std::{
    cmp::Ordering,
    collections::{HashMap, HashSet},
};

mod barriers;
mod filters;
mod reuse;

pub(super) use filters::Probe;
pub use reuse::IndexStats;
pub(super) use reuse::Verified;

pub(super) struct Catalog {
    pub(super) pages: Vec<PageOffset>,
    starts: Vec<(usize, u64)>,
    operations: Vec<u32>,
    origins: Vec<(u64, u32)>,
    pub(super) tombstones: Vec<usize>,
    columns: Vec<Vec<Cell>>,
    identity: Vec<usize>,
    revision: Option<usize>,
    barriers: Vec<barriers::Boundary>,
    by_key: Vec<usize>,
    pub(super) by_sort: Vec<usize>,
    rank: Vec<usize>,
    pub(super) filters: filters::Filters,
    hint_used: bool,
}

fn compare_rows(columns: &[Vec<Cell>], fields: &[usize], a: usize, b: usize) -> Ordering {
    fields
        .iter()
        .map(|&i| data::compare(&columns[i][a], &columns[i][b]))
        .find(|c| !c.is_eq())
        .unwrap_or_else(|| a.cmp(&b))
}

fn permutation(columns: &[Vec<Cell>], fields: &[usize], mut order: Vec<usize>) -> Vec<usize> {
    let compare = |&a: &usize, &b: &usize| compare_rows(columns, fields, a, b);
    if !order.is_sorted_by(|a, b| !compare(a, b).is_gt()) {
        order.sort_by(compare);
    }
    order
}

impl Catalog {
    pub(super) fn build(header: &Header, expected: Usage, frames: Frames) -> Result<Self> {
        Self::assemble(header, expected, frames, reuse::Input::default())
    }

    fn assemble(
        header: &Header,
        expected: Usage,
        mut frames: Frames,
        input: reuse::Input<'_>,
    ) -> Result<Self> {
        let schema = &header.schema;
        let map = data::field_indices(schema);
        let identity: Vec<_> = schema.key_fields.iter().map(|f| map[f]).collect();
        let revision = schema.revision_field.map(|id| map[&id]);
        let sort = data::sort_indices(schema);
        let width = schema.fields.len();
        let prior = input.prior.map(|v| v.catalog.as_ref());
        let mut columns = prior.map_or_else(|| vec![Vec::new(); width], |old| old.columns.clone());
        let mut pages = prior.map_or_else(Vec::new, |old| old.pages.clone());
        let mut usage = input.prior.map_or(Usage::default(), |v| v.usage);
        let mut starts = prior.map_or_else(Vec::new, |old| old.starts.clone());
        let mut operations = prior.map_or_else(Vec::new, |old| old.operations.clone());
        let mut filters = prior.map_or_else(
            || filters::Filters::new(input.budget),
            |old| old.filters.clone(),
        );
        filters.start(&frames);
        let mut origins = Vec::new();
        let mut deletions = Vec::new();
        let mut stream = checkpoint::Stream::new(&frames);
        if let Some(old) = input.prior {
            stream.commit = old.prefix.generation;
            stream.groups = starts.len() as u64;
        }
        while let Some((offset, payload)) = frames.next_payload()? {
            let stored = payload.len();
            let (payload, marks, tokens) = stream.next(header, payload, Some(&mut operations))?;
            starts.push((usage.rows, stream.commit));
            if payload.is_empty() {
                usage.bytes = usage.bytes.checked_add(stored).ok_or(Error::Corrupt)?;
                continue;
            }
            if !tokens.is_empty() {
                origins = tokens;
            }
            barriers::collect(&mut deletions, usage.rows, marks);
            let offset = offset
                .checked_add((stored - payload.len()) as u64)
                .ok_or(Error::Corrupt)?;
            let frame = describe(
                schema,
                payload,
                offset,
                starts.len() as u64,
                usage.rows as u64,
            )?;
            for (j, group) in frame.chunks_exact(width).enumerate() {
                let n = group[0].rows.get() as usize;
                usage = usage
                    .extend(width, n, if j == 0 { stored } else { 0 })
                    .map_err(|_| Error::Corrupt)?;
                if usage.rows > expected.rows {
                    return Err(Error::Corrupt);
                }
                let positions: Vec<_> = (0..n).collect();
                for &i in identity.iter().chain(&sort).chain(&revision) {
                    if columns[i].len() != usage.rows {
                        let bytes = page_bytes(payload, offset, &group[i])?;
                        columns[i].extend(gather(&schema.fields[i], &group[i], bytes, &positions)?);
                    }
                }
                filters.add_group(schema, group, &columns, &positions, payload, offset)?;
            }
            pages.extend(frame);
        }
        if usage != expected {
            return Err(Error::Corrupt);
        }
        Self {
            pages,
            starts,
            operations,
            origins,
            tombstones: Vec::new(),
            columns,
            identity,
            revision,
            barriers: Vec::new(),
            by_key: Vec::new(),
            by_sort: Vec::new(),
            rank: vec![0; usage.rows],
            filters,
            hint_used: false,
        }
        .ordered(&sort, deletions, prior, input.hint)
    }

    fn ordered(
        mut self,
        sort: &[usize],
        deletions: Vec<barriers::Deletion>,
        prior: Option<&Self>,
        hint: Option<reuse::Hint>,
    ) -> Result<Self> {
        let count = self.rank.len();
        if let Some((key, order)) =
            hint.and_then(|h| h.validate(&self.columns, &self.identity, sort))
        {
            self.by_key = key;
            self.by_sort = order;
            self.hint_used = true;
        } else {
            let points = if let Some(old) = prior {
                reuse::extend(&old.by_key, count)
            } else {
                barriers::points(count, &deletions)
            };
            self.by_key = permutation(&self.columns, &self.identity, points);
            if self.revision.is_some() {
                self.resolve()?;
                if !deletions.is_empty() {
                    self.apply_deletions(deletions)?;
                }
            }
            self.by_sort = if self.identity == sort {
                self.by_key.clone()
            } else if let Some(old) = prior {
                permutation(&self.columns, sort, reuse::extend(&old.by_sort, count))
            } else {
                // Stable sorting must start in physical order, even for equal sort keys.
                let mut rows = Vec::with_capacity(self.by_key.len());
                if self.revision.is_some() {
                    for &row in &self.by_key {
                        self.rank[row] = 1;
                    }
                    rows.extend((0..count).filter(|&row| self.rank[row] == 1));
                } else {
                    rows.extend(0..count);
                }
                permutation(&self.columns, sort, rows)
            };
        }
        for (i, &row) in self.by_sort.iter().enumerate() {
            self.rank[row] = i;
        }
        Ok(self)
    }

    // Compact the identity permutation in place. Keep physical offsets unchanged.
    fn resolve(&mut self) -> Result<()> {
        let mut visible = 0;
        for i in 0..self.by_key.len() {
            let row = self.by_key[i];
            if let Some(&last) = self.by_key[..visible].last()
                && self
                    .identity
                    .iter()
                    .all(|&f| self.columns[f][last] == self.columns[f][row])
            {
                if self.version(row)? > self.version(last)? {
                    self.by_key[visible - 1] = row;
                }
                continue;
            }
            self.by_key[visible] = row;
            visible += 1;
        }
        self.by_key.truncate(visible);
        Ok(())
    }

    fn compare_key(&self, row: usize, key: &[Cell]) -> Ordering {
        self.identity
            .iter()
            .zip(key)
            .map(|(&i, b)| data::compare(&self.columns[i][row], b))
            .find(|c| !c.is_eq())
            .unwrap_or(Ordering::Equal)
    }

    fn lower(&self, key: &[Cell]) -> usize {
        self.by_key
            .partition_point(|&row| self.compare_key(row, key).is_lt())
    }

    pub(super) fn interval(&self, start: &[Cell], end: &[Cell]) -> Vec<usize> {
        let mut selected = self.by_key[self.lower(start)..self.lower(end)].to_vec();
        if !selected.is_sorted_by_key(|&row| self.rank[row]) {
            selected.sort_unstable_by_key(|&row| self.rank[row]);
        }
        selected
    }

    pub(super) fn lookup(&self, key: &[Cell]) -> Result<Option<usize>> {
        let found = self.lower(key);
        let mut matches = self.by_key[found..]
            .iter()
            .copied()
            .take_while(|&row| self.compare_key(row, key).is_eq());
        let first = matches.next();
        if matches.next().is_some() {
            return Err(Error::Conflict);
        }
        Ok(first)
    }

    pub(super) fn group(&self, row: usize) -> usize {
        let width = self.columns.len();
        let mut lo = 0;
        let mut hi = self.pages.len() / width;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if self.pages[mid * width].first_row <= row as u64 {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        (lo - 1) * width
    }

    pub(super) fn version(&self, row: usize) -> Result<Version> {
        let (commit_seq, op_index) = if let Some(&origin) = self.origins.get(row) {
            origin
        } else {
            let run = self.pages[self.group(row)].run;
            let (start, commit) =
                self.starts[usize::try_from(run - 1).map_err(|_| Error::Corrupt)?];
            let index = self
                .operations
                .get(row)
                .copied()
                .unwrap_or(u32::try_from(row - start).map_err(|_| Error::Corrupt)?);
            (commit, index)
        };
        Ok(Version {
            revision: match self.revision {
                Some(i) => {
                    let Cell::U64(value) = self.columns[i][row] else {
                        return Err(Error::Corrupt);
                    };
                    value
                }
                None => 0,
            },
            commit_seq,
            op_index,
        })
    }

    pub(super) fn reader<'a>(&'a self, schema: &'a Record, frames: Frames) -> Projector<'a> {
        Projector {
            catalog: self,
            schema,
            prune: self.filters.current(&frames),
            skipped: 0,
            false_positives: 0,
            frames,
            touched: HashSet::new(),
            reads: 0,
            page_bytes: 0,
        }
    }
}

pub(super) struct Projector<'a> {
    catalog: &'a Catalog,
    schema: &'a Record,
    frames: Frames,
    touched: HashSet<usize>,
    reads: usize,
    pub(super) page_bytes: u64,
    prune: bool,
    skipped: usize,
    false_positives: usize,
}

// One page failure can affect many requests. Preserve the OS code when
// duplicating an I/O failure for each slot, including repeated keys.
fn page_failure(error: &Error) -> Error {
    match error {
        Error::Io(source) => Error::Io(source.raw_os_error().map_or_else(
            || std::io::Error::new(source.kind(), source.to_string()),
            std::io::Error::from_raw_os_error,
        )),
        _ => Error::Corrupt,
    }
}

impl Projector<'_> {
    // Group positions for physical I/O, then scatter values back to query order.
    pub(super) fn project(&mut self, positions: &[usize], fields: &[usize]) -> Result<Vec<Row>> {
        self.read_groups(positions, fields, None)?
            .into_iter()
            .collect()
    }

    pub(super) fn matches(
        &mut self,
        positions: &[usize],
        predicate: &Predicate,
    ) -> Result<Vec<bool>> {
        self.read_groups(positions, predicate.fields(), Some(predicate))?
            .into_iter()
            .map(|row| row.map(|cells| !cells.is_empty() && predicate.matches(&cells)))
            .collect()
    }

    fn read_groups(
        &mut self,
        positions: &[usize],
        fields: &[usize],
        predicate: Option<&Predicate>,
    ) -> Result<Vec<Result<Row>>> {
        let capacity = if self.prune && predicate.is_some() {
            0
        } else {
            fields.len()
        };
        let mut result: Vec<_> = positions
            .iter()
            .map(|_| Ok(Vec::with_capacity(capacity)))
            .collect();
        let mut order: Vec<_> = (0..positions.len()).collect();
        order.sort_unstable_by_key(|&i| positions[i]);
        let mut rest = order.as_slice();
        while let Some(&first) = rest.first() {
            let base = self.catalog.group(positions[first]);
            let entry = &self.catalog.pages[base];
            let start = usize::try_from(entry.first_row).map_err(|_| Error::Corrupt)?;
            let end = start + entry.rows.get() as usize;
            let count = rest.partition_point(|&i| positions[i] < end);
            let (group, tail) = rest.split_at(count);
            let probe = if self.prune
                && let Some(predicate) = predicate
            {
                self.catalog.filters.probe(base, predicate)
            } else {
                Probe::Read
            };
            if matches!(probe, Probe::Skip) {
                self.skipped += fields.len();
                rest = tail;
                continue;
            }
            let offsets: Vec<_> = group.iter().map(|&i| positions[i] - start).collect();
            for &field in fields {
                let page = &self.catalog.pages[base + field];
                self.touched.insert(base + field);
                let cells = self
                    .frames
                    .projected_page(&page.block)
                    .and_then(|(bytes, reads)| {
                        self.reads += reads;
                        if reads != 0 {
                            self.page_bytes += page.block.length;
                        }
                        gather(&self.schema.fields[field], page, &bytes, &offsets)
                    });
                match cells {
                    Ok(cells) => {
                        for (&i, cell) in group.iter().zip(cells) {
                            if let Ok(row) = &mut result[i] {
                                row.push(cell);
                            }
                        }
                    }
                    Err(error @ (Error::Io(_) | Error::Corrupt)) => {
                        for &i in group {
                            result[i] = Err(page_failure(&error));
                        }
                        break;
                    }
                    Err(error) => return Err(error),
                }
            }
            // Count a false positive only when a complete physical page
            // disproves a single equality. A subset may omit real hits.
            if matches!(probe, Probe::Bloom)
                && count == entry.rows.get() as usize
                && let Some(test) = predicate
                && group
                    .iter()
                    .all(|&i| result[i].as_ref().is_ok_and(|row| !test.matches(row)))
            {
                self.false_positives += 1;
            }
            rest = tail;
        }
        Ok(result)
    }

    pub(super) fn report(&self, cold: bool, extended: bool) -> String {
        let width = self.catalog.columns.len();
        let groups: HashSet<_> = self.touched.iter().map(|i| i / width).collect();
        let columns: HashSet<_> = self.touched.iter().map(|i| i % width).collect();
        let skipped = self.catalog.pages.len() - self.touched.len();
        let skipped_groups = if extended {
            format!(
                " groups_skipped={}",
                self.catalog.pages.len() / width - groups.len()
            )
        } else {
            String::new()
        };
        let filters = if self.catalog.filters.bytes() > 0 {
            format!(
                " filter_bytes={} bloom_bytes={} predicate_pages_pruned={} bloom_false_positives={}",
                self.catalog.filters.bytes(),
                self.catalog.filters.bloom_bytes(),
                self.skipped,
                self.false_positives
            )
        } else {
            String::new()
        };
        format!(
            "index_build={cold} candidate_groups={} pages_read={} pages_skipped={skipped} columns_decoded={}{skipped_groups}{filters}",
            groups.len(),
            self.reads,
            columns.len()
        )
    }
}

impl Partition {
    pub(super) fn catalog<'a>(&self, guard: &'a Guard<'_>) -> Result<&'a Catalog> {
        self.check_guard(guard)?;
        if let Some(index) = guard.cache.index.get() {
            return Ok(index);
        }
        let _lock = guard
            .cache
            .building
            .lock()
            .map_err(|_| Error::UnknownOutcome)?;
        if let Some(index) = guard.cache.index.get() {
            return Ok(index);
        }
        let index = Catalog::build(&self.header, guard.usage, self.frames(guard)?)?;
        Ok(guard.cache.index.get_or_init(|| index.into()))
    }

    pub(super) fn point(&self, guard: &Guard<'_>, key: &Key) -> LookupResult<Row> {
        self.check_guard(guard)?;
        let decoded = decode_key(self.schema(), key)?;
        let catalog = self.catalog(guard)?;
        let Some(row) = catalog.lookup(&decoded)? else {
            return Ok(None);
        };
        let mut reader = catalog.reader(self.schema(), self.frames(guard)?);
        let fields: Vec<_> = (0..self.schema().fields.len()).collect();
        let mut rows = reader.project(&[row], &fields)?;
        Ok(Some(Versioned {
            row: rows.swap_remove(0),
            version: catalog.version(row)?,
        }))
    }
}

impl IndexedReader for Partition {
    fn indexes(&self, guard: &Guard<'_>) -> Result<ScanIndexes> {
        let catalog = self.catalog(guard)?;
        Ok(ScanIndexes {
            scope: IndexScope {
                table_id: self.header.table_id,
                partition: self.header.partition,
                generation: guard.cache.epoch,
                visible_through: guard.prefix.generation,
                contract_hash: self.schema().contract_hash.clone(),
                schema_hash: self.schema().schema_hash.clone(),
            },
            pages: catalog.pages.clone(),
            projections: super::projection::indexes(self, guard)?,
        })
    }
}

impl MultiGet for Partition {
    fn multi_get(&self, guard: &Guard<'_>, keys: &[Key]) -> Result<Vec<LookupResult<Row>>> {
        self.multi_get_with_budget(guard, keys, 4 * data::MAX_BYTES)
    }
}

impl Partition {
    fn multi_get_with_budget(
        &self,
        guard: &Guard<'_>,
        keys: &[Key],
        mut budget: usize,
    ) -> Result<Vec<LookupResult<Row>>> {
        self.check_guard(guard)?;
        if self.schema().key_fields.is_empty() {
            return Err(Error::Unsupported);
        }
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let width = self.schema().fields.len();
        if keys.len() > data::MAX_CELLS / width {
            return Err(Error::Backpressure);
        }
        let catalog = self.catalog(guard)?;
        let mut found = Vec::new();
        let codec = KeyDecoder::new(self.schema())?;
        let mut cache = HashMap::new();
        let slots: Vec<_> = keys
            .iter()
            .map(|key| {
                let decoded = codec.decode(key)?;
                let slot = *cache
                    .entry(key)
                    .or_insert_with(|| match catalog.lookup(&decoded) {
                        Ok(Some(row)) => {
                            found.push(row);
                            Ok(Some(found.len() - 1))
                        }
                        Ok(None) => Ok(None),
                        Err(_) => Err(()),
                    });
                slot.map_err(|()| Error::Conflict)
            })
            .collect();
        let mut reader = catalog.reader(self.schema(), self.frames(guard)?);
        let rows = reader.read_groups(&found, &(0..width).collect::<Vec<_>>(), None)?;
        // Check the entire scatter before allocating duplicate variable-width values.
        for &i in slots.iter().filter_map(|s| s.as_ref().ok()?.as_ref()) {
            if let Ok(row) = &rows[i] {
                for cell in row {
                    let size = match cell {
                        Cell::Binary(v) => v.len(),
                        Cell::Utf8(v) => v.len(),
                        _ => 0,
                    };
                    budget = budget.checked_sub(size).ok_or(Error::Backpressure)?;
                }
            }
        }
        slots
            .into_iter()
            .map(|slot| {
                let i = match slot {
                    Err(error) => return Ok(Err(error)),
                    Ok(None) => return Ok(Ok(None)),
                    Ok(Some(i)) => i,
                };
                let row = match &rows[i] {
                    Ok(row) => row,
                    Err(error) => return Ok(Err(page_failure(error))),
                };
                Ok(Ok(Some(Versioned {
                    row: row.clone(),
                    version: catalog.version(found[i])?,
                })))
            })
            .collect()
    }
}

#[cfg(test)]
#[path = "index.tests.rs"]
mod tests;

#[cfg(test)]
#[path = "index.versioned.tests.rs"]
mod versioned;
