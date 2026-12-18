//! Reuse verified work without keeping any bank lease in the handle.
use super::{Catalog, Cell, Error, Guard, Partition, Result, Usage, compare_rows};
use crate::engine::disk::{Frames, Prefix};
use std::{io::Read, sync::Arc};

const MAGIC: &[u8] = b"MPI1";
const DIGEST: usize = blake3::OUT_LEN;

/// Work performed while preparing one indexed snapshot.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct IndexStats {
    /// Authoritative payload bytes hashed, excluding framing.
    pub verified_bytes: usize,
    /// Physical rows whose pages and keys did not need decoding.
    pub reused_rows: usize,
    /// Whether this build accepted persisted row orders.
    pub hint_used: bool,
    /// Retained page summary bytes, including membership filters.
    pub filter_bytes: usize,
    /// Bytes of Bloom bits within the summaries.
    pub bloom_bytes: usize,
}

#[derive(Clone)]
pub(in crate::engine) struct Verified {
    pub(super) prefix: Prefix,
    pub(super) usage: Usage,
    pub(super) catalog: Arc<Catalog>,
    epoch: u64,
    budget: usize,
}

#[derive(Default)]
pub(super) struct Input<'a> {
    pub(super) prior: Option<&'a Verified>,
    pub(super) hint: Option<Hint>,
    pub(super) budget: usize,
}

// Preserve the sorted prefix as a natural run. The comparator breaks ties
// with physical row number, including duplicates in an overlapping append.
pub(super) fn extend(old: &[usize], count: usize) -> Vec<usize> {
    old.iter().copied().chain(old.len()..count).collect()
}

pub(super) struct Hint {
    key: Vec<usize>,
    sort: Vec<usize>,
}

impl Hint {
    fn read(source: &mut dyn Read, frames: &Frames, guard: &Guard<'_>) -> Option<Self> {
        // There are no lengths, disk offsets or allocation sizes from the hint.
        let rows = guard.usage.rows;
        let size = MAGIC.len() + 2 * DIGEST + 8 * rows;
        let mut bytes = Vec::new();
        source.take(size as u64 + 1).read_to_end(&mut bytes).ok()?;
        if bytes.len() != size {
            return None;
        }
        let (body, digest) = bytes.split_at(size - DIGEST);
        let payload = body.strip_prefix(MAGIC)?;
        let scope = frames.index_scope(guard.cache.epoch).ok()?;
        let orders = payload.strip_prefix(scope.as_bytes().as_slice())?;
        if blake3::hash(body).as_bytes() != digest {
            return None;
        }
        let decode = |bytes: &[u8]| {
            bytes
                .as_chunks::<4>()
                .0
                .iter()
                .map(|&word| {
                    let position = u32::from_le_bytes(word) as usize;
                    (position < rows).then_some(position)
                })
                .collect::<Option<Vec<_>>>()
        };
        let (key, sort) = orders.split_at(4 * rows);
        Some(Self {
            key: decode(key)?,
            sort: decode(sort)?,
        })
    }

    fn validate_order(order: &[usize], columns: &[Vec<Cell>], fields: &[usize]) -> bool {
        // Exactly N positions in 0..N with strictly increasing (value,row)
        // implies uniqueness and completeness, including equal-key ties.
        order.is_sorted_by(|&a, &b| compare_rows(columns, fields, a, b).is_lt())
    }

    pub(super) fn validate(
        self,
        columns: &[Vec<Cell>],
        identity: &[usize],
        sort: &[usize],
    ) -> Option<(Vec<usize>, Vec<usize>)> {
        (Self::validate_order(&self.key, columns, identity)
            && Self::validate_order(&self.sort, columns, sort))
        .then_some((self.key, self.sort))
    }
}

impl Partition {
    /// Encode optional MPI1 orders for a local append-only file. Save these
    /// bytes separately. An interrupted or missing save is always expendable.
    ///
    /// # Errors
    /// Rejects foreign guards, versioned data, I/O and page validation errors.
    pub fn index_hint(&self, guard: &Guard<'_>) -> Result<Vec<u8>> {
        self.check_guard(guard)?;
        if self.schema().revision_field.is_some() {
            return Err(Error::Unsupported);
        }
        let catalog = self.catalog(guard)?;
        let scope = self.frames(guard)?.index_scope(guard.cache.epoch)?;
        let mut bytes = Vec::with_capacity(MAGIC.len() + 2 * DIGEST + 8 * guard.usage.rows);
        bytes.extend_from_slice(MAGIC);
        bytes.extend_from_slice(scope.as_bytes());
        for &position in catalog.by_key.iter().chain(&catalog.by_sort) {
            bytes.extend_from_slice(
                &u32::try_from(position)
                    .map_err(|_| Error::Corrupt)?
                    .to_le_bytes(),
            );
        }
        bytes.extend_from_slice(blake3::hash(&bytes).as_bytes());
        Ok(bytes)
    }

    /// Pin an independent snapshot and verify its complete frame chain.
    /// Reuse one handle-local directory, extending only a proven append-only
    /// prefix. On a cold build, optionally validate MPI1 orders from a local
    /// reader. Missing, unreadable or stale hints fall back to a normal build.
    /// Set the summary budget to zero to disable page bounds and Bloom filters.
    /// The budget is capped at 8 MiB. Default snapshots remain unchanged.
    ///
    /// # Errors
    /// Reports authoritative corruption, I/O or a poisoned lock.
    pub fn indexed_snapshot(
        &self,
        filter_bytes: usize,
        hint: Option<&mut dyn Read>,
    ) -> Result<(Guard<'_>, IndexStats)> {
        let guard = self.pin_snapshot(false)?;
        let mut frames = self.frames(&guard)?;
        let epoch = guard.cache.epoch;
        let budget = filter_bytes.min(8 * 1024 * 1024);
        let mut latest = self.index.lock().map_err(|_| Error::UnknownOutcome)?;
        let mut prior = latest
            .as_ref()
            .filter(|old| {
                old.budget == budget
                    && ((old.epoch == epoch
                        && old.prefix == guard.prefix
                        && old.usage == guard.usage)
                        || (self.schema().revision_field.is_none()
                            && !self.header.compactable()
                            && old.epoch < epoch
                            && old.prefix.generation < guard.prefix.generation))
            })
            .cloned();
        let mut verified_bytes = guard.usage.bytes;
        if let Some(old) = prior.as_ref()
            && let (false, bytes) = frames.verify_prefix(old.prefix)?
        {
            // An unproven ancestor must not change where a fresh build starts.
            verified_bytes += bytes;
            prior = None;
            frames = self.frames(&guard)?;
        }
        let reused_rows = prior.as_ref().map_or(0, |v| v.usage.rows);
        let (catalog, hint_used) = if let Some(old) = prior.as_ref()
            && old.epoch == epoch
        {
            (Arc::clone(&old.catalog), false)
        } else {
            // A warm directory supersedes the optional file. Never invoke
            // an application reader while holding the cache mutex.
            let hint = if let Some(reader) = hint
                && prior.is_none()
                && self.schema().revision_field.is_none()
            {
                drop(latest);
                let orders = Hint::read(reader, &frames, &guard);
                latest = self.index.lock().map_err(|_| Error::UnknownOutcome)?;
                orders
            } else {
                None
            };
            let input = Input {
                prior: prior.as_ref(),
                hint,
                budget,
            };
            let index = Catalog::assemble(&self.header, guard.usage, frames, input)?;
            let hint_used = index.hint_used;
            (Arc::new(index), hint_used)
        };
        let stats = IndexStats {
            verified_bytes,
            reused_rows,
            hint_used,
            filter_bytes: catalog.filters.bytes(),
            bloom_bytes: catalog.filters.bloom_bytes(),
        };
        if latest.as_ref().is_none_or(|old| old.epoch <= epoch) {
            *latest = Some(Verified {
                prefix: guard.prefix,
                usage: guard.usage,
                catalog: Arc::clone(&catalog),
                epoch,
                budget,
            });
        }
        guard.cache.index.get_or_init(|| catalog);
        Ok((guard, stats))
    }
}

#[cfg(test)]
#[path = "reuse.tests.rs"]
mod tests;
