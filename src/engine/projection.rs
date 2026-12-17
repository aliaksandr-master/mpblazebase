//! An MPP1 record is only a candidate permutation. Even a matching digest
//! cannot establish visibility, coverage, or the order of equal keys.
use super::{
    Guard, Partition, State, data,
    disk::{
        Phase,
        projection::{BUDGET, Stored},
    },
    ranking::{OrderKey, Rank},
};
use crate::{
    Error, Result,
    accelerators::LightweightProjection,
    layout::Block,
    schema::{Direction, Record, SortKey},
};
use std::sync::Arc;

#[cfg(test)]
#[path = "projection.tests.rs"]
mod tests;

#[derive(Clone)]
pub(super) struct Verified {
    name: String,
    order: Vec<SortKey>,
    positions: Arc<[usize]>,
    checksum: Vec<u8>,
    length: u64,
}

impl Verified {
    fn matches(&self, block: &Block) -> bool {
        self.length == block.length && self.checksum == block.checksum
    }
}

fn name_length(name: &str) -> Result<u8> {
    if matches!(name, "" | "full" | "pages")
        || name.trim() != name
        || name.chars().any(char::is_control)
    {
        return Err(Error::ContractMismatch);
    }
    u8::try_from(name.len()).map_err(|_| Error::ContractMismatch)
}

fn count(value: usize) -> Result<[u8; 4]> {
    Ok(u32::try_from(value)
        .map_err(|_| Error::Backpressure)?
        .to_le_bytes())
}

// Use the canonical raw page codec for the requested fields followed by
// any remaining identity fields. Never decode untrusted projected values:
// verification re-encodes the authoritative keys in the proposed order.
fn keys(schema: &Record, key: &OrderKey, ranks: Vec<Rank>, budget: usize) -> Result<Vec<u8>> {
    if ranks.is_empty() {
        return Ok(Vec::new());
    }
    let projected = Record {
        fields: key
            .indices()
            .iter()
            .map(|&i| schema.fields[i].clone())
            .collect(),
        ..schema.clone()
    };
    let rows: Vec<_> = ranks.into_iter().map(|rank| rank.values).collect();
    let size = data::encoded_size(&projected, &rows)?;
    if size > budget {
        return Err(Error::Backpressure);
    }
    data::encode_rows(&projected, &rows, size)
}

fn encode(
    schema: &Record,
    name: &str,
    order: &[SortKey],
    key: &OrderKey,
    mut ranks: Vec<Rank>,
) -> Result<Vec<u8>> {
    let length = name_length(name)?;
    let prefix = 1 + name.len() + 4 + order.len() * 5 + 4 + ranks.len() * 4;
    let budget = BUDGET.checked_sub(prefix).ok_or(Error::Backpressure)?;
    let mut bytes = Vec::with_capacity(prefix);
    bytes.push(length);
    bytes.extend_from_slice(name.as_bytes());
    bytes.extend(count(order.len())?);
    for field in order {
        bytes.extend(field.field.to_le_bytes());
        bytes.push(u8::from(field.direction == Direction::Descending));
    }
    ranks.sort_unstable_by(|a, b| key.compare(a, b));
    bytes.extend(count(ranks.len())?);
    for rank in &ranks {
        bytes.extend(count(rank.position)?);
    }
    let pages = keys(schema, key, ranks, budget)?;
    bytes.reserve_exact(pages.len());
    bytes.extend_from_slice(&pages);
    Ok(bytes)
}

impl State {
    fn check_build(&self, guard: &Guard<'_>) -> Result<()> {
        self.writable()?;
        if self.disk.epoch() != guard.cache.epoch {
            return Err(Error::Conflict);
        }
        Ok(())
    }
}

impl Partition {
    /// Build or replace the optional named row projection of this snapshot.
    ///
    /// The current open, compactable strict writer can store one projection.
    /// Names use 1 to 255 UTF-8 bytes without surrounding whitespace or control
    /// characters. The names `full` and `pages` are reserved. The entire record
    /// must fit in 64 MiB. A later publication retires the projection.
    ///
    /// # Errors
    /// Rejects foreign or stale guards, invalid names and orders, unavailable
    /// writers, concurrent maintenance, unknown tails, and exhausted budgets.
    /// A failed write or sync fences the writer until the file is reopened.
    pub fn build_projection(
        &self,
        guard: &Guard<'_>,
        name: &str,
        order: &[SortKey],
    ) -> Result<LightweightProjection> {
        self.check_guard(guard)?;
        if !self.header.compactable() || self.header.journal() {
            return Err(Error::Unsupported);
        }
        name_length(name)?;
        let key = OrderKey::bind(self.schema(), order)?;
        let _job = self.rewrite.try_lock().map_err(|_| Error::Conflict)?;
        let envelope = {
            let state = self.state()?;
            state.check_build(guard)?;
            state.disk.projection_envelope()
        };
        let ranks = key.ranked(self, guard, &self.catalog(guard)?.by_sort)?;
        let encoded = envelope.encode(encode(self.schema(), name, order, &key, ranks)?);
        let mut state = self.state()?;
        state.check_build(guard)?;
        state.disk.check_projection_tail()?;
        let mut block = None;
        state.persist_owned(|disk| {
            block = Some(disk.write_projection(&encoded)?);
            Ok(())
        })?;
        Ok(LightweightProjection {
            name: name.into(),
            order: order.to_vec(),
            row_references: block.ok_or(Error::UnknownOutcome)?,
        })
    }
}

fn number(bytes: &mut &[u8]) -> Result<u32> {
    let (word, rest) = bytes.split_first_chunk().ok_or(Error::Corrupt)?;
    *bytes = rest;
    Ok(u32::from_le_bytes(*word))
}

fn descriptor(bytes: &mut &[u8], schema: &Record) -> Result<(String, Vec<SortKey>)> {
    let length = usize::from(*bytes.split_off_first().ok_or(Error::Corrupt)?);
    let name = std::str::from_utf8(bytes.split_off(..length).ok_or(Error::Corrupt)?)
        .map_err(|_| Error::Corrupt)?;
    name_length(name)?;
    let fields = number(bytes)? as usize;
    if fields > schema.fields.len() || fields > bytes.len() / 5 {
        return Err(Error::Corrupt);
    }
    let mut order = Vec::with_capacity(fields);
    for _ in 0..fields {
        order.push(SortKey {
            field: number(bytes)?,
            direction: match bytes.split_off_first() {
                Some(0) => Direction::Ascending,
                Some(1) => Direction::Descending,
                _ => return Err(Error::Corrupt),
            },
        });
    }
    Ok((name.into(), order))
}

fn verify(
    file: &Partition,
    guard: &Guard<'_>,
    mut bytes: &[u8],
    block: &Block,
) -> Result<Verified> {
    let (name, order) = descriptor(&mut bytes, file.schema())?;
    let key = OrderKey::bind(file.schema(), &order)?;
    let visible = &file.catalog(guard)?.by_sort;
    let rows = number(&mut bytes)? as usize;
    if rows != visible.len() || rows > bytes.len() / 4 {
        return Err(Error::Corrupt);
    }
    let mut remaining = vec![false; guard.usage.rows];
    for &position in visible {
        remaining[position] = true;
    }
    let mut positions = Vec::with_capacity(rows);
    for _ in 0..rows {
        let position = number(&mut bytes)? as usize;
        if !std::mem::take(remaining.get_mut(position).ok_or(Error::Corrupt)?) {
            return Err(Error::Corrupt);
        }
        positions.push(position);
    }
    let ranks = key.ranked(file, guard, &positions)?;
    if !ranks.is_sorted_by(|a, b| key.compare(a, b).is_lt())
        || keys(file.schema(), &key, ranks, bytes.len())? != bytes
    {
        return Err(Error::Corrupt);
    }
    Ok(Verified {
        name,
        order,
        positions: positions.into(),
        checksum: block.checksum.clone(),
        length: block.length,
    })
}

fn current(file: &Partition, guard: &Guard<'_>) -> Result<Option<Stored>> {
    if !file.header.compactable() {
        return Ok(None);
    }
    let state = file.state()?;
    if state.disk.epoch() != guard.cache.epoch || state.disk.phase() != Phase::Open {
        return Err(Error::InvalidSnapshot);
    }
    state.disk.projection()
}

fn verified(
    file: &Partition,
    guard: &Guard<'_>,
    check_block: bool,
) -> Result<Option<(Verified, Block)>> {
    let Some(stored) = current(file, guard)? else {
        return Ok(None);
    };
    let cache = || {
        guard
            .cache
            .projection
            .lock()
            .map_err(|_| Error::UnknownOutcome)
    };
    let cached = cache()?
        .as_ref()
        .filter(|v| v.matches(&stored.block))
        .cloned();
    let value = if let Some(value) = cached {
        if !check_block {
            return Ok(Some((value, stored.block)));
        }
        stored.payload()?;
        value
    } else {
        let value = verify(file, guard, &stored.payload()?, &stored.block)?;
        *cache()? = Some(value.clone());
        value
    };
    // A rebuild can replace the record without changing the root epoch.
    let latest = current(file, guard)?.ok_or(Error::InvalidSnapshot)?;
    if !value.matches(&latest.block) {
        return Err(Error::InvalidSnapshot);
    }
    Ok(Some((value, latest.block)))
}

pub(super) fn indexes(file: &Partition, guard: &Guard<'_>) -> Result<Vec<LightweightProjection>> {
    file.check_guard(guard)?;
    let Ok(Some((value, row_references))) = verified(file, guard, true) else {
        return Ok(Vec::new());
    };
    Ok(vec![LightweightProjection {
        name: value.name,
        order: value.order,
        row_references,
    }])
}

type Lookup = (Option<Arc<[usize]>>, &'static str);

pub(super) fn lookup(
    file: &Partition,
    guard: &Guard<'_>,
    name: &str,
    order: &[SortKey],
) -> Result<Lookup> {
    file.check_guard(guard)?;
    Ok(match verified(file, guard, false) {
        Ok(Some((value, _))) if value.name == name && value.order == order => {
            (Some(value.positions), "hit")
        }
        Ok(Some(_)) => (None, "mismatch"),
        Ok(None) => (None, "missing"),
        Err(Error::InvalidSnapshot) => (None, "stale"),
        Err(_) => (None, "invalid"),
    })
}

pub(super) fn diagnostic(file: &Partition, guard: &Guard<'_>) -> Option<String> {
    match verified(file, guard, true) {
        Ok(Some((value, block))) => Some(format!(
            "status=verified name={:?} rows={} bytes={}",
            value.name,
            value.positions.len(),
            block.length
        )),
        Ok(None) => None,
        Err(Error::InvalidSnapshot) => Some("status=stale fallback=base".into()),
        Err(_) => Some("status=invalid fallback=base".into()),
    }
}
