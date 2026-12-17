//! One complete predicate result per snapshot cache. The guard already pins the
//! file, schema, generation, visible commit boundary and immutable row contents.

use super::{Guard, expression::Predicate};
use crate::{Error, Result};

#[cfg(test)]
#[path = "conditions.tests.rs"]
mod tests;

struct Entry {
    key: blake3::Hash,
    // An empty slice proves no matches for the entire keyed sequence.
    mask: Box<[bool]>,
}

fn entry_bytes(mask: &[bool]) -> usize {
    size_of::<Entry>() + size_of_val(mask)
}

#[derive(Default)]
pub(super) struct Cache {
    entry: Option<Entry>,
    budget: usize,
}

fn key(predicate: &Predicate, positions: &[usize]) -> blake3::Hash {
    let mut hash = blake3::Hasher::new();
    hash.update(b"MPBlazeBase/conditions/v1");
    predicate.hash_into(&mut hash);
    hash.update(&positions.len().to_le_bytes());
    // Feed the hasher whole blocks without allocating a second positions vector.
    let (blocks, tail) = positions.as_chunks::<128>();
    for block in blocks {
        hash.update(block.map(usize::to_le_bytes).as_flattened());
    }
    for position in tail {
        hash.update(&position.to_le_bytes());
    }
    hash.finalize()
}

/// Called only for a complete pass over resolved, in-range positions. Output
/// columns and downstream limits do not affect the truth of this predicate.
pub(super) fn evaluate(
    guard: &Guard<'_>,
    predicate: &Predicate,
    positions: &[usize],
    budget: usize,
    load: impl FnOnce() -> Result<Vec<bool>>,
) -> Result<(Vec<bool>, &'static str)> {
    let lock = || {
        guard
            .cache
            .conditions
            .lock()
            .map_err(|_| Error::UnknownOutcome)
    };
    let digest = (budget >= entry_bytes(&[])).then(|| key(predicate, positions));
    let evicted = {
        let mut cache = lock()?;
        cache.budget = budget;
        let removed = cache
            .entry
            .take_if(|entry| entry_bytes(&entry.mask) > budget);
        if let Some(entry) = &cache.entry
            && Some(entry.key) == digest
        {
            return if entry.mask.is_empty() {
                Ok((vec![false; positions.len()], "negative-hit"))
            } else {
                Ok((entry.mask.to_vec(), "hit"))
            };
        }
        removed.is_some()
    };

    let result = load()?;
    if result.len() != positions.len() {
        return Err(Error::Corrupt);
    }
    let Some(key) = digest else {
        return Ok((result, "oversize"));
    };
    let mask = if result.contains(&true) {
        result.as_slice()
    } else {
        &[]
    };
    let mut cache = lock()?;
    // A concurrent scan may have lowered the budget while pages were read.
    if entry_bytes(mask) > budget.min(cache.budget) {
        return Ok((result, "oversize"));
    }
    // Drop the previous mask before allocating its replacement.
    let replaced = cache.entry.take().is_some() || evicted;
    cache.entry = Some(Entry {
        key,
        mask: mask.into(),
    });
    Ok((result, if replaced { "evicted" } else { "miss" }))
}
