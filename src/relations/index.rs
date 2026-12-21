use std::hash::{BuildHasher, RandomState};

use super::{JoinAlgorithm, Limits, Result};

/// Hash chains use one word per bucket and one per row, regardless of skew.
/// Build in reverse so every chain yields ascending source positions.
enum Index {
    Scan,
    Ordered {
        order: Vec<usize>,
        cursor: Option<usize>,
    },
    Hash {
        state: RandomState,
        heads: Vec<usize>,
        next: Vec<usize>,
    },
}

pub(super) struct Lookup<'a, K> {
    len: usize,
    key: K,
    index: Index,
    limits: Limits<'a>,
}

fn bucket(state: &RandomState, key: &[u8], len: usize) -> usize {
    // The remainder is below the length on both 32- and 64-bit targets.
    usize::try_from(state.hash_one(key) % len as u64).unwrap_or_default()
}

impl<'a, 'k, K: Fn(usize) -> Option<&'k [u8]>> Lookup<'a, K> {
    pub(super) fn build(
        len: usize,
        key: K,
        algorithm: JoinAlgorithm,
        limits: Limits<'a>,
        monotone: bool,
    ) -> Result<Self> {
        limits.check()?;
        let index = match algorithm {
            JoinAlgorithm::Hash if len > 0 => {
                let state = RandomState::new();
                let mut heads = vec![len; len];
                let mut next = vec![len; len];
                for i in (0..len).rev() {
                    limits.check()?;
                    if let Some(value) = key(i) {
                        let head = &mut heads[bucket(&state, value, len)];
                        next[i] = *head;
                        *head = i;
                    }
                }
                Index::Hash { state, heads, next }
            }
            JoinAlgorithm::Sorted => {
                let mut order = Vec::new();
                if !(0..len).is_sorted_by_key(&key) {
                    order = (0..len).collect();
                    order.sort_unstable_by_key(|&i| (key(i), i));
                }
                Index::Ordered {
                    order,
                    cursor: monotone.then_some(0),
                }
            }
            _ => Index::Scan,
        };
        Ok(Self {
            len,
            key,
            index,
            limits,
        })
    }

    /// The visitor returns true to stop both steps of a bridge traversal.
    pub(super) fn visit(
        &mut self,
        value: &[u8],
        mut visit: impl FnMut(usize) -> Result<bool>,
    ) -> Result<bool> {
        match &mut self.index {
            Index::Scan => {
                for i in 0..self.len {
                    self.limits.check()?;
                    if (self.key)(i) == Some(value) && visit(i)? {
                        return Ok(true);
                    }
                }
            }
            Index::Hash { state, heads, next } => {
                let mut i = heads[bucket(state, value, self.len)];
                while i < self.len {
                    self.limits.check()?;
                    if (self.key)(i) == Some(value) && visit(i)? {
                        return Ok(true);
                    }
                    i = next[i];
                }
            }
            Index::Ordered { order, cursor } => {
                let position = |i| order.get(i).copied().unwrap_or(i);
                let below = |i| (self.key)(position(i)) < Some(value);
                let start = if let Some(lo) = cursor {
                    // Retain the group start for repeated left keys.
                    while *lo < self.len && below(*lo) {
                        self.limits.check()?;
                        *lo += 1;
                    }
                    *lo
                } else {
                    let mut lo = 0;
                    let mut hi = self.len;
                    while lo < hi {
                        let mid = lo.midpoint(hi);
                        if below(mid) {
                            lo = mid + 1;
                        } else {
                            hi = mid;
                        }
                    }
                    lo
                };
                for i in start..self.len {
                    self.limits.check()?;
                    let row = position(i);
                    if (self.key)(row) != Some(value) {
                        break;
                    }
                    if visit(row)? {
                        return Ok(true);
                    }
                }
            }
        }
        Ok(false)
    }
}
