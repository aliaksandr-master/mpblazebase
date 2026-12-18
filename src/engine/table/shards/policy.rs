//! Policy metadata is part of the per-slot identity. Scheduling is not.
use super::{Error, FieldId, Result};
use crate::engine::table::DAY_NS;

const MAX_KEYS: usize = 64;

/// An immutable v2 rule, registered when constructing a layout. Every rule
/// operates within one UTC day. Repartition explicitly to change a rule.
#[derive(Clone)]
pub enum ShardPolicy {
    /// Hash the seed and ordered tuple of non-null u64 identity fields.
    Hash { seed: u64 },
    /// One distinct u64 key value per slot, in slot order. Other values fail.
    Values(Vec<u64>),
    /// Split one u64 field at these strictly increasing inclusive lower bounds
    /// for slots 1..N. For example, [10, 20] puts 10 in slot 1 and 20 in slot 2.
    Range(Vec<u64>),
    /// Split UTC time of day at these nanosecond offsets, like `Range`.
    /// Supply no u64 fields. Midnight always selects the first slot.
    Time(Vec<u64>),
    /// Register trusted, pure code under a stable, nonzero versioned identity.
    /// The callback receives fields in declaration order. Return None to reject
    /// an unmapped tuple. A change to callback semantics requires a new id.
    Custom {
        id: [u8; 16],
        resolve: fn(&[u64]) -> Option<usize>,
    },
}

fn numbers(values: &[impl ToString]) -> String {
    values
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(",")
}

impl ShardPolicy {
    pub(super) fn descriptor(&self, fields: &[FieldId], count: usize) -> Result<String> {
        let n = fields.len();
        let bounds = |xs: &[u64]| {
            xs.len() + 1 == count && xs.first() != Some(&0) && xs.windows(2).all(|p| p[0] < p[1])
        };
        let rule = match self {
            Self::Hash { seed } if n > 0 => format!("hash {seed}"),
            Self::Values(xs)
                if n == 1
                    && xs.len() == count
                    && xs.iter().enumerate().all(|(i, x)| !xs[..i].contains(x)) =>
            {
                format!("values {}", numbers(xs))
            }
            Self::Range(xs) if n == 1 && bounds(xs) => format!("range {}", numbers(xs)),
            Self::Time(xs)
                if n == 0
                    && bounds(xs)
                    && xs.last().is_none_or(|&v| v < DAY_NS.cast_unsigned()) =>
            {
                format!("time {}", numbers(xs))
            }
            Self::Custom { id, .. } if (1..=MAX_KEYS).contains(&n) && *id != [0; 16] => {
                format!("custom {:032x}", u128::from_be_bytes(*id))
            }
            _ => return Err(Error::InvalidSchema),
        };
        Ok(format!(
            "v2 slots {count} fields [{}] {rule}",
            numbers(fields)
        ))
    }

    pub(super) fn select(
        &self,
        indices: &[usize],
        ns: i64,
        mut value: impl FnMut(usize) -> Result<u64>,
        count: usize,
    ) -> Result<usize> {
        let slot = match self {
            Self::Hash { seed } => {
                let mut hash = blake3::Hasher::new();
                hash.update(&seed.to_le_bytes());
                return hash_slot(hash, indices, value, count);
            }
            Self::Values(xs) => {
                let key = value(indices[0])?;
                xs.iter().position(|&x| x == key)
            }
            Self::Range(xs) => {
                let key = value(indices[0])?;
                Some(xs.partition_point(|&x| x <= key))
            }
            Self::Time(xs) => {
                let offset = ns.rem_euclid(DAY_NS).cast_unsigned();
                Some(xs.partition_point(|&x| x <= offset))
            }
            Self::Custom { resolve, .. } => {
                let mut keys = [0; MAX_KEYS];
                for (key, &index) in keys.iter_mut().zip(indices) {
                    *key = value(index)?;
                }
                resolve(&keys[..indices.len()])
            }
        };
        slot.filter(|&i| i < count).ok_or(Error::ContractMismatch)
    }
}

pub(super) fn hash_slot(
    mut hash: blake3::Hasher,
    indices: &[usize],
    mut value: impl FnMut(usize) -> Result<u64>,
    count: usize,
) -> Result<usize> {
    for &index in indices {
        hash.update(&value(index)?.to_le_bytes());
    }
    let mut bytes = [0; 8];
    bytes.copy_from_slice(&hash.finalize().as_bytes()[..8]);
    usize::try_from(u64::from_le_bytes(bytes) % count as u64).map_err(|_| Error::InvalidSchema)
}
