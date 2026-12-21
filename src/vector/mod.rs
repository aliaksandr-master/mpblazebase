//! Embedded, sharded storage for dense vectors and independent JSON payloads.
//!
//! Start with [`Database::open`](crate::vector::Database::open). Different dimensions can share a database.
//! Reads borrow a stable view. Mutation requires exclusive access.

mod catalog;
mod database;
mod index;
mod storage;

use std::time::{SystemTime, UNIX_EPOCH};

pub use database::Database;

/// Error for a rejected request or an unavailable storage owner.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    #[error("expected a binary key of 1 to 16 bytes")]
    Key,
    #[error("duplicate explicit point key")]
    Duplicate,
    #[error("expected a nonempty vector of finite f32 values")]
    Vector,
    #[error("expected a finite score threshold")]
    Threshold,
    #[error("invalid JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("invalid layout or worker count")]
    Config,
    #[error("stored layout differs from requested layout")]
    LayoutMismatch,
    #[error("invalid vector store or inconsistent partition pair")]
    Corrupt,
    #[error("batch exceeds the per-shard write budget")]
    TooLarge,
    #[error("system clock or random source unavailable")]
    Generator,
    #[error("reopen the database to reconcile an earlier write")]
    Reopen,
    #[error("write for {key:?} failed, reopen before retrying: {source}")]
    Write { key: Key, source: Box<Self> },
    #[error("worker failed")]
    Worker,
    #[error(transparent)]
    Storage(#[from] crate::Error),
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

/// Vector database result.
pub type Result<T> = std::result::Result<T, Error>;

/// A length-sensitive binary identifier. Ordering is bytewise lexicographic.
#[derive(Debug, Clone, Copy, Hash, Eq, PartialEq, Ord, PartialOrd)]
pub struct Key {
    bytes: [u8; 16],
    len: u8,
}

impl Key {
    /// Preserve all bytes including trailing zeros.
    ///
    /// # Errors
    /// Rejects empty keys and keys longer than 16 bytes.
    pub fn new(value: &[u8]) -> Result<Self> {
        let mut bytes = [0; 16];
        if value.is_empty() || value.len() > bytes.len() {
            return Err(Error::Key);
        }
        bytes[..value.len()].copy_from_slice(value);
        Ok(Self {
            bytes,
            len: u8::try_from(value.len()).map_err(|_| Error::Key)?,
        })
    }

    /// The original identifier, or the 16 network-order bytes of an automatic `UUIDv7`.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes[..usize::from(self.len)]
    }

    fn generate() -> Result<Self> {
        let ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| Error::Generator)?
            .as_millis();
        if ms >= (1 << 48) {
            return Err(Error::Generator);
        }
        let mut bytes = [0; 16];
        bytes[..6].copy_from_slice(&ms.to_be_bytes()[10..]);
        getrandom::fill(&mut bytes[6..]).map_err(|_| Error::Generator)?;
        bytes[6] = 0x70 | (bytes[6] & 15);
        bytes[8] = 0x80 | (bytes[8] & 63);
        Ok(Self { bytes, len: 16 })
    }
}

/// Stable placement independent of the worker count and vector dimensions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Routing {
    /// Hash every byte of the key with BLAKE3.
    Hash,
    /// Hash the first N bytes (or the entire key if shorter). N is 1..=16.
    Prefix(u8),
    /// Assign contiguous ranges of the first unsigned byte to shards.
    FirstByte,
}

/// Persisted layout. A shard batch stays together even if it exceeds the soft target.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Layout {
    /// Number of independent file pairs, 1..=64.
    pub shards: u8,
    pub routing: Routing,
    /// Estimated logical bytes per pair before rolling to another pair.
    pub segment_bytes: u64,
}

impl Default for Layout {
    fn default() -> Self {
        Self {
            shards: 4,
            routing: Routing::Hash,
            segment_bytes: 128 * 1024 * 1024,
        }
    }
}

impl Layout {
    fn validate(self) -> Result<Self> {
        if !(1..=64).contains(&self.shards)
            || self.segment_bytes == 0
            || matches!(self.routing, Routing::Prefix(0 | 17..))
        {
            return Err(Error::Config);
        }
        Ok(self)
    }

    fn slot(self, key: Key) -> usize {
        let bytes = key.as_bytes();
        let count = usize::from(self.shards);
        let input = match self.routing {
            Routing::Hash => bytes,
            Routing::Prefix(n) => &bytes[..bytes.len().min(usize::from(n))],
            Routing::FirstByte => return usize::from(bytes[0]) * count / 256,
        };
        let mut word = [0; 4];
        word.copy_from_slice(&blake3::hash(input).as_bytes()[..4]);
        u32::from_le_bytes(word) as usize % count
    }
}

/// An input point. Only the key and one JSON value are user metadata.
#[derive(Debug, Clone, Copy)]
pub struct Point<'a> {
    /// None requests a new `UUIDv7`.
    pub key: Option<Key>,
    pub vector: &'a [f32],
    /// Any JSON text, including a scalar, an array or null.
    pub json: &'a str,
}

/// A borrowed point, valid until the next mutation.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Record<'a> {
    pub key: Key,
    pub vector: &'a [f32],
    pub json: &'a str,
}

/// Per-shard publication result. Keys are in input order within this shard.
#[derive(Debug)]
pub struct Outcome {
    pub shard: usize,
    /// Original zero-based input positions and assigned keys, even on storage errors.
    pub keys: Vec<(usize, Key)>,
    /// On failure reopen and check the keys before retrying.
    pub result: Result<()>,
}

/// The score is a similarity for dot and cosine, a distance for Euclid.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Metric {
    Dot,
    /// Zero if either operand has zero norm.
    Cosine,
    /// Unsquared L2 distance.
    Euclid,
}

/// Exact nearest-neighbor query. Ties prefer smaller binary keys.
#[derive(Debug, Clone, Copy)]
pub struct Search {
    pub metric: Metric,
    pub limit: usize,
    /// Inclusive lower bound for similarities or upper bound for distance.
    pub threshold: Option<f64>,
}

impl Search {
    #[must_use]
    pub const fn new(metric: Metric, limit: usize) -> Self {
        Self {
            metric,
            limit,
            threshold: None,
        }
    }

    #[must_use]
    pub const fn with_threshold(mut self, score: f64) -> Self {
        self.threshold = Some(score);
        self
    }
}

/// Retrieve JSON or the vector separately with [`Database::get`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Hit {
    pub key: Key,
    pub score: f64,
}

fn validate_vector(vector: &[f32]) -> Result<()> {
    if vector.is_empty() || vector.iter().any(|x| !x.is_finite()) {
        return Err(Error::Vector);
    }
    Ok(())
}

fn validate_json(text: &str) -> Result<()> {
    serde_json::from_str::<&serde_json::value::RawValue>(text)?;
    Ok(())
}

#[cfg(test)]
#[path = "mod.tests.rs"]
mod tests;
