//! Ordered trade series. One directory publishes one batch at a time.
//!
//! The key is (instrument, UTC nanoseconds, sequence). Late data is accepted.
//! A new batch replaces matching keys, even after explicit expiry. No permanent
//! watermark is implied. Reads borrow the series, so a series cannot change
//! during a scan. Use [`SeriesSet`] to merge independent shards.
//!
//! ```
//! use mpblaze_base::timeseries::{Gaps, Series, SeriesSet, Tick};
//! # fn main() -> mpblaze_base::Result<()> {
//! let root = tempfile::tempdir()?;
//! let tick = Tick { instrument_id: 8, event_ns: 20, sequence: 1, price_ticks: 405, volume: 3 };
//! let mut series = Series::open_day(root.path().join("day-zero"), tick.utc_day())?;
//! series.upsert_batch(&[tick, Tick { sequence: 2, price_ticks: 407, volume: 5, ..tick }])?;
//! assert_eq!(series.asof(8, 21, Some(1)).map(|t| t.price_ticks), Some(407));
//! let bars = SeriesSet(&[&series]).windows(8, 0, 60, 60, Gaps::Skip)?
//!     .collect::<mpblaze_base::Result<Vec<_>>>()?;
//! assert_eq!(bars[0].candle.map(|c| c.volume), Some(8));
//! # Ok(())
//! # }
//! ```

use crate::{
    Error, Result,
    kv::{Change, Store},
};
use std::{num::NonZeroUsize, path::Path};

mod windows;
pub use windows::{Candle, Gaps, SeriesSet, Window};

#[cfg(test)]
#[path = "timeseries.tests.rs"]
mod tests;

const PROFILE: &[u8] = b"timeseries/v1/instrument-u64/utc-ns-i64/seq-u64/price-i64/volume-u64";
const DAY_NS: i64 = 86_400_000_000_000;
const MAX_BATCH: usize = crate::kv::ROW_LIMIT;

/// One observation. Prices are integer ticks and volumes are unsigned lots.
/// The application keeps both scales constant per instrument.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct Tick {
    pub instrument_id: u64,
    pub event_ns: i64,
    pub sequence: u64,
    pub price_ticks: i64,
    pub volume: u64,
}

impl Tick {
    /// UTC day number relative to 1970-01-01.
    #[must_use]
    pub fn utc_day(self) -> i64 {
        self.event_ns.div_euclid(DAY_NS)
    }

    fn encode(self) -> ([u8; 24], [u8; 16]) {
        let mut value = [0; 16];
        value[..8].copy_from_slice(&self.price_ticks.to_be_bytes());
        value[8..].copy_from_slice(&self.volume.to_be_bytes());
        (key(self.instrument_id, self.event_ns, self.sequence), value)
    }
}

fn key(id: u64, event_ns: i64, sequence: u64) -> [u8; 24] {
    let mut bytes = [0; 24];
    bytes[..8].copy_from_slice(&id.to_be_bytes());
    // Flip the sign bit so lexicographic order also works before the epoch.
    bytes[8..16].copy_from_slice(&(event_ns ^ i64::MIN).to_be_bytes());
    bytes[16..].copy_from_slice(&sequence.to_be_bytes());
    bytes
}

// All live records pass the size check on open. The only writer is Tick::encode.
fn decode((key, value): (&[u8], &[u8])) -> Tick {
    let (keys, _) = key.as_chunks::<8>();
    let (values, _) = value.as_chunks::<8>();
    Tick {
        instrument_id: u64::from_be_bytes(keys[0]),
        event_ns: i64::from_be_bytes(keys[1]) ^ i64::MIN,
        sequence: u64::from_be_bytes(keys[2]),
        price_ticks: i64::from_be_bytes(values[0]),
        volume: u64::from_be_bytes(values[1]),
    }
}

/// A durable, indexed series directory, optionally restricted to one UTC day.
pub struct Series {
    store: Store,
    day: Option<i64>,
}

impl Series {
    /// Create or reopen a directory spanning arbitrary UTC days.
    ///
    /// # Errors
    /// Propagates storage errors and rejects incompatible or corrupt records.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_bound(path.as_ref(), None)
    }

    /// Bind one shard to a UTC day number as returned by [`Tick::utc_day`].
    ///
    /// # Errors
    /// Rejects unrepresentable days and mismatched files. Propagates open errors.
    pub fn open_day(path: impl AsRef<Path>, day: i64) -> Result<Self> {
        Self::validate_day(day)?;
        Self::open_bound(path.as_ref(), Some(day))
    }

    pub(crate) fn validate_day(day: i64) -> Result<()> {
        if !(i64::MIN.div_euclid(DAY_NS)..=i64::MAX.div_euclid(DAY_NS)).contains(&day) {
            return Err(Error::ContractMismatch);
        }
        Ok(())
    }

    fn open_bound(path: &Path, day: Option<i64>) -> Result<Self> {
        let mut descriptor = PROFILE.to_vec();
        if let Some(number) = day {
            descriptor.extend_from_slice(&number.to_be_bytes());
        }
        let store = Store::open_bound(path, &descriptor)?;
        for (k, v) in store.iter() {
            if k.len() != 24 || v.len() != 16 || day.is_some_and(|d| decode((k, v)).utc_day() != d)
            {
                return Err(Error::Corrupt);
            }
        }
        Ok(Self { store, day })
    }

    /// Current logical batch revision, unchanged by checkpointing.
    #[must_use]
    pub fn revision(&self) -> u64 {
        self.store.revision()
    }

    /// Borrow the backing store to inspect its identity and visible snapshot.
    #[must_use]
    pub fn store(&self) -> &Store {
        &self.store
    }

    /// All current observations ordered by instrument, timestamp and sequence.
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = Tick> {
        self.store.iter().map(decode)
    }

    /// Checkpoint live observations to shorten replay. Old files are retained.
    ///
    /// # Errors
    /// Propagates storage errors. Reopen after failure.
    pub fn compact(&mut self) -> Result<()> {
        self.store.compact()
    }

    /// Publish 1 to 100,000 distinct observations in any order.
    ///
    /// # Errors
    /// Rejects empty batches, duplicate identities and points outside the bound
    /// day. Propagates storage errors. Reopen to reconcile an uncertain commit.
    pub fn upsert_batch(&mut self, ticks: &[Tick]) -> Result<u64> {
        if ticks.len() > MAX_BATCH {
            return Err(Error::Backpressure);
        }
        if self
            .day
            .is_some_and(|day| ticks.iter().any(|tick| tick.utc_day() != day))
        {
            return Err(Error::ContractMismatch);
        }
        let encoded: Vec<_> = ticks.iter().copied().map(Tick::encode).collect();
        let changes: Vec<_> = encoded.iter().map(|(k, v)| Change::Put(k, v)).collect();
        self.store.write(&changes)
    }

    /// Delete one identity. Returns false without a write if it is absent.
    ///
    /// # Errors
    /// Propagates storage errors, including uncertain publication.
    pub fn delete(&mut self, id: u64, event_ns: i64, sequence: u64) -> Result<bool> {
        let identity = key(id, event_ns, sequence);
        if self.store.get(&identity).is_none() {
            return Ok(false);
        }
        self.store.write(&[Change::Delete(&identity)])?;
        Ok(true)
    }

    /// Delete the oldest points strictly before the cutoff for one instrument.
    /// Each call commits at most `min(limit, 100_000)` deletions. Repeat until
    /// zero to drain the interval. This does not reclaim physical storage.
    ///
    /// # Errors
    /// Propagates storage errors, including uncertain publication.
    pub fn expire_before(&mut self, id: u64, cutoff_ns: i64, limit: NonZeroUsize) -> Result<usize> {
        let keys: Vec<_> = self
            .store
            .range(&key(id, i64::MIN, 0), &key(id, cutoff_ns, 0))
            .take(limit.get().min(MAX_BATCH))
            .map(|(k, _)| k.as_chunks::<24>().0[0])
            .collect();
        if !keys.is_empty() {
            let changes: Vec<_> = keys.iter().map(|k| Change::Delete(k)).collect();
            self.store.write(&changes)?;
        }
        Ok(keys.len())
    }

    /// Enumerate the many side of an instrument relationship in event order.
    pub fn instrument(&self, id: u64) -> impl DoubleEndedIterator<Item = Tick> {
        self.through(id, i64::MAX)
    }

    /// Stream the half-open interval `[start_ns, end_ns)` by time and then
    /// sequence. A reversed interval is empty.
    pub fn range(
        &self,
        id: u64,
        start_ns: i64,
        end_ns: i64,
    ) -> impl DoubleEndedIterator<Item = Tick> {
        self.store
            .range(&key(id, start_ns.min(end_ns), 0), &key(id, end_ns, 0))
            .map(decode)
    }

    fn through(&self, id: u64, at_ns: i64) -> impl DoubleEndedIterator<Item = Tick> {
        // A longer key sorts after its exact prefix, even at the maximum ID,
        // timestamp and sequence. No increment of a maximum integer is needed.
        let mut end = [0; 25];
        end[..24].copy_from_slice(&key(id, at_ns, u64::MAX));
        self.store.range(&key(id, i64::MIN, 0), &end).map(decode)
    }

    /// Latest point at or before the timestamp, greatest sequence first on
    /// ties. The optional maximum age is inclusive.
    #[must_use]
    pub fn asof(&self, id: u64, at_ns: i64, tolerance_ns: Option<u64>) -> Option<Tick> {
        self.through(id, at_ns)
            .next_back()
            .filter(|tick| tolerance_ns.is_none_or(|limit| at_ns.abs_diff(tick.event_ns) <= limit))
    }
}
