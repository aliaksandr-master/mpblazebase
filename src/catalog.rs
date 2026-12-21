//! Named, pinned inputs to cross-engine reads.
//!
//! Register the sources for a read, then execute one or more links. Pins are
//! acquired independently and held for the life of the catalog. There is no
//! cross-file write transaction. Resolve keyed payloads only for matching rows.

use crate::{
    Error, Key, Result,
    engine::{Cell, Row},
    relations::{self, JoinKind, JoinStats, JoinedRow, Limits, spec::Link},
    timeseries::Tick,
};
use std::collections::BTreeMap;

mod adapters;
pub use adapters::Keyed;
#[cfg(test)]
#[path = "catalog.tests.rs"]
mod tests;

/// Equality domain for an encoded join column. Integer keys use network order.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Codec {
    Binary,
    Utf8,
    U64,
    I64,
}

impl Codec {
    fn check(self, key: &[u8]) -> Result<()> {
        match self {
            Self::Binary => Ok(()),
            Self::Utf8 if str::from_utf8(key).is_ok() => Ok(()),
            Self::U64 | Self::I64 if key.len() == 8 => Ok(()),
            _ => Err(Error::ContractMismatch),
        }
    }
}

/// A keyed reference or a read result with no separate unique lookup key.
#[derive(Debug, PartialEq)]
pub enum Payload {
    /// Resolve this primary key in the pinned source.
    Lookup(Key),
    Tick(Tick),
    Analyst(Row),
}

/// A nullable join column and its original row.
#[derive(Debug, PartialEq)]
pub struct Record {
    pub key: Option<Key>,
    pub payload: Payload,
}

impl Record {
    fn bytes(&self) -> usize {
        let extra = match &self.payload {
            Payload::Lookup(k) => k.len(),
            Payload::Tick(_) => 0,
            Payload::Analyst(row) => row.iter().fold(size_of_val(row.as_slice()), |n, cell| {
                n.saturating_add(match cell {
                    Cell::Binary(v) => v.len(),
                    Cell::Utf8(v) => v.len(),
                    _ => 0,
                })
            }),
        };
        size_of::<Self>()
            .saturating_add(extra)
            .saturating_add(self.key.as_ref().map_or(0, Vec::len))
    }
}

type Sink<'s> = dyn FnMut(Record) -> Result<()> + 's;
type Scan<'a> = dyn Fn(&mut Sink<'_>) -> Result<()> + 'a;

type Probe<'a> = dyn Fn(&[u8]) -> Result<bool> + 'a;
struct Table<'a> {
    codec: Codec,
    contract: [u8; 32],
    coverage: [u8; 32],
    index: Option<Box<Probe<'a>>>,
    ordered_keys: bool,
    scan: Box<Scan<'a>>,
}

/// A query-scoped collection of borrowed snapshots.
#[derive(Default)]
pub struct Catalog<'a> {
    sources: BTreeMap<String, Table<'a>>,
}

impl<'a> Catalog<'a> {
    /// Register a custom immutable scan. The contract binds schema and key
    /// extraction. Coverage must change on source replacement or mutation.
    ///
    /// # Errors
    /// Rejects empty or repeated aliases.
    pub fn register(
        &mut self,
        name: &str,
        codec: Codec,
        contract: [u8; 32],
        coverage: [u8; 32],
        scan: impl Fn(&mut Sink<'_>) -> Result<()> + 'a,
    ) -> Result<()> {
        relations::spec::validate_name(name)?;
        if self.sources.contains_key(name) {
            return Err(Error::Conflict);
        }
        self.sources.insert(
            name.to_owned(),
            Table {
                codec,
                contract,
                coverage,
                index: None,
                ordered_keys: false,
                scan: Box::new(scan),
            },
        );
        Ok(())
    }

    fn sources(&self, link: &Link) -> Result<[&Table<'a>; 2]> {
        link.validate()?;
        let get = |name: &str| self.sources.get(name).ok_or(Error::InvalidSchema);
        let pair = [get(&link.left)?, get(&link.right)?];
        if link.kind != JoinKind::Cross
            && link.cardinality != relations::Cardinality::ManyToMany
            && pair[0].codec != pair[1].codec
        {
            return Err(Error::ContractMismatch);
        }
        Ok(pair)
    }

    /// Fingerprint a logical relation and its source contracts for code generation.
    ///
    /// # Errors
    /// Rejects invalid links and missing or incompatible columns.
    pub fn binding(&self, link: &Link) -> Result<[u8; 32]> {
        self.digest(link, false)
    }

    /// Include pinned contents for validating a derived result. Add any
    /// external filters, bridge contents and projection version separately.
    ///
    /// # Errors
    /// As for [`Self::binding`].
    pub fn coverage(&self, link: &Link) -> Result<[u8; 32]> {
        self.digest(link, true)
    }

    fn digest(&self, link: &Link, coverage: bool) -> Result<[u8; 32]> {
        let mut h = blake3::Hasher::new();
        h.update(format!("mpblaze/link/v1/{link:?}").as_bytes());
        for table in self.sources(link)? {
            h.update(&[table.codec as u8]);
            h.update(&table.contract);
            if coverage {
                h.update(&table.coverage);
            }
        }
        Ok(*h.finalize().as_bytes())
    }

    /// Execute a direct relation. The callback may receive a prefix on error.
    ///
    /// # Errors
    /// Rejects unknown sources, incompatible codecs and limits exceeded.
    /// Propagates scan, join and consumer errors.
    pub fn execute(
        &self,
        link: &Link,
        limits: Limits<'_>,
        emit: impl FnMut(Option<&Record>, Option<&Record>) -> Result<()>,
    ) -> Result<JoinStats> {
        self.run(link, limits, None, emit)
    }

    /// Execute an N:M link with a separately pinned set of primary-key pairs.
    ///
    /// # Errors
    /// As for [`Self::execute`]. Duplicate edges and endpoint keys fail.
    pub fn bridge(
        &self,
        link: &Link,
        edges: &[(&[u8], &[u8])],
        limits: Limits<'_>,
        emit: impl FnMut(Option<&Record>, Option<&Record>) -> Result<()>,
    ) -> Result<JoinStats> {
        self.run(link, limits, Some(edges), emit)
    }

    fn run(
        &self,
        link: &Link,
        mut limits: Limits<'_>,
        edges: Option<&[(&[u8], &[u8])]>,
        mut emit: impl FnMut(Option<&Record>, Option<&Record>) -> Result<()>,
    ) -> Result<JoinStats> {
        let [a, b] = self.sources(link)?;
        if let Some(pairs) = edges {
            for &(l, r) in pairs {
                a.codec.check(l)?;
                b.codec.check(r)?;
            }
        }
        let budget = limits.memory_bytes;
        let left = a.read(&mut limits)?;
        if edges.is_none()
            && matches!(
                link.algorithm,
                relations::JoinAlgorithm::Auto | relations::JoinAlgorithm::Lookup
            )
            && matches!(
                link.cardinality,
                relations::Cardinality::Unconstrained | relations::Cardinality::ManyToOne
            )
            && matches!(
                link.kind,
                JoinKind::Inner | JoinKind::Left | JoinKind::Anti | JoinKind::Semi
            )
            && let Some(index) = b.index.as_deref()
        {
            let mut stats = probe(&left, index, link.kind, limits, emit)?;
            stats.plan.memory_bytes += budget - limits.memory_bytes;
            return Ok(stats);
        }
        let right = b.read(&mut limits)?;
        check_descriptors(left.len().saturating_add(right.len()), limits.memory_bytes)?;
        let l = keys(&left);
        let r = keys(&right);
        let options = relations::JoinOptions {
            limits,
            ..link.options()
        };
        let callback =
            |row: JoinedRow| emit(row.left.map(|i| &left[i]), row.right.map(|i| &right[i]));
        let mut stats = match edges {
            None => relations::join(&l, &r, options, callback)?,
            Some(pairs) => relations::join_bridge(&l, &r, pairs, options, callback)?,
        };
        stats.plan.memory_bytes += budget - limits.memory_bytes;
        Ok(stats)
    }
}

fn check_descriptors(rows: usize, available: usize) -> Result<()> {
    if rows > available / size_of::<Option<&[u8]>>() {
        return Err(Error::Backpressure);
    }
    Ok(())
}

fn keys(rows: &[Record]) -> Vec<Option<&[u8]>> {
    rows.iter().map(|r| r.key.as_deref()).collect()
}

impl Table<'_> {
    fn read(&self, limits: &mut Limits<'_>) -> Result<Vec<Record>> {
        let mut result = Vec::new();
        (self.scan)(&mut |record| {
            if limits
                .cancel
                .is_some_and(|c| c.load(std::sync::atomic::Ordering::Relaxed))
            {
                return Err(std::io::Error::from(std::io::ErrorKind::Interrupted).into());
            }
            if let Some(key) = &record.key {
                self.codec.check(key)?;
            }
            limits.memory_bytes = limits
                .memory_bytes
                .checked_sub(record.bytes())
                .ok_or(Error::Backpressure)?;
            result.push(record);
            Ok(())
        })?;
        if self.ordered_keys {
            result.sort_unstable_by(|a, b| a.key.cmp(&b.key));
        }
        Ok(result)
    }
}

fn probe(
    left: &[Record],
    index: &Probe<'_>,
    kind: JoinKind,
    limits: Limits<'_>,
    mut emit: impl FnMut(Option<&Record>, Option<&Record>) -> Result<()>,
) -> Result<JoinStats> {
    const BATCH: usize = 256;
    let max_key = left
        .iter()
        .filter_map(|row| row.key.as_ref())
        .map(Vec::len)
        .max()
        .unwrap_or_default();
    let scratch = size_of::<Record>() + max_key * 2;
    let available = limits
        .memory_bytes
        .checked_sub(scratch)
        .ok_or(Error::Backpressure)?;
    check_descriptors(left.len(), available)?;
    let input = keys(left);
    let descriptors =
        size_of_val(input.as_slice()) + input.iter().flatten().map(|k| k.len()).sum::<usize>();
    let slots = BATCH.min(input.len()).min(limits.max_rows);
    let mut offset = 0;
    let rows = relations::join_batched(
        &input,
        kind,
        Limits {
            memory_bytes: available,
            ..limits
        },
        BATCH,
        |keys, hits| {
            for (i, key) in keys.iter().enumerate() {
                if let Some(k) = key
                    && index(k)?
                {
                    hits[i] = Some(offset + i);
                }
            }
            offset += keys.len();
            Ok(())
        },
        |r| {
            let right = r.right.and_then(|i| input[i]).map(|key| Record {
                key: Some(key.to_vec()),
                payload: Payload::Lookup(key.to_vec()),
            });
            emit(r.left.map(|i| &left[i]), right.as_ref())
        },
    )?;
    Ok(JoinStats {
        plan: relations::JoinPlan {
            algorithm: relations::JoinAlgorithm::Lookup,
            memory_bytes: scratch + descriptors + slots * size_of::<Option<usize>>(),
            reason: "probe the pinned unique right index",
        },
        rows,
    })
}
