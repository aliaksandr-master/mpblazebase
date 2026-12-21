//! Versioned text search over durable UTF-8 data or a pinned document field.
//!
//! Postings, token positions and corpus statistics are in memory. Reopening
//! rebuilds them from committed source text. Standalone writes incrementally
//! update the in-memory index after publication.
//!
//! ```
//! use mpblaze_base::fulltext::{Analyzer, Index, Query, fuse};
//!
//! # fn main() -> mpblaze_base::Result<()> {
//! let root = tempfile::tempdir()?;
//! let mut index = Index::open(root.path(), Analyzer::TermsV1)?;
//! index.put(b"a", "Paris stock exchange")?;
//! index.put(b"b", "London stock exchange")?;
//! let hits = index.search(Query::Phrase("stock exchange"), 10);
//! let vector_keys = [b"b".to_vec()];
//! let best = fuse(&hits, &vector_keys, 60, 1)?;
//! assert_eq!(best[0].key, b"b");
//! # Ok(())
//! # }
//! ```

mod corpus;
pub use corpus::Corpus;

use crate::{
    Error, Key, Result,
    doc::Collection,
    kv::{Change, Store},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Deref,
    path::Path,
};

/// The analyzer also defines token positions. Runs of Unicode alphanumeric
/// characters are tokens; other characters are separators.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Analyzer {
    /// Lowercase each token with the Rust Unicode tables.
    TermsV1,
    /// Preserve case.
    VerbatimV1,
}

impl Analyzer {
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::TermsV1 => "terms-v1",
            Self::VerbatimV1 => "verbatim-v1",
        }
    }

    fn descriptor(self) -> String {
        let unicode = char::UNICODE_VERSION;
        format!(
            "mpblaze/text/postings-1/positions-1/bm25-1/{}/{unicode:?}",
            self.name()
        )
    }

    fn tokens(self, text: &str) -> impl Iterator<Item = String> {
        text.split(|c: char| !c.is_alphanumeric())
            .filter(|s| !s.is_empty())
            .map(move |word| match self {
                Self::TermsV1 => word.to_lowercase(),
                Self::VerbatimV1 => word.to_owned(),
            })
    }
}

/// A query uses the same analyzer as its corpus.
#[derive(Clone, Copy, Debug)]
pub enum Query<'a> {
    /// Match any analyzed term.
    Terms(&'a str),
    /// Match consecutive analyzed terms, in order, including repeated tokens.
    Phrase(&'a str),
}

/// A scored key. Higher scores rank first; ties use ascending binary keys.
#[derive(Clone, Debug, PartialEq)]
pub struct Hit {
    pub key: Key,
    pub score: f64,
}

/// Durable UTF-8 source and its derived search corpus.
pub struct Index {
    store: Store,
    corpus: Corpus,
}

impl Deref for Index {
    type Target = Corpus;
    fn deref(&self) -> &Corpus {
        &self.corpus
    }
}

impl Index {
    /// Create or recover a standalone index from a directory.
    ///
    /// # Errors
    /// Fails for incompatible analyzer versions, invalid UTF-8 or storage errors.
    pub fn open(path: impl AsRef<Path>, analyzer: Analyzer) -> Result<Self> {
        let store = Store::open_bound(path, analyzer.descriptor().as_bytes())?;
        let mut corpus = Corpus::new(analyzer);
        for (key, bytes) in store.iter() {
            corpus.insert(key, str::from_utf8(bytes).map_err(|_| Error::Corrupt)?);
        }
        Ok(Self { store, corpus })
    }

    /// The published corpus source, exposed read-only.
    #[must_use]
    pub fn store(&self) -> &Store {
        &self.store
    }

    /// Reindex the current snapshot in one publication to an empty destination.
    ///
    /// # Errors
    /// Rejects nonempty destinations, snapshots above the single-batch limit
    /// and storage failures.
    pub fn rebuild(&self, path: impl AsRef<Path>, analyzer: Analyzer) -> Result<Self> {
        let mut target = Self::open(path, analyzer)?;
        if !target.store.is_empty() {
            return Err(Error::Conflict);
        }
        if !self.store.is_empty() {
            let changes: Vec<_> = self
                .store
                .iter()
                .map(|(key, value)| Change::Put(key, value))
                .collect();
            target.write(&changes)?;
        }
        Ok(target)
    }

    /// Replace the text for one key.
    ///
    /// # Errors
    /// See [`Self::write`].
    pub fn put(&mut self, key: &[u8], text: &str) -> Result<u64> {
        self.write(&[Change::Put(key, text.as_bytes())])
    }

    /// Delete a text and all of its positions.
    ///
    /// # Errors
    /// See [`Self::write`].
    pub fn delete(&mut self, key: &[u8]) -> Result<u64> {
        self.write(&[Change::Delete(key)])
    }

    /// Validate every change before publishing a batch. Reopen after an
    /// uncertain outcome to reconcile index visibility.
    ///
    /// # Errors
    /// Invalid UTF-8, invalid keys or any storage failure.
    pub fn write(&mut self, changes: &[Change<'_>]) -> Result<u64> {
        crate::kv::validate(changes)?;
        let mut prepared = Vec::with_capacity(changes.len());
        for &change in changes {
            let value = match change {
                Change::Put(_, bytes) => {
                    Some(str::from_utf8(bytes).map_err(|_| Error::InvalidSchema)?)
                }
                Change::Delete(_) => None,
            };
            prepared.push((change.key(), value));
        }
        let revision = self.store.write(changes)?;
        for (key, text) in prepared {
            self.corpus.remove(key);
            if let Some(text) = text {
                self.corpus.insert(key, text);
            }
        }
        Ok(revision)
    }
}

/// Search over a single field while borrowing its exact source revision.
pub struct Projection<'a> {
    source: &'a Collection,
    corpus: Corpus,
}

impl Deref for Projection<'_> {
    type Target = Corpus;
    fn deref(&self) -> &Corpus {
        &self.corpus
    }
}

impl<'a> Projection<'a> {
    /// Index all present, non-null strings at this path, including empty strings.
    /// Drop and recreate the projection after editing the collection.
    ///
    /// # Errors
    /// Fails if the path does not resolve to a string field.
    pub fn new(source: &'a Collection, path: &str, analyzer: Analyzer) -> Result<Self> {
        let mut corpus = Corpus::new(analyzer);
        for (key, text) in source.strings(path)? {
            corpus.insert(key, text);
        }
        Ok(Self { source, corpus })
    }

    /// Read the exact documents used for scoring.
    #[must_use]
    pub fn source(&self) -> &'a Collection {
        self.source
    }
}

/// Reciprocal rank fusion over two finite lists, already in best-first order.
/// Each appearance contributes 1 / (k + one-based rank). Raw scores are
/// ignored. Apply the same eligibility to both lists before truncating them.
///
/// # Errors
/// Returns an error for an empty key or duplicate within either list.
pub fn fuse(text: &[Hit], vectors: &[Key], k: u32, limit: usize) -> Result<Vec<Hit>> {
    let mut scores = BTreeMap::new();
    add_ranks(&mut scores, text.iter().map(|hit| hit.key.as_slice()), k)?;
    add_ranks(&mut scores, vectors.iter().map(Vec::as_slice), k)?;
    Ok(corpus::rank(scores, limit))
}

fn add_ranks<'a>(
    scores: &mut BTreeMap<&'a [u8], f64>,
    keys: impl Iterator<Item = &'a [u8]>,
    k: u32,
) -> Result<()> {
    let mut seen = BTreeSet::new();
    for (offset, key) in keys.enumerate() {
        if key.is_empty() || !seen.insert(key) {
            return Err(Error::ContractMismatch);
        }
        *scores.entry(key).or_default() += 1.0 / (f64::from(k) + corpus::count(offset) + 1.0);
    }
    Ok(())
}

#[cfg(test)]
#[path = "fulltext.tests.rs"]
mod tests;
