use super::{Analyzer, Hit, Query};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

type Postings = BTreeMap<Arc<[u8]>, Vec<usize>>;

struct Document {
    length: usize,
    terms: BTreeSet<String>,
}

/// A read-only view over the live index, scored as one global corpus.
pub struct Corpus {
    analyzer: Analyzer,
    documents: BTreeMap<Arc<[u8]>, Document>,
    postings: BTreeMap<String, Postings>,
    tokens: usize,
}

impl Corpus {
    pub(super) fn new(analyzer: Analyzer) -> Self {
        Self {
            analyzer,
            documents: BTreeMap::new(),
            postings: BTreeMap::new(),
            tokens: 0,
        }
    }

    pub(super) fn insert(&mut self, key: &[u8], text: &str) {
        let key: Arc<[u8]> = key.into();
        let mut positions = BTreeMap::<String, Vec<usize>>::new();
        let mut length = 0;
        for term in self.analyzer.tokens(text) {
            positions.entry(term).or_default().push(length);
            length += 1;
        }
        let mut terms = BTreeSet::new();
        for (term, offsets) in positions {
            self.postings
                .entry(term.clone())
                .or_default()
                .insert(Arc::clone(&key), offsets);
            terms.insert(term);
        }
        self.tokens += length;
        self.documents.insert(key, Document { length, terms });
    }

    pub(super) fn remove(&mut self, key: &[u8]) {
        if let Some(doc) = self.documents.remove(key) {
            self.tokens -= doc.length;
            for term in doc.terms {
                if let Some(postings) = self.postings.get_mut(&term) {
                    postings.remove(key);
                    if postings.is_empty() {
                        self.postings.remove(&term);
                    }
                }
            }
        }
    }

    /// The analyzer used for this corpus and all searches.
    #[must_use]
    pub const fn analyzer(&self) -> Analyzer {
        self.analyzer
    }

    /// The global document and token counts used to normalize BM25.
    #[must_use]
    pub fn counts(&self) -> (usize, usize) {
        (self.documents.len(), self.tokens)
    }

    /// Rank by BM25 (k1 = 1.2, b = 0.75) once per distinct analyzed term.
    /// A phrase additionally requires contiguous positions in the document.
    #[must_use]
    pub fn search(&self, query: Query<'_>, limit: usize) -> Vec<Hit> {
        self.search_where(query, limit, |_| true)
    }

    /// Apply key eligibility before truncating the result. Document frequencies
    /// and length normalization always use the complete corpus.
    pub fn search_where(
        &self,
        query: Query<'_>,
        limit: usize,
        eligible: impl Fn(&[u8]) -> bool,
    ) -> Vec<Hit> {
        self.search_global(query, limit, eligible, &[self])
    }

    fn search_global(
        &self,
        query: Query<'_>,
        limit: usize,
        eligible: impl Fn(&[u8]) -> bool,
        corpora: &[&Self],
    ) -> Vec<Hit> {
        if limit == 0 || self.tokens == 0 {
            return Vec::new();
        }
        let (text, phrase) = match query {
            Query::Terms(text) => (text, false),
            Query::Phrase(text) => (text, true),
        };
        let mut sequence = Vec::new();
        let mut distinct = BTreeMap::new();
        for term in self.analyzer.tokens(text) {
            if let Some(postings) = self.postings.get(&term) {
                sequence.push(postings);
                distinct.insert(term, postings);
            } else if phrase {
                return Vec::new();
            }
        }
        let n = count(corpora.iter().map(|c| c.documents.len()).sum());
        let average = count(corpora.iter().map(|c| c.tokens).sum()) / n;
        let mut scores = BTreeMap::new();
        for (term, postings) in distinct {
            let df = count(
                corpora
                    .iter()
                    .filter_map(|c| c.postings.get(&term))
                    .map(BTreeMap::len)
                    .sum(),
            );
            let idf = ((n - df + 0.5) / (df + 0.5)).ln_1p();
            for (key, offsets) in postings {
                if !eligible(key) {
                    continue;
                }
                let length = count(self.documents[key].length);
                let tf = count(offsets.len());
                let norm = 1.2 * (0.25 + 0.75 * length / average);
                *scores.entry(key.as_ref()).or_default() += idf * tf * 2.2 / (tf + norm);
            }
        }
        if phrase {
            scores.retain(|key, _| contiguous(key, &sequence));
        }
        rank(scores, limit)
    }
}

fn contiguous(key: &[u8], sequence: &[&Postings]) -> bool {
    sequence[0].get(key).is_some_and(|starts| {
        starts.iter().any(|start| {
            sequence.iter().enumerate().skip(1).all(|(offset, term)| {
                term.get(key)
                    .is_some_and(|positions| positions.binary_search(&(start + offset)).is_ok())
            })
        })
    })
}

// In-memory corpus sizes and result list lengths are below 2^53 entries.
pub(super) fn count(value: usize) -> f64 {
    let bytes = (value as u64).to_le_bytes();
    let (words, _) = bytes.as_chunks::<4>();
    f64::from(u32::from_le_bytes(words[1])) * 4_294_967_296.0
        + f64::from(u32::from_le_bytes(words[0]))
}

pub(super) fn rank(scores: BTreeMap<&[u8], f64>, limit: usize) -> Vec<Hit> {
    let mut ranked: Vec<_> = scores.into_iter().collect();
    let compare =
        |a: &(&[u8], f64), b: &(&[u8], f64)| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(b.0));
    if ranked.len() > limit {
        ranked.select_nth_unstable_by(limit, compare);
        ranked.truncate(limit);
    }
    ranked.sort_unstable_by(compare);
    ranked
        .into_iter()
        .map(|(key, score)| Hit {
            key: key.to_vec(),
            score,
        })
        .collect()
}

impl crate::routing::Sharded<super::Index> {
    /// Rank across all shards using global document frequencies and lengths.
    /// Apply eligibility before each local top-k. A failed lane fails the query.
    ///
    /// # Errors
    /// Propagates execution errors from the shard scheduler.
    pub fn search_where(
        &self,
        query: Query<'_>,
        limit: usize,
        eligible: impl Fn(&[u8]) -> bool + Sync,
    ) -> crate::Result<Vec<Hit>> {
        let corpora: Vec<&Corpus> = self.shards().iter().map(std::ops::Deref::deref).collect();
        let outcomes =
            self.read(|_, index| Ok(index.search_global(query, limit, &eligible, &corpora)));
        let mut hits = Vec::new();
        for outcome in outcomes {
            hits.extend(outcome.result?);
        }
        hits.sort_unstable_by(|a, b| b.score.total_cmp(&a.score).then_with(|| a.key.cmp(&b.key)));
        hits.truncate(limit);
        Ok(hits)
    }

    /// # Errors
    /// As for [`Self::search_where`].
    pub fn search(&self, query: Query<'_>, limit: usize) -> crate::Result<Vec<Hit>> {
        self.search_where(query, limit, |_| true)
    }
}
