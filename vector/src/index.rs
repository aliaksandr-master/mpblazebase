use crate::{Hit, Key, Metric, Search};
use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap};

#[derive(Default)]
pub(crate) struct Index {
    records: HashMap<Key, Record>,
    dimensions: HashMap<usize, Matrix>,
}

struct Record {
    dimension: usize,
    row: usize,
    json: String,
}

// Each matrix has a fixed stride. A scan only touches these two dense arrays.
#[derive(Default)]
struct Matrix {
    values: Vec<f32>,
    rows: Vec<Row>,
}

struct Row {
    key: Key,
    squared_norm: f64,
}

impl Index {
    pub(crate) fn len(&self) -> usize {
        self.records.len()
    }

    pub(crate) fn count(&self, dimension: usize) -> usize {
        self.dimensions.get(&dimension).map_or(0, |m| m.rows.len())
    }

    pub(crate) fn get(&self, key: Key) -> Option<(&[f32], &str)> {
        let record = self.records.get(&key)?;
        let matrix = &self.dimensions[&record.dimension];
        let start = record.row * record.dimension;
        Some((
            &matrix.values[start..start + record.dimension],
            &record.json,
        ))
    }

    pub(crate) fn put(&mut self, key: Key, vector: &[f32], json: String) {
        let dimension = vector.len();
        let squared_norm = dot(vector, vector);
        if let Some(record) = self.records.get_mut(&key) {
            if record.dimension == dimension {
                let matrix = self.dimensions.entry(dimension).or_default();
                let start = record.row * dimension;
                matrix.values[start..start + dimension].copy_from_slice(vector);
                matrix.rows[record.row].squared_norm = squared_norm;
                record.json = json;
                return;
            }
            self.remove(key);
        }
        let matrix = self.dimensions.entry(dimension).or_default();
        let row = matrix.rows.len();
        matrix.values.extend_from_slice(vector);
        matrix.rows.push(Row { key, squared_norm });
        self.records.insert(
            key,
            Record {
                dimension,
                row,
                json,
            },
        );
    }

    pub(crate) fn remove(&mut self, key: Key) -> bool {
        let Some(Record { dimension, row, .. }) = self.records.remove(&key) else {
            return false;
        };
        let matrix = self.dimensions.entry(dimension).or_default();
        matrix.rows.swap_remove(row);
        let end = matrix.rows.len() * dimension;
        if let Some(moved) = matrix.rows.get(row) {
            matrix.values.copy_within(end.., row * dimension);
            if let Some(record) = self.records.get_mut(&moved.key) {
                record.row = row;
            }
        }
        matrix.values.truncate(end);
        if matrix.rows.is_empty() {
            self.dimensions.remove(&dimension);
        }
        true
    }
}

// Lower loss always wins. The same sign change recovers the original score.
fn orient(metric: Metric, value: f64) -> f64 {
    match metric {
        Metric::Dot | Metric::Cosine => -value,
        Metric::Euclid => value,
    }
}

struct Candidate {
    loss: f64,
    key: Key,
}

impl Ord for Candidate {
    fn cmp(&self, other: &Self) -> Ordering {
        self.loss
            .total_cmp(&other.loss)
            .then_with(|| self.key.cmp(&other.key))
    }
}

impl PartialOrd for Candidate {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Candidate {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for Candidate {}

pub(crate) struct Top<'a> {
    query: &'a [f32],
    search: Search,
    squared_norm: f64,
    heap: BinaryHeap<Candidate>,
}

impl<'a> Top<'a> {
    pub(crate) fn new(query: &'a [f32], search: Search) -> Self {
        let squared_norm = match search.metric {
            Metric::Cosine => dot(query, query),
            _ => 0.0,
        };
        Self {
            query,
            search,
            squared_norm,
            heap: BinaryHeap::new(),
        }
    }

    pub(crate) fn scan(&mut self, index: &Index) {
        if self.search.limit == 0 {
            return;
        }
        let Some(matrix) = index.dimensions.get(&self.query.len()) else {
            return;
        };
        let vectors = matrix.values.chunks_exact(self.query.len());
        for (row, vector) in matrix.rows.iter().zip(vectors) {
            let score = match self.search.metric {
                Metric::Dot => dot(self.query, vector),
                Metric::Cosine => cosine(self.query, vector, self.squared_norm, row.squared_norm),
                Metric::Euclid => distance(self.query, vector),
            };
            self.offer(Hit {
                key: row.key,
                score,
            });
        }
    }

    pub(crate) fn merge(&mut self, hits: Vec<Hit>) {
        for hit in hits {
            self.offer(hit);
        }
    }

    fn offer(&mut self, hit: Hit) {
        let loss = orient(self.search.metric, hit.score);
        if self
            .search
            .threshold
            .is_some_and(|t| loss > orient(self.search.metric, t))
        {
            return;
        }
        // Canonicalize signed zero so ties depend only on the key.
        let candidate = Candidate {
            loss: loss + 0.0,
            key: hit.key,
        };
        if self.heap.len() < self.search.limit {
            self.heap.push(candidate);
        } else if let Some(mut worst) = self.heap.peek_mut()
            && candidate < *worst
        {
            *worst = candidate;
        }
    }

    pub(crate) fn finish(self) -> Vec<Hit> {
        self.heap
            .into_sorted_vec()
            .into_iter()
            .map(|candidate| Hit {
                key: candidate.key,
                score: orient(self.search.metric, candidate.loss) + 0.0,
            })
            .collect()
    }
}

fn cosine(left: &[f32], right: &[f32], left_squared: f64, right_squared: f64) -> f64 {
    // For finite f32 inputs the product fits in f64. Taking one square root
    // avoids rounding the two norms separately for identical vectors.
    let scale = (left_squared * right_squared).sqrt();
    if scale == 0.0 {
        0.0
    } else {
        (dot(left, right) / scale).clamp(-1.0, 1.0)
    }
}

fn dot(left: &[f32], right: &[f32]) -> f64 {
    reduce(left, right, |a, b| a * b)
}

fn distance(left: &[f32], right: &[f32]) -> f64 {
    reduce(left, right, |a, b| {
        let delta = a - b;
        delta * delta
    })
    .sqrt()
}

fn reduce(left: &[f32], right: &[f32], term: impl Fn(f64, f64) -> f64) -> f64 {
    // Independent accumulators expose parallel arithmetic without CPU intrinsics.
    const LANES: usize = 8;
    let (left_blocks, left_tail) = left.as_chunks::<LANES>();
    let (right_blocks, right_tail) = right.as_chunks::<LANES>();
    let mut total = 0.0;
    if !left_blocks.is_empty() {
        let mut sums = [0.0; LANES];
        for (x, y) in left_blocks.iter().zip(right_blocks) {
            for i in 0..LANES {
                sums[i] += term(f64::from(x[i]), f64::from(y[i]));
            }
        }
        total = sums.iter().sum();
    }
    for (&x, &y) in left_tail.iter().zip(right_tail) {
        total += term(f64::from(x), f64::from(y));
    }
    total
}

#[cfg(test)]
mod tests {
    use super::{cosine, distance, dot};

    #[test]
    fn all_tails_and_multiple_blocks() {
        for size in 1_u16..=24 {
            let a = vec![2.0; usize::from(size)];
            let b = vec![-1.0; usize::from(size)];
            let n = f64::from(size);
            assert_eq!(dot(&a, &b).to_bits(), (-2.0 * n).to_bits());
            assert_eq!(distance(&a, &b).to_bits(), (9.0 * n).sqrt().to_bits());
        }
    }

    #[test]
    fn extreme_values_and_exact_self_similarity() {
        for value in [f32::from_bits(1), 1.0, f32::MAX] {
            let vector = [value; 11];
            let square = dot(&vector, &vector);
            assert!(square > 0.0 && square.is_finite());
            assert_eq!(
                cosine(&vector, &vector, square, square).to_bits(),
                1.0_f64.to_bits()
            );
            assert!(distance(&vector, &[-value; 11]).is_finite());
        }
    }
}
