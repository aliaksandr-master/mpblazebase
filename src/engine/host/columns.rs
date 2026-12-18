//! Little-endian Trade columns. A copied result outlives the lending cursor.
use super::take;
use crate::{
    Error, Result,
    accelerators::{BatchCursor, Column, ColumnarBatch, Values},
    engine::data::present,
};
use zerocopy::{Immutable, IntoBytes};

const INSERT_LIMIT: usize = 200_000;
pub(super) const PAGE_ROWS: usize = 8192;
const _: () = assert!(PAGE_ROWS.is_multiple_of(8));

fn payload_len(rows: usize, mutable: bool) -> usize {
    let width = if mutable { 40 } else { 32 };
    width * rows + rows.div_ceil(8)
}

#[derive(Default)]
pub(super) struct Columns {
    ids: Vec<u64>,
    prices: Vec<i128>,
    times: Vec<i64>,
    revisions: Vec<u64>,
    valid: Vec<u8>,
}

fn array<T, const N: usize>(input: &mut &[u8], count: usize, decode: fn([u8; N]) -> T) -> Vec<T> {
    // The full layout and count are checked before the first allocation.
    let (values, rest) = input.split_at(count * N);
    *input = rest;
    values.as_chunks().0.iter().copied().map(decode).collect()
}

impl Columns {
    pub(super) fn page(capacity: usize, timestamps: bool) -> Self {
        Self {
            ids: Vec::with_capacity(capacity),
            prices: Vec::with_capacity(capacity),
            times: Vec::with_capacity(if timestamps { capacity } else { 0 }),
            revisions: Vec::new(),
            valid: Vec::with_capacity(capacity.div_ceil(8)),
        }
    }

    pub(super) fn decode(mut input: &[u8], mutable: bool) -> Result<Self> {
        let rows = u32::from_le_bytes(take(&mut input)?) as usize;
        if !(1..=INSERT_LIMIT).contains(&rows) || input.len() != payload_len(rows, mutable) {
            return Err(Error::ContractMismatch);
        }
        let ids = array(&mut input, rows, u64::from_le_bytes);
        let prices = array(&mut input, rows, i128::from_le_bytes);
        let times = array(&mut input, rows, i64::from_le_bytes);
        let revisions = if mutable {
            array(&mut input, rows, u64::from_le_bytes)
        } else {
            vec![]
        };
        if (rows..input.len() * 8).any(|i| present(input, i))
            || prices
                .iter()
                .enumerate()
                .any(|(i, &v)| v != 0 && !present(input, i))
        {
            return Err(Error::ContractMismatch);
        }
        Ok(Self {
            ids,
            prices,
            times,
            revisions,
            valid: input.to_vec(),
        })
    }

    pub(super) fn batch(&self) -> ColumnarBatch<'_> {
        let mut columns = vec![
            Column {
                field: 1,
                values: Values::U64(&self.ids),
                validity: None,
            },
            Column {
                field: 2,
                values: Values::I128(&self.prices),
                validity: Some(&self.valid),
            },
            Column {
                field: 3,
                values: Values::I64(&self.times),
                validity: None,
            },
        ];
        if !self.revisions.is_empty() {
            columns.push(Column {
                field: 4,
                values: Values::U64(&self.revisions),
                validity: None,
            });
        }
        ColumnarBatch {
            rows: self.ids.len(),
            columns,
        }
    }

    pub(super) fn len(&self) -> usize {
        self.ids.len()
    }

    pub(super) fn encode_stream(&self, out: &mut Vec<u8>) {
        encode(out, &self.ids, u64::to_le_bytes);
        encode(out, &self.prices, i128::to_le_bytes);
        encode(out, &self.times, i64::to_le_bytes);
        out.extend_from_slice(&self.valid);
    }

    pub(super) fn append(&mut self, batch: ColumnarBatch<'_>) -> Result<()> {
        for column in batch.columns {
            match (column.field, column.values) {
                (1, Values::U64(ids)) => self.ids.extend_from_slice(ids),
                (2, Values::I128(prices)) => {
                    if self.prices.len().is_multiple_of(8)
                        && prices.len().is_multiple_of(8)
                        && column
                            .validity
                            .is_none_or(|bits| bits.iter().all(|&b| b == 255))
                    {
                        self.valid.resize(self.valid.len() + prices.len() / 8, 255);
                        self.prices.extend_from_slice(prices);
                        continue;
                    }
                    for (i, &price) in prices.iter().enumerate() {
                        let index = self.prices.len();
                        if index.is_multiple_of(8) {
                            self.valid.push(0);
                        }
                        if column.validity.is_none_or(|bits| present(bits, i)) {
                            self.valid[index / 8] |= 1 << (index % 8);
                            self.prices.push(price);
                        } else {
                            self.prices.push(0);
                        }
                    }
                }
                (3, Values::I64(times)) => self.times.extend_from_slice(times),
                (4, Values::U64(revisions)) => self.revisions.extend_from_slice(revisions),
                _ => return Err(Error::Corrupt),
            }
        }
        Ok(())
    }
}

pub(super) struct PageCursor {
    rows: Columns,
    start: usize,
}

impl PageCursor {
    pub(super) fn copy(mut cursor: impl BatchCursor) -> Result<Self> {
        let mut rows = Columns::default();
        while let Some(batch) = cursor.next_batch()? {
            // These queries never request a selection vector.
            if batch.selection.is_some() {
                return Err(Error::Unsupported);
            }
            rows.append(batch.data)?;
        }
        Ok(Self { rows, start: 0 })
    }

    pub(super) fn done(&self) -> bool {
        self.start == self.rows.ids.len()
    }

    pub(super) fn next(&mut self) -> Result<Vec<u8>> {
        let rows = &self.rows;
        let start = self.start;
        let end = (start + PAGE_ROWS).min(rows.ids.len());
        let len = if rows.prices.is_empty() {
            8 * (end - start)
        } else {
            payload_len(end - start, !rows.revisions.is_empty())
        };
        let count = u32::try_from(end - start).map_err(|_| Error::Backpressure)?;
        let mut out = Vec::with_capacity(5 + len);
        out.push(u8::from(end < rows.ids.len()));
        out.extend(count.to_le_bytes());
        encode(&mut out, &rows.ids[start..end], u64::to_le_bytes);
        if !rows.prices.is_empty() {
            encode(&mut out, &rows.prices[start..end], i128::to_le_bytes);
            encode(&mut out, &rows.times[start..end], i64::to_le_bytes);
            if !rows.revisions.is_empty() {
                encode(&mut out, &rows.revisions[start..end], u64::to_le_bytes);
            }
            out.extend_from_slice(&rows.valid[start / 8..end.div_ceil(8)]);
        }
        self.start = end;
        Ok(out)
    }
}

fn encode<T: Copy + Immutable + IntoBytes, const N: usize>(
    out: &mut Vec<u8>,
    values: &[T],
    bytes: fn(T) -> [u8; N],
) {
    if cfg!(target_endian = "little") {
        out.extend_from_slice(values.as_bytes());
        return;
    }
    for &value in values {
        out.extend_from_slice(&bytes(value));
    }
}
