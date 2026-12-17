//! Keep fixed-width columns and validity bitmaps from decode through batch lending.
//! Variable-width schemas use the general row comparator.
use super::{
    Array, Buffer, BufferedColumn, Cell, Column, ColumnarBatch, Error, Kind, ReadBatch, Record,
    Result, Row, Values, all_present, merge_mask, pages, present, sort_indices,
};
use std::{cmp::Ordering, ops::Range};

#[derive(Clone, Debug)]
pub(in crate::engine) struct Fixed {
    buffer: Buffer,
    keys: Vec<usize>,
    position: usize,
}

fn permutation<T: PartialOrd + Copy>(values: &[T]) -> Vec<u32> {
    // The committed cell limit fits u32. Use the original index to break ties
    // and keep keys local to the sort. Float sort keys fail schema validation.
    let mut keyed: Vec<_> = values.iter().copied().zip(0_u32..).collect();
    keyed.sort_unstable_by(|a, b| a.partial_cmp(b).unwrap_or(Ordering::Equal));
    keyed.into_iter().map(|(_, index)| index).collect()
}

fn reorder<T: Copy>(values: &mut Vec<T>, order: &[u32]) {
    *values = order.iter().map(|&i| values[i as usize]).collect();
}

macro_rules! dense {
    ($($variant:ident $ty:ident $tag:literal,)+) => {
        impl Array {
            fn is_sorted(&self) -> bool {
                match self {
                    Self::Bool(v) => v.is_sorted(),
                    $(Self::$variant(v) => v.is_sorted(),)+
                    _ => unreachable!("only fixed width arrays"),
                }
            }

            fn compare_at(&self, a: usize, b: usize) -> Ordering {
                match self {
                    Self::Bool(v) => v[a].cmp(&v[b]),
                    $(Self::$variant(v) => v[a].partial_cmp(&v[b]).unwrap_or(Ordering::Equal),)+
                    _ => unreachable!("only fixed width arrays"),
                }
            }

            fn permutation(&self) -> Vec<u32> {
                match self {
                    Self::Bool(v) => permutation(v),
                    $(Self::$variant(v) => permutation(v),)+
                    _ => unreachable!("only fixed width arrays"),
                }
            }

            fn reorder(&mut self, order: &[u32]) {
                match self {
                    Self::Bool(v) => reorder(v, order),
                    $(Self::$variant(v) => reorder(v, order),)+
                    _ => unreachable!("only fixed width arrays"),
                }
            }

            pub(super) fn slice(&self, range: Range<usize>) -> Values<'_> {
                match self {
                    Self::Bool(v) => Values::Bool(&v[range]),
                    $(Self::$variant(v) => Values::$variant(&v[range]),)+
                    _ => unreachable!("only fixed width arrays"),
                }
            }

            fn cell(&self, index: usize) -> Cell {
                match self {
                    Self::Bool(v) => Cell::Bool(v[index]),
                    $(Self::$variant(v) => Cell::$variant(v[index]),)+
                    _ => unreachable!("only fixed width arrays"),
                }
            }
        }
    };
}
numbers!(dense);

impl BufferedColumn {
    fn compare_at(&self, a: usize, b: usize) -> Ordering {
        match (present(&self.validity, a), present(&self.validity, b)) {
            (true, true) => self.values.compare_at(a, b),
            (left, right) => left.cmp(&right),
        }
    }

    fn reorder(&mut self, order: &[u32]) {
        self.values.reorder(order);
        if !all_present(&self.validity, order.len()) {
            let mut mask = vec![0; order.len().div_ceil(8)];
            for (i, &source) in order.iter().enumerate() {
                mask[i / 8] |= u8::from(present(&self.validity, source as usize)) << (i % 8);
            }
            self.validity = mask;
        }
    }
}

impl Fixed {
    pub(in crate::engine) fn new(schema: &Record, rows: usize) -> Result<Option<Self>> {
        let mut columns = Vec::with_capacity(schema.fields.len());
        for field in &schema.fields {
            let kind = Kind::parse(field)?;
            if matches!(kind, Kind::Utf8 | Kind::Binary) {
                return Ok(None);
            }
            columns.push(BufferedColumn {
                field: field.id,
                values: kind.allocate(rows),
                validity: vec![0; rows.div_ceil(8)],
            });
        }
        Ok(Some(Self {
            buffer: Buffer { count: 0, columns },
            keys: sort_indices(schema),
            position: 0,
        }))
    }

    pub(in crate::engine) fn append(
        &mut self,
        schema: &Record,
        payload: &[u8],
        limit: usize,
    ) -> Result<usize> {
        let start = self.buffer.count;
        if crate::engine::metadata::grouped(schema) {
            let count =
                pages::grouped::visit_fixed(schema, payload, |col, first, rows, mask, bytes| {
                    if start + first + rows > limit {
                        return Err(Error::Corrupt);
                    }
                    let column = &mut self.buffer.columns[col];
                    merge_mask(&mut column.validity, start + first, Some(mask), rows);
                    column.values.extend_fixed(bytes)
                })?;
            self.buffer.count += count;
            return Ok(count);
        }
        let mut columns = self.buffer.columns.iter_mut();
        let count = pages::visit(schema, payload, |_, rows, mask, page| {
            if start + rows > limit {
                return Err(Error::Corrupt);
            }
            let pages::Page::Fixed(bytes) = page else {
                return Err(Error::Corrupt);
            };
            let column = columns.next().ok_or(Error::Corrupt)?;
            merge_mask(&mut column.validity, start, Some(mask), rows);
            column.values.extend_fixed(bytes)
        })?;
        self.buffer.count += count;
        Ok(count)
    }

    fn dense_key(&self) -> Option<&Array> {
        let &[key] = self.keys.as_slice() else {
            return None;
        };
        let column = &self.buffer.columns[key];
        all_present(&column.validity, self.buffer.count).then_some(&column.values)
    }

    fn compare(&self, a: usize, b: usize) -> Ordering {
        self.keys
            .iter()
            .map(|&key| self.buffer.columns[key].compare_at(a, b))
            .find(|ordering| !ordering.is_eq())
            .unwrap_or(Ordering::Equal)
    }

    pub(in crate::engine) fn is_sorted(&self) -> bool {
        if let Some(key) = self.dense_key() {
            return key.is_sorted();
        }
        self.keys.is_empty() || (1..self.buffer.count).all(|i| self.compare(i - 1, i).is_le())
    }

    pub(in crate::engine) fn sort(&mut self) {
        let order = if let Some(key) = self.dense_key() {
            key.permutation()
        } else {
            let mut order: Vec<_> = (0_u32..).take(self.buffer.count).collect();
            order.sort_unstable_by(|&a, &b| {
                self.compare(a as usize, b as usize).then_with(|| a.cmp(&b))
            });
            order
        };
        for col in &mut self.buffer.columns {
            col.reorder(&order);
        }
    }

    pub(in crate::engine) fn row(&self, index: usize) -> Row {
        self.buffer
            .columns
            .iter()
            .map(|col| {
                if present(&col.validity, index) {
                    col.values.cell(index)
                } else {
                    Cell::Null
                }
            })
            .collect()
    }

    pub(in crate::engine) fn next(&mut self) -> Option<ReadBatch<'_>> {
        let start = self.position;
        if start == self.buffer.count {
            return None;
        }
        let end = (start + super::super::scan::BATCH_ROWS).min(self.buffer.count);
        self.position = end;
        let columns = self
            .buffer
            .columns
            .iter()
            .map(|col| Column {
                field: col.field,
                values: col.values.slice(start..end),
                validity: Some(&col.validity[start / 8..end.div_ceil(8)]),
            })
            .collect();
        Some(ReadBatch {
            data: ColumnarBatch {
                rows: end - start,
                columns,
            },
            selection: None,
        })
    }
}
