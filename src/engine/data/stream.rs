//! Store offsets into the current frame instead of self-referential slices.
//! Only the frame reader can replace the payload, between batches.
use super::{
    Array, Cell, Column, ColumnarBatch, Error, FieldId, Kind, ReadBatch, Record, Result, Values,
    all_present, cell, compare,
    pages::{self, Page},
    present, range,
};
use crate::engine::scan::BATCH_ROWS;
use std::{cmp::Ordering, ops::Range};
use zerocopy::{FromBytes, IntoBytes, TryFromBytes, little_endian::U64};

enum Storage {
    Native {
        kind: Kind,
        start: usize,
        width: usize,
    },
    Converted(Array),
    Variable {
        text: bool,
        offsets: Range<usize>,
        data: Range<usize>,
        scratch: Vec<u64>,
    },
}

struct View {
    field: FieldId,
    validity: Range<usize>,
    storage: Storage,
}

#[derive(Default)]
pub(in crate::engine) struct FrameBatch {
    columns: Vec<View>,
    rows: usize,
    start: usize,
}

macro_rules! native {
    ($($variant:ident $ty:ident $tag:literal,)+) => {
        fn borrow(kind: Kind, bytes: &[u8]) -> Option<Values<'_>> {
            match kind {
                Kind::Bool => <[bool]>::try_ref_from_bytes(bytes).ok().map(Values::Bool),
                $(Kind::$variant => <[$ty]>::ref_from_bytes(bytes).ok().map(Values::$variant),)+
                _ => None,
            }
        }

        fn sorted(values: &Values<'_>) -> Option<bool> {
            match values {
                Values::Bool(v) => Some(v.is_sorted()),
                $(Values::$variant(v) => Some(v.is_sorted()),)+
                _ => None,
            }
        }

        fn adjacent(values: &Values<'_>, i: usize) -> Result<Ordering> {
            Ok(match values {
                Values::Bool(v) => v[i-1].cmp(&v[i]),
                $(Values::$variant(v) => v[i-1].partial_cmp(&v[i]).unwrap_or(Ordering::Equal),)+
                Values::Binary { offsets, data } =>
                    data[range(offsets, i-1)?].cmp(&data[range(offsets, i)?]),
                Values::Utf8 { offsets, data } =>
                    data[range(offsets, i-1)?].cmp(&data[range(offsets, i)?]),
            })
        }
    };
}
numbers!(native);

fn location(payload: &[u8], part: &[u8]) -> Range<usize> {
    let start = part.as_ptr().addr() - payload.as_ptr().addr();
    start..start + part.len()
}

impl FrameBatch {
    pub(in crate::engine) fn load(&mut self, schema: &Record, payload: &[u8]) -> Result<usize> {
        self.columns.clear();
        self.start = 0;
        self.rows = pages::visit(schema, payload, |kind, rows, mask, page| {
            let storage = match page {
                Page::Fixed(bytes)
                    if cfg!(target_endian = "little")
                        && (kind == Kind::Bool || borrow(kind, bytes).is_some()) =>
                {
                    Storage::Native {
                        kind,
                        start: location(payload, bytes).start,
                        width: bytes.len() / rows,
                    }
                }
                Page::Fixed(bytes) => {
                    let mut a = kind.allocate(rows);
                    a.extend_fixed(bytes)?;
                    Storage::Converted(a)
                }
                Page::Binary(offsets, data) => variable(payload, offsets, data, false),
                Page::Utf8(offsets, text) => variable(payload, offsets, text.as_bytes(), true),
            };
            self.columns.push(View {
                field: schema.fields[self.columns.len()].id,
                validity: location(payload, mask),
                storage,
            });
            Ok(())
        })?;
        Ok(self.rows)
    }

    pub(in crate::engine) fn exhausted(&self) -> bool {
        self.rows == self.start
    }

    pub(in crate::engine) fn batch<'a>(&'a mut self, payload: &'a [u8]) -> Result<ReadBatch<'a>> {
        let start = self.start;
        let end = (start + BATCH_ROWS).min(self.rows);
        self.start = end;
        let mut columns = Vec::with_capacity(self.columns.len());
        for view in &mut self.columns {
            let validity = &payload[view.validity.clone()][start / 8..end.div_ceil(8)];
            let values = view.storage.values(payload, start..end)?;
            columns.push(Column {
                field: view.field,
                validity: Some(validity),
                values,
            });
        }
        Ok(ReadBatch {
            data: ColumnarBatch {
                rows: end - start,
                columns,
            },
            selection: None,
        })
    }

    // Only the last key is retained between batches, including across frame boundaries.
    pub(in crate::engine) fn verify_order(
        batch: &ColumnarBatch<'_>,
        keys: &[usize],
        last: &mut Vec<Cell>,
    ) -> Result<()> {
        for (&idx, prev) in keys.iter().zip(last.iter()) {
            match compare(prev, &key(&batch.columns[idx], 0)?) {
                Ordering::Less => break,
                Ordering::Equal => (),
                Ordering::Greater => return Err(Error::ContractMismatch),
            }
        }
        if !ordered(batch, keys)? {
            return Err(Error::ContractMismatch);
        }
        last.clear();
        for &idx in keys {
            last.push(key(&batch.columns[idx], batch.rows - 1)?);
        }
        Ok(())
    }
}

fn variable(payload: &[u8], offsets: &[U64], data: &[u8], text: bool) -> Storage {
    Storage::Variable {
        text,
        offsets: location(payload, offsets.as_bytes()),
        data: location(payload, data),
        scratch: Vec::new(),
    }
}

impl Storage {
    fn values<'a>(&'a mut self, payload: &'a [u8], rows: Range<usize>) -> Result<Values<'a>> {
        match self {
            Self::Native { kind, start, width } => {
                let part = *start + rows.start * *width..*start + rows.end * *width;
                borrow(*kind, &payload[part]).ok_or(Error::Corrupt)
            }
            Self::Converted(a) => Ok(a.slice(rows)),
            Self::Variable {
                text,
                offsets,
                data,
                scratch,
            } => {
                let offsets = <[U64]>::ref_from_bytes(&payload[offsets.clone()])
                    .map_err(|_| Error::Corrupt)?;
                let offsets = &offsets[rows.start..=rows.end];
                let base = offsets[0].get();
                scratch.clear();
                scratch.extend(offsets.iter().map(|n| n.get() - base));
                let start = usize::try_from(base).map_err(|_| Error::Corrupt)?;
                let end = usize::try_from(offsets[rows.len()].get()).map_err(|_| Error::Corrupt)?;
                let data = &payload[data.clone()][start..end];
                Ok(if *text {
                    Values::Utf8 {
                        offsets: scratch,
                        data: str::from_utf8(data).map_err(|_| Error::Corrupt)?,
                    }
                } else {
                    Values::Binary {
                        offsets: scratch,
                        data,
                    }
                })
            }
        }
    }
}

fn valid(column: &Column<'_>, index: usize) -> bool {
    column.validity.is_none_or(|mask| present(mask, index))
}

fn key(column: &Column<'_>, index: usize) -> Result<Cell> {
    if valid(column, index) {
        cell(&column.values, index)
    } else {
        Ok(Cell::Null)
    }
}

fn ordered(batch: &ColumnarBatch<'_>, keys: &[usize]) -> Result<bool> {
    if let &[idx] = keys {
        let col = &batch.columns[idx];
        if col.validity.is_none_or(|v| all_present(v, batch.rows))
            && let Some(result) = sorted(&col.values)
        {
            return Ok(result);
        }
    }
    for i in 1..batch.rows {
        for &idx in keys {
            let col = &batch.columns[idx];
            let cmp = match (valid(col, i - 1), valid(col, i)) {
                (true, true) => adjacent(&col.values, i)?,
                (a, b) => a.cmp(&b),
            };
            match cmp {
                Ordering::Less => break,
                Ordering::Equal => (),
                Ordering::Greater => return Ok(false),
            }
        }
    }
    Ok(true)
}
