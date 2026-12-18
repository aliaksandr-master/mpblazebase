//! Validated physical values shared by row, column and page boundaries.
use crate::{
    Error, Result,
    accelerators::{Column, ColumnarBatch, ReadBatch, Values},
    schema::{Direction, Field, FieldId, Record},
};
use std::{
    cmp::Ordering,
    collections::{HashMap, HashSet},
};

pub(super) const MAX_CELLS: usize = 1_000_000;
pub(super) const MAX_BYTES: usize = 64 * 1024 * 1024;
// MPG2 page tags also select the corresponding bit in the column descriptor.
pub(super) const LZ4: u8 = 1;
pub(super) const DELTA_LZ4: u8 = 2;
pub(super) const SPARSE: u8 = 3;
pub(super) const DICTIONARY: u8 = 4;
pub(super) const DICTIONARY_NAME: &str = "dictionary";
pub(super) const PAGE_CODECS: [(&str, u8); 4] = [
    ("lz4", 1 << LZ4),
    ("delta-lz4", 1 << DELTA_LZ4),
    ("sparse", 1 << SPARSE),
    (DICTIONARY_NAME, 1 << DICTIONARY),
];

/// One value per field, in descriptor order.
pub type Row = Vec<Cell>;

// Keep the wire tags, physical types and both directions of the column
// conversion exhaustive over the same list. Tags are part of format v1.
macro_rules! numbers {
    ($apply:ident) => {
        $apply! {
            I8 i8 2, I16 i16 3, I32 i32 4, I64 i64 5, I128 i128 6,
            U8 u8 7, U16 u16 8, U32 u32 9, U64 u64 10, U128 u128 11,
            F32 f32 12, F64 f64 13,
        }
    };
}

macro_rules! physical {
    ($($variant:ident $ty:ident $tag:literal,)+) => {
        /// A physical value. Decimal coefficients use I128, nanoseconds use I64.
        #[derive(Debug, Clone, PartialEq)]
        #[non_exhaustive]
        pub enum Cell {
            /// Absent value in a nullable field.
            Null,
            /// Boolean value.
            Bool(bool),
            $(#[doc = concat!("A native `", stringify!($ty), "` value.")]
            $variant($ty),)+
            /// Uninterpreted bytes.
            Binary(Vec<u8>),
            /// UTF-8 text.
            Utf8(String),
        }

        #[derive(Clone, Copy, PartialEq, Eq)]
        #[repr(u8)]
        pub(super) enum Kind {
            Bool = 1,
            $($variant = $tag,)+
            Binary = 14,
            Utf8 = 15,
        }

        #[derive(Clone, Debug)]
        enum Array {
            Bool(Vec<bool>),
            $($variant(Vec<$ty>),)+
            Binary(Vec<u64>, Vec<u8>),
            Utf8(Vec<u64>, String),
        }

        impl Kind {
            // Fill non-key columns in physical deletion markers.
            pub(super) fn empty(self) -> Cell {
                match self {
                    Kind::Bool => Cell::Bool(false),
                    $(Kind::$variant => Cell::$variant(<$ty>::default()),)+
                    Kind::Binary => Cell::Binary(Vec::new()),
                    Kind::Utf8 => Cell::Utf8(String::new()),
                }
            }

            pub(super) fn accepts(self, value: &Cell, nullable: bool) -> bool {
                match value {
                    Cell::Null => nullable,
                    Cell::Bool(_) => self == Self::Bool,
                    $(Cell::$variant(_) => self == Self::$variant,)+
                    Cell::Binary(_) => self == Self::Binary,
                    Cell::Utf8(_) => self == Self::Utf8,
                }
            }

            pub(super) fn parse(field: &Field) -> Result<Self> {
                let ty = &field.data_type;
                match (ty.name.as_str(), ty.parameters.as_slice()) {
                    ("bool", []) => Ok(Self::Bool),
                    $((stringify!($ty), []) => Ok(Self::$variant),)+
                    ("binary", []) => Ok(Self::Binary),
                    ("utf8", []) => Ok(Self::Utf8),
                    ("timestamp", [unit]) if unit == "ns" => Ok(Self::I64),
                    ("decimal", [scale]) if scale.parse::<u8>()
                        .is_ok_and(|n| n <= 38 && n.to_string() == *scale) => Ok(Self::I128),
                    _ => Err(Error::Unsupported),
                }
            }

            fn allocate(self, count: usize) -> Array {
                match self {
                    Self::Bool => Array::Bool(Vec::with_capacity(count)),
                    $(Self::$variant => Array::$variant(Vec::with_capacity(count)),)+
                    Self::Binary => Array::Binary(vec![0], Vec::new()),
                    Self::Utf8 => Array::Utf8(vec![0], String::new()),
                }
            }
        }

        impl Array {
            fn values(&self) -> Values<'_> {
                match self {
                    Self::Bool(v) => Values::Bool(v),
                    $(Self::$variant(v) => Values::$variant(v),)+
                    Self::Binary(offsets, data) => Values::Binary { offsets, data },
                    Self::Utf8(offsets, data) => Values::Utf8 { offsets, data },
                }
            }

            fn push(&mut self, cell: &Cell) -> Result<()> {
                match (self, cell) {
                    (Self::Bool(v), Cell::Bool(x)) => v.push(*x),
                    (Self::Bool(v), Cell::Null) => v.push(false),
                    $((Self::$variant(v), Cell::$variant(x)) => v.push(*x),
                    (Self::$variant(v), Cell::Null) => v.push($ty::default()),)+
                    (Self::Binary(offsets, v), Cell::Binary(x)) => {
                        v.extend_from_slice(x);
                        offsets.push(v.len() as u64);
                    }
                    (Self::Utf8(offsets, v), Cell::Utf8(x)) => {
                        v.push_str(x);
                        offsets.push(v.len() as u64);
                    }
                    (Self::Binary(offsets, _)|Self::Utf8(offsets, _), Cell::Null) =>
                        offsets.push(*offsets.last().ok_or(Error::ContractMismatch)?),
                    _ => return Err(Error::ContractMismatch),
                }
                Ok(())
            }
        }

        fn shape(v: &Values<'_>) -> (Kind, usize) {
            match v {
                Values::Bool(v) => (Kind::Bool, v.len()),
                $(Values::$variant(v) => (Kind::$variant, v.len()),)+
                Values::Binary { offsets, .. } => (Kind::Binary, offsets.len().saturating_sub(1)),
                Values::Utf8 { offsets, .. } => (Kind::Utf8, offsets.len().saturating_sub(1)),
            }
        }

        pub(super) fn cell(v: &Values<'_>, index: usize) -> Result<Cell> {
            Ok(match v {
                Values::Bool(v) => Cell::Bool(v[index]),
                $(Values::$variant(v) => Cell::$variant(v[index]),)+
                Values::Binary { offsets, data } =>
                    Cell::Binary(data[range(offsets, index)?].to_vec()),
                Values::Utf8 { offsets, data } =>
                    Cell::Utf8(data[range(offsets, index)?].to_owned()),
            })
        }

        pub(super) fn compare(a: &Cell, b: &Cell) -> Ordering {
            match (a, b) {
                (Cell::Null, Cell::Null) => Ordering::Equal,
                (Cell::Null, _) => Ordering::Less,
                (_, Cell::Null) => Ordering::Greater,
                (Cell::Bool(x), Cell::Bool(y)) => x.cmp(y),
                $((Cell::$variant(x), Cell::$variant(y)) => x.partial_cmp(y).unwrap_or(Ordering::Equal),)+
                (Cell::Binary(x), Cell::Binary(y)) => x.cmp(y),
                (Cell::Utf8(x), Cell::Utf8(y)) => x.cmp(y),
                _ => unreachable!("sort fields have a single validated physical type"),
            }
        }
    };
}
pub(super) use numbers;
numbers!(physical);

mod fixed;
pub(super) mod pages;
mod stream;
pub(super) use fixed::Fixed;
pub(super) use stream::FrameBatch;
#[cfg(test)]
#[path = "data.admission.tests.rs"]
mod admission_tests;
#[cfg(test)]
#[path = "data.tests.rs"]
mod tests;

// Preserve the two original raw declarations. A non-raw list is an ordered
// subset of PAGE_CODECS, so its bit mask has exactly one spelling.
pub(super) fn codec_flags(kind: Kind, codecs: &[String]) -> Result<u8> {
    match codecs {
        [] => return Ok(0),
        [codec] if codec == "raw" => return Ok(1),
        _ if matches!(kind, Kind::Binary | Kind::Utf8) => return Err(Error::Unsupported),
        _ => {}
    }
    let mut remaining = codecs.iter().peekable();
    let mut flags = 0;
    for (name, bit) in PAGE_CODECS {
        if remaining.next_if(|codec| codec.as_str() == name).is_some() {
            flags |= bit;
        }
    }
    if remaining.next().is_some()
        || (flags & (1 << DELTA_LZ4) != 0 && !matches!(kind, Kind::I64 | Kind::U64))
        || (flags & (1 << DICTIONARY) != 0 && kind != Kind::U64)
    {
        return Err(Error::Unsupported);
    }
    Ok(flags)
}

pub(super) fn validate(schema: &Record) -> Result<()> {
    if schema.name.trim().is_empty() || schema.fields.is_empty() {
        return Err(Error::InvalidSchema);
    }
    let mut fields = HashMap::new();
    let mut names = HashSet::new();
    for f in &schema.fields {
        if f.historical_default.is_some() {
            return Err(Error::Unsupported);
        }
        let kind = Kind::parse(f)?;
        codec_flags(kind, &f.codecs)?;
        if f.name.trim().is_empty()
            || !names.insert(&f.name)
            || fields.insert(f.id, (kind, f.nullable)).is_some()
        {
            return Err(Error::InvalidSchema);
        }
    }
    let mut seen = HashSet::new();
    for id in &schema.key_fields {
        let &(kind, nullable) = fields.get(id).ok_or(Error::InvalidSchema)?;
        if !seen.insert(*id) || nullable || matches!(kind, Kind::F32 | Kind::F64) {
            return Err(Error::InvalidSchema);
        }
    }
    if let Some(id) = schema.revision_field {
        let &(kind, nullable) = fields.get(&id).ok_or(Error::InvalidSchema)?;
        if kind != Kind::U64 {
            return Err(Error::Unsupported);
        }
        if nullable || seen.is_empty() || seen.contains(&id) {
            return Err(Error::InvalidSchema);
        }
    }
    seen.clear();
    for key in &schema.sort_key {
        if key.direction != Direction::Ascending {
            return Err(Error::Unsupported);
        }
        let &(kind, _) = fields.get(&key.field).ok_or(Error::InvalidSchema)?;
        if !seen.insert(key.field) || matches!(kind, Kind::F32 | Kind::F64) {
            return Err(Error::InvalidSchema);
        }
    }
    Ok(())
}

pub(super) fn field_indices(schema: &Record) -> HashMap<FieldId, usize> {
    schema
        .fields
        .iter()
        .enumerate()
        .map(|(i, f)| (f.id, i))
        .collect()
}

pub(super) fn sort_indices(schema: &Record) -> Vec<usize> {
    let indices = field_indices(schema);
    schema
        .sort_key
        .iter()
        .map(|key| indices[&key.field])
        .collect()
}

pub(super) fn sort(schema: &Record, rows: &mut [Row]) {
    let order = sort_indices(schema);
    rows.sort_by(|a, b| {
        order
            .iter()
            .map(|&i| compare(&a[i], &b[i]))
            .find(|v| !v.is_eq())
            .unwrap_or(Ordering::Equal)
    });
}

fn range(offsets: &[u64], index: usize) -> Result<std::ops::Range<usize>> {
    let to_index = |v| usize::try_from(v).map_err(|_| Error::ContractMismatch);
    Ok(to_index(offsets[index])?..to_index(offsets[index + 1])?)
}

fn check_shape(fields: usize, count: usize) -> Result<()> {
    if fields == 0 || count == 0 || count > MAX_CELLS / fields {
        return Err(Error::ContractMismatch);
    }
    Ok(())
}

pub(super) fn present(mask: &[u8], i: usize) -> bool {
    mask[i / 8] & (1 << (i % 8)) != 0
}

fn all_present(mask: &[u8], count: usize) -> bool {
    let bytes = count / 8;
    mask[..bytes].iter().all(|&b| b == u8::MAX) && (bytes * 8..count).all(|i| present(mask, i))
}

// Append low-bit-first validity to a zero-padded bitmap. Neither a source
// byte's padding nor bits from an earlier fragment may leak into later rows.
fn merge_mask(out: &mut [u8], offset: usize, mask: Option<&[u8]>, rows: usize) {
    let end = offset + rows;
    let dst = &mut out[offset / 8..end.div_ceil(8)];
    let shift = offset % 8;
    match mask {
        None => {
            dst[0] |= u8::MAX << shift;
            dst[1..].fill(u8::MAX);
        }
        Some(src) if shift == 0 => dst.copy_from_slice(src),
        Some(src) => {
            for (i, &byte) in src.iter().enumerate() {
                dst[i] |= byte << shift;
                if let Some(next) = dst.get_mut(i + 1) {
                    *next = byte >> (8 - shift);
                }
            }
        }
    }
    if !end.is_multiple_of(8) {
        dst[dst.len() - 1] &= (1 << (end % 8)) - 1;
    }
}

fn check_column(field: &Field, column: &Column<'_>, count: usize) -> Result<usize> {
    if shape(&column.values) != (Kind::parse(field)?, count) {
        return Err(Error::ContractMismatch);
    }
    if let Some(mask) = column.validity
        && (mask.len() != count.div_ceil(8) || (!field.nullable && !all_present(mask, count)))
    {
        return Err(Error::ContractMismatch);
    }
    let (offsets, size) = match &column.values {
        Values::Binary { offsets, data } => (*offsets, data.len()),
        Values::Utf8 { offsets, data } => (*offsets, data.len()),
        _ => return Ok(0),
    };
    if offsets[0] != 0 || offsets[count] != size as u64 || !offsets.is_sorted() {
        return Err(Error::ContractMismatch);
    }
    if let Values::Utf8 { data, .. } = &column.values {
        for &offset in offsets {
            if !data.is_char_boundary(usize::try_from(offset).map_err(|_| Error::ContractMismatch)?)
            {
                return Err(Error::ContractMismatch);
            }
        }
    }
    if let Some(mask) = column.validity {
        // Monotone, bounded offsets make every disjoint range fit in size.
        let retained: u64 = offsets
            .windows(2)
            .enumerate()
            .filter(|(i, _)| present(mask, *i))
            .map(|(_, pair)| pair[1] - pair[0])
            .sum();
        return usize::try_from(retained).map_err(|_| Error::ContractMismatch);
    }
    Ok(size)
}

pub(super) struct ColumnPlan<'a> {
    pub(super) fragments: Vec<ColumnarBatch<'a>>,
    pub(super) rows: usize,
    pub(super) size: usize,
}

impl<'a> ColumnPlan<'a> {
    pub(super) fn new(schema: &Record, mut fragments: Vec<ColumnarBatch<'a>>) -> Result<Self> {
        let rows = super::preflight(&fragments, schema.fields.len())?;
        let mut budget = pages::budget(schema, rows)?;
        let mut indices = None;
        for batch in &mut fragments {
            if batch.rows == 0 || batch.columns.len() != schema.fields.len() {
                return Err(Error::ContractMismatch);
            }
            // Reuse the submitted vectors. Allocate one field lookup for the
            // entire submission only if a fragment is out of schema order.
            for (i, field) in schema.fields.iter().enumerate() {
                while batch.columns[i].field != field.id {
                    let id = batch.columns[i].field;
                    let index = indices.get_or_insert_with(|| field_indices(schema));
                    let &dest = index.get(&id).ok_or(Error::ContractMismatch)?;
                    if batch.columns[dest].field == id {
                        return Err(Error::ContractMismatch);
                    }
                    batch.columns.swap(i, dest);
                }
                budget = budget
                    .checked_sub(check_column(field, &batch.columns[i], batch.rows)?)
                    .ok_or(Error::ContractMismatch)?;
            }
        }
        Ok(Self {
            fragments,
            rows,
            size: MAX_BYTES - budget,
        })
    }

    pub(super) fn encode(&self) -> Result<Vec<u8>> {
        pages::encode(&self.fragments, self.rows, self.size)
    }
}

#[cfg(test)]
pub(super) fn rows(schema: &Record, batch: ColumnarBatch<'_>) -> Result<Vec<Row>> {
    let plan = ColumnPlan::new(schema, vec![batch])?;
    materialize(&plan.fragments[0])
}

pub(super) fn materialize(batch: &ColumnarBatch<'_>) -> Result<Vec<Row>> {
    (0..batch.rows)
        .map(|i| {
            batch
                .columns
                .iter()
                .map(|c| {
                    if c.validity.is_none_or(|mask| present(mask, i)) {
                        cell(&c.values, i)
                    } else {
                        Ok(Cell::Null)
                    }
                })
                .collect()
        })
        .collect()
}

#[derive(Clone, Debug)]
struct BufferedColumn {
    field: FieldId,
    values: Array,
    validity: Vec<u8>,
}

#[derive(Clone, Debug)]
pub(super) struct Buffer {
    count: usize,
    columns: Vec<BufferedColumn>,
}

impl Buffer {
    pub(super) fn new(schema: &Record, rows: &[Row]) -> Result<Self> {
        Self::range(schema, rows, 0..schema.fields.len())
    }

    fn range(schema: &Record, rows: &[Row], fields: std::ops::Range<usize>) -> Result<Self> {
        if rows.iter().any(|row| row.len() != schema.fields.len()) {
            return Err(Error::ContractMismatch);
        }
        let mut columns = Vec::with_capacity(fields.len());
        for i in fields {
            let field = &schema.fields[i];
            let mut values = Kind::parse(field)?.allocate(rows.len());
            let mut validity = vec![0; rows.len().div_ceil(8)];
            for (j, row) in rows.iter().enumerate() {
                if row[i] != Cell::Null {
                    validity[j / 8] |= 1 << (j % 8);
                } else if !field.nullable {
                    return Err(Error::ContractMismatch);
                }
                values.push(&row[i])?;
            }
            columns.push(BufferedColumn {
                field: field.id,
                values,
                validity,
            });
        }
        Ok(Self {
            count: rows.len(),
            columns,
        })
    }

    pub(super) fn batch(&self) -> ReadBatch<'_> {
        let columns = self
            .columns
            .iter()
            .map(|column| Column {
                field: column.field,
                values: column.values.values(),
                validity: Some(&column.validity),
            })
            .collect();
        ReadBatch {
            data: ColumnarBatch {
                rows: self.count,
                columns,
            },
            selection: None,
        }
    }
}

pub(super) fn encoded_size(schema: &Record, rows: &[Row]) -> Result<usize> {
    let mut budget = pages::budget(schema, rows.len())?;
    if rows.iter().any(|row| row.len() != schema.fields.len()) {
        return Err(Error::ContractMismatch);
    }
    for (i, field) in schema.fields.iter().enumerate() {
        let kind = Kind::parse(field)?;
        for row in rows {
            if !kind.accepts(&row[i], field.nullable) {
                return Err(Error::ContractMismatch);
            }
            let size = match &row[i] {
                Cell::Binary(v) => v.len(),
                Cell::Utf8(v) => v.len(),
                _ => continue,
            };
            budget = budget.checked_sub(size).ok_or(Error::ContractMismatch)?;
        }
    }
    Ok(MAX_BYTES - budget)
}

pub(super) fn encode_rows(schema: &Record, rows: &[Row], size: usize) -> Result<Vec<u8>> {
    pages::encode(&[Buffer::new(schema, rows)?.batch().data], rows.len(), size)
}

#[cfg(test)]
pub(super) fn encode(schema: &Record, rows: &[Row]) -> Result<Vec<u8>> {
    encode_rows(schema, rows, encoded_size(schema, rows)?)
}

#[cfg(test)]
pub(super) fn encode_columns(schema: &Record, batch: ColumnarBatch<'_>) -> Result<Vec<u8>> {
    ColumnPlan::new(schema, vec![batch])?.encode()
}

pub(super) fn minimum_payload(schema: &Record) -> Result<usize> {
    Ok(MAX_BYTES - pages::budget(schema, 1)?)
}

pub(super) fn validate_payload(schema: &Record, payload: &[u8]) -> Result<usize> {
    pages::visit(schema, payload, |_, _, _, _| Ok(()))
}

pub(super) fn decode(schema: &Record, payload: &[u8]) -> Result<Vec<Row>> {
    let buffer = pages::decode(schema, payload)?;
    materialize(&buffer.batch().data).map_err(|_| Error::Corrupt)
}
