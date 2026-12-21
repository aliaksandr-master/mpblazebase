//! Bind key and predicate inputs once, before reading any rows.

use super::{
    Cell, Partition, Row,
    data::{self, Kind},
};
use crate::{
    Error, Key, Result,
    schema::{Field, Record},
    views::Expr,
};
use std::{cmp::Ordering, sync::OnceLock};

#[cfg(test)]
#[path = "expression.tests.rs"]
mod tests;

pub(super) fn ordered_kind(field: &Field) -> Result<Kind> {
    match Kind::parse(field)? {
        Kind::F32 | Kind::F64 => Err(Error::Unsupported),
        kind => Ok(kind),
    }
}

fn check_size(size: usize) -> Result<()> {
    if size > data::MAX_BYTES {
        return Err(Error::Backpressure);
    }
    Ok(())
}

fn write_bytes(out: &mut Key, value: &[u8]) -> Result<()> {
    check_size(out.len() + 4 + value.len())?;
    let len = u32::try_from(value.len()).map_err(|_| Error::Backpressure)?;
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(value);
    Ok(())
}

fn take<const N: usize>(input: &mut &[u8]) -> Result<[u8; N]> {
    let (value, rest) = input.split_first_chunk().ok_or(Error::ContractMismatch)?;
    *input = rest;
    Ok(*value)
}

#[derive(Clone, Copy)]
enum Encoding {
    Key,
    Literal,
}

fn variable<'a>(input: &mut &'a [u8], encoding: Encoding) -> Result<&'a [u8]> {
    let len = match encoding {
        Encoding::Key => u32::from_le_bytes(take(input)?) as usize,
        Encoding::Literal => input.len(),
    };
    input.split_off(..len).ok_or(Error::ContractMismatch)
}

macro_rules! scalars {
    ($($variant:ident $ty:ident $tag:literal,)+) => {
        pub(super) fn hash_literal(hash: &mut blake3::Hasher, cell: &Cell) {
            let mut add = |tag: u8, bytes: &[u8]| {
                hash.update(&[tag]).update(&bytes.len().to_le_bytes()).update(bytes);
            };
            match cell {
                Cell::Null => add(0, &[]),
                Cell::Bool(value) => add(Kind::Bool as u8, &[u8::from(*value)]),
                $(Cell::$variant(value) => add($tag, &value.to_le_bytes()),)+
                Cell::Binary(value) => add(Kind::Binary as u8, value),
                Cell::Utf8(value) => add(Kind::Utf8 as u8, value.as_bytes()),
            }
        }

        fn write_cell(out: &mut Key, cell: &Cell) -> Result<()> {
            match cell {
                Cell::Null => return Err(Error::ContractMismatch),
                Cell::Bool(value) => out.push(u8::from(*value)),
                $(Cell::$variant(value) => out.extend_from_slice(&value.to_le_bytes()),)+
                Cell::Binary(value) => write_bytes(out, value)?,
                Cell::Utf8(value) => write_bytes(out, value.as_bytes())?,
            }
            Ok(())
        }

        fn read_cell(kind: Kind, input: &mut &[u8], encoding: Encoding) -> Result<Cell> {
            Ok(match kind {
                Kind::Bool => match take(input)? {
                    [0] => Cell::Bool(false),
                    [1] => Cell::Bool(true),
                    _ => return Err(Error::ContractMismatch),
                },
                $(Kind::$variant => Cell::$variant($ty::from_le_bytes(take(input)?)),)+
                Kind::Binary => Cell::Binary(variable(input, encoding)?.to_vec()),
                Kind::Utf8 => Cell::Utf8(std::str::from_utf8(variable(input, encoding)?)
                    .map_err(|_| Error::ContractMismatch)?.to_owned()),
            })
        }
    };
}
data::numbers!(scalars);

// Recovery copies use the same scalar encodings as keys, with an explicit
// presence byte so nullable fields are distinguishable from zero and empty.
pub(super) fn retained_row(row: &[Cell]) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    for cell in row {
        let present = !matches!(cell, Cell::Null);
        bytes.push(u8::from(present));
        if present {
            write_cell(&mut bytes, cell)?;
        }
    }
    check_size(bytes.len())?;
    Ok(bytes)
}

pub(super) fn restored_row(schema: &Record, mut bytes: &[u8]) -> Result<Row> {
    let mut row = Row::with_capacity(schema.fields.len());
    for field in &schema.fields {
        row.push(match take(&mut bytes)? {
            [0] if field.nullable => Cell::Null,
            [1] => read_cell(Kind::parse(field)?, &mut bytes, Encoding::Key)?,
            _ => return Err(Error::Corrupt),
        });
    }
    if !bytes.is_empty() {
        return Err(Error::Corrupt);
    }
    Ok(row)
}

impl Partition {
    /// Encode only the identity cells, in the order of [`Record::key_fields`].
    /// Integers use fixed-width little-endian bytes, booleans use one byte (0 or 1),
    /// and UTF-8 and binary values carry a little-endian `u32` byte length.
    /// Key ordering uses the typed values, not the lexicographic order of these bytes.
    ///
    /// # Errors
    /// Returns [`Error::Unsupported`] for a keyless partition, [`Error::ContractMismatch`]
    /// for the wrong number or type of cells, and [`Error::Backpressure`] above 64 MiB.
    pub fn encode_key(&self, values: &[Cell]) -> Result<Key> {
        KeyDecoder::new(self.schema())?.encode(values)
    }
}

pub(super) enum KeyDecoder {
    Single(Kind),
    Composite(Vec<Kind>),
}

impl KeyDecoder {
    pub(super) fn new(schema: &Record) -> Result<Self> {
        match schema.key_fields.as_slice() {
            [] => Err(Error::Unsupported),
            [id] => {
                let field = schema
                    .fields
                    .iter()
                    .find(|f| f.id == *id)
                    .ok_or(Error::InvalidSchema)?;
                Ok(Self::Single(ordered_kind(field)?))
            }
            ids => {
                let indices = data::field_indices(schema);
                let mut kinds = Vec::with_capacity(ids.len());
                for id in ids {
                    let index = *indices.get(id).ok_or(Error::InvalidSchema)?;
                    kinds.push(ordered_kind(&schema.fields[index])?);
                }
                Ok(Self::Composite(kinds))
            }
        }
    }

    fn kinds(&self) -> &[Kind] {
        match self {
            Self::Single(kind) => std::slice::from_ref(kind),
            Self::Composite(kinds) => kinds,
        }
    }

    pub(super) fn encode(&self, values: &[Cell]) -> Result<Key> {
        if values.len() != self.kinds().len() {
            return Err(Error::ContractMismatch);
        }
        let mut bytes = Key::new();
        for (kind, cell) in self.kinds().iter().zip(values) {
            if !kind.accepts(cell, false) {
                return Err(Error::ContractMismatch);
            }
            write_cell(&mut bytes, cell)?;
        }
        check_size(bytes.len())?;
        Ok(bytes)
    }

    pub(super) fn decode(&self, mut bytes: &[u8]) -> Result<Row> {
        check_size(bytes.len())?;
        let mut row = Row::with_capacity(self.kinds().len());
        for &kind in self.kinds() {
            row.push(read_cell(kind, &mut bytes, Encoding::Key)?);
        }
        if !bytes.is_empty() {
            return Err(Error::ContractMismatch);
        }
        Ok(row)
    }
}

pub(super) fn decode_key(schema: &Record, bytes: &[u8]) -> Result<Row> {
    KeyDecoder::new(schema)?.decode(bytes)
}

#[derive(Clone)]
struct Comparison {
    slot: usize,
    test: Operator,
    literal: Cell,
    bloom: OnceLock<[u16; 3]>,
}

#[derive(Clone, Copy)]
pub(super) enum Operator {
    Eq,
    Ne,
    Gt,
    Ge,
    Lt,
    Le,
}

impl Operator {
    fn parse(name: &str) -> Result<Self> {
        Ok(match name {
            "eq" => Self::Eq,
            "ne" => Self::Ne,
            "gt" => Self::Gt,
            "ge" => Self::Ge,
            "lt" => Self::Lt,
            "le" => Self::Le,
            _ => return Err(Error::Unsupported),
        })
    }

    fn matches(self, order: Ordering) -> bool {
        match self {
            Self::Eq => order.is_eq(),
            Self::Ne => order.is_ne(),
            Self::Gt => order.is_gt(),
            Self::Ge => order.is_ge(),
            Self::Lt => order.is_lt(),
            Self::Le => order.is_le(),
        }
    }
}

// Flatten conjunctions at bind time. No tree traversal or field lookup per row.
fn visit(
    expr: &Expr,
    depth: usize,
    bind: &mut impl FnMut(&str, &[Expr]) -> Result<()>,
) -> Result<()> {
    let Expr::Call {
        function,
        args,
        data_type,
    } = expr
    else {
        return Err(Error::Unsupported);
    };
    if depth >= 32 {
        return Err(Error::Unsupported);
    }
    if data_type.name != "bool" || !data_type.parameters.is_empty() {
        return Err(Error::ContractMismatch);
    }
    if function != "and" {
        return bind(function, args);
    }
    if args.len() < 2 {
        return Err(Error::ContractMismatch);
    }
    for arg in args {
        visit(arg, depth + 1, bind)?;
    }
    Ok(())
}

#[derive(Clone, Copy)]
pub(super) enum FastFilter {
    Greater { field: usize, threshold: i64 },
    Equal { field: usize, literal: u64 },
}

#[derive(Clone)]
pub(super) struct Predicate {
    fields: Vec<usize>,
    comparisons: Vec<Comparison>,
}

impl Predicate {
    pub(super) fn bind(schema: &Record, expr: &Expr) -> Result<Self> {
        let indices = data::field_indices(schema);
        let mut slots = vec![None; schema.fields.len()];
        let mut fields = Vec::new();
        let mut comparisons = Vec::new();
        let mut bytes = 0;
        visit(expr, 0, &mut |name, args| {
            let test = Operator::parse(name)?;
            let [
                Expr::Field { id, data_type },
                Expr::Literal {
                    data_type: ty,
                    value,
                },
            ] = args
            else {
                return Err(Error::Unsupported);
            };
            let index = *indices.get(id).ok_or(Error::ContractMismatch)?;
            let field = &schema.fields[index];
            if data_type != &field.data_type || ty != data_type {
                return Err(Error::ContractMismatch);
            }
            bytes += value.len();
            check_size(bytes)?;
            if comparisons.len() >= data::MAX_CELLS {
                return Err(Error::Backpressure);
            }
            let mut raw = value.as_slice();
            let literal = read_cell(ordered_kind(field)?, &mut raw, Encoding::Literal)?;
            if !raw.is_empty() {
                return Err(Error::ContractMismatch);
            }
            let slot = *slots[index].get_or_insert_with(|| {
                fields.push(index);
                fields.len() - 1
            });
            comparisons.push(Comparison {
                slot,
                test,
                literal,
                bloom: OnceLock::new(),
            });
            Ok(())
        })?;
        Ok(Self {
            fields,
            comparisons,
        })
    }

    pub(super) fn fields(&self) -> &[usize] {
        &self.fields
    }

    pub(super) fn terms(
        &self,
    ) -> impl ExactSizeIterator<Item = (usize, Operator, &Cell, &OnceLock<[u16; 3]>)> {
        self.comparisons.iter().map(|term| {
            (
                self.fields[term.slot],
                term.test,
                &term.literal,
                &term.bloom,
            )
        })
    }

    pub(super) fn fast_filter(&self) -> Option<FastFilter> {
        let [term] = self.comparisons.as_slice() else {
            return None;
        };
        let field = self.fields[term.slot];
        match (term.test, &term.literal) {
            (Operator::Gt, Cell::I64(threshold)) => Some(FastFilter::Greater {
                field,
                threshold: *threshold,
            }),
            (Operator::Eq, Cell::U64(literal)) => Some(FastFilter::Equal {
                field,
                literal: *literal,
            }),
            _ => None,
        }
    }

    /// Conjunctions are already flattened. Resolve each slot back to its
    /// schema index, since different single-field filters all use slot zero.
    pub(super) fn hash_into(&self, hash: &mut blake3::Hasher) {
        hash.update(&self.comparisons.len().to_le_bytes());
        for term in &self.comparisons {
            hash.update(&self.fields[term.slot].to_le_bytes())
                .update(&[term.test as u8]);
            hash_literal(hash, &term.literal);
        }
    }

    /// The caller supplies exactly the validated cells selected by `fields()`.
    pub(super) fn matches(&self, row: &[Cell]) -> bool {
        self.comparisons.iter().all(|term| {
            let cell = &row[term.slot];
            !matches!(cell, Cell::Null) && term.test.matches(data::compare(cell, &term.literal))
        })
    }
}
