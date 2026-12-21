//! Revision 2. All integers are little endian, including on unaligned input.
//! Counts precede the fixed-stride tables. Names occupy the final byte pool.

use super::{FORMAT_MAJOR, Header};
use crate::{
    Error, Result,
    accelerators::{FeatureRequirement, FileProfile},
    engine::{data, disk::HEADER_LIMIT},
    schema::{DataType, Direction, Field, Record, SortKey},
};
use zerocopy::{
    FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
    little_endian::{U16, U32, U64},
};

const APPEND_ONLY: u8 = 1;
const VERSIONED: u8 = 2;
const OPEN: u8 = 1;

fn mode(schema: &Record) -> u8 {
    if schema.revision_field.is_some() {
        VERSIONED
    } else {
        APPEND_ONLY
    }
}

#[derive(FromBytes, IntoBytes, KnownLayout, Immutable, Unaligned)]
#[repr(C)]
struct Descriptor {
    table: [u8; 16],
    partition: U64,
    schema_version: U64,
    schema_hash: [u8; 32],
    contract_hash: [u8; 32],
    mode: u8,
    state: u8,
    page_layout: U16,
    fields: U32,
    keys: U32,
    order: U32,
    readers: U32,
    writers: U32,
    optional: U32,
    name_len: U32,
}

#[derive(FromBytes, IntoBytes, KnownLayout, Immutable, Unaligned)]
#[repr(C)]
struct Column {
    id: U32,
    name_len: U32,
    kind: u8,
    scale: u8,
    nullable: u8,
    codecs: u8,
}

#[derive(FromBytes, IntoBytes, KnownLayout, Immutable, Unaligned)]
#[repr(C)]
struct Feature {
    id: U32,
    version: U16,
}

const _: () = {
    assert!(size_of::<Descriptor>() == 128);
    assert!(size_of::<Column>() == 12);
    assert!(size_of::<Feature>() == 6);
};

// Tags 1..=15 match the corresponding MPG1 physical types. The final two
// preserve the logical interpretation of an i64 or i128.
const TYPES: [&str; 17] = [
    "bool",
    "i8",
    "i16",
    "i32",
    "i64",
    "i128",
    "u8",
    "u16",
    "u32",
    "u64",
    "u128",
    "f32",
    "f64",
    "binary",
    "utf8",
    "timestamp",
    "decimal",
];

fn count(n: usize) -> Result<U32> {
    u32::try_from(n)
        .map(U32::new)
        .map_err(|_| Error::InvalidSchema)
}

impl Column {
    fn new(field: &Field) -> Result<Self> {
        let ty = &field.data_type;
        let kind = TYPES
            .iter()
            .position(|&s| s == ty.name)
            .ok_or(Error::Unsupported)?;
        Ok(Self {
            id: field.id.into(),
            name_len: count(field.name.len())?,
            kind: u8::try_from(kind + 1).map_err(|_| Error::InvalidSchema)?,
            scale: if ty.name == "decimal" {
                ty.parameters
                    .first()
                    .and_then(|v| v.parse().ok())
                    .ok_or(Error::InvalidSchema)?
            } else {
                0
            },
            nullable: field.nullable.into(),
            codecs: data::codec_flags(data::Kind::parse(field)?, &field.codecs)?,
        })
    }

    fn field(&self, names: &mut &[u8]) -> Result<Field> {
        let kind = *TYPES
            .get(usize::from(self.kind.wrapping_sub(1)))
            .ok_or(Error::Unsupported)?;
        if self.nullable > 1 || (kind != "decimal" && self.scale != 0) {
            return Err(Error::Corrupt);
        }
        let supported = data::PAGE_CODECS
            .iter()
            .fold(0, |bits, (_, bit)| bits | bit);
        let codecs = match self.codecs {
            0 => Vec::new(),
            1 => vec!["raw".into()],
            mask if mask & !supported == 0 => data::PAGE_CODECS
                .into_iter()
                .filter(|&(_, bit)| mask & bit != 0)
                .map(|(name, _)| name.into())
                .collect(),
            _ => return Err(Error::Corrupt),
        };
        let parameters = match kind {
            "decimal" => vec![self.scale.to_string()],
            "timestamp" => vec!["ns".into()],
            _ => Vec::new(),
        };
        Ok(Field {
            id: self.id.get(),
            name: name(names, self.name_len)?,
            data_type: DataType {
                name: kind.into(),
                parameters,
            },
            codecs,
            historical_default: None,
            nullable: self.nullable == 1,
        })
    }
}

// Hash the canonical bytes, never the native memory layout of public Rust types.
pub(super) fn fingerprints(schema: &Record) -> Result<(Vec<u8>, Vec<u8>)> {
    let mut physical = blake3::Hasher::new();
    physical
        .update(b"MPB2/schema")
        .update(&schema.version.to_le_bytes())
        .update(count(schema.name.len())?.as_bytes())
        .update(schema.name.as_bytes())
        .update(count(schema.fields.len())?.as_bytes());
    for field in &schema.fields {
        physical
            .update(Column::new(field)?.as_bytes())
            .update(field.name.as_bytes());
    }
    let mut contract = blake3::Hasher::new();
    contract.update(b"MPB2/contract").update(&[mode(schema)]);
    if let Some(id) = schema.revision_field {
        contract.update(&id.to_le_bytes());
    }
    contract.update(count(schema.key_fields.len())?.as_bytes());
    for id in &schema.key_fields {
        contract.update(&id.to_le_bytes());
    }
    contract.update(count(schema.sort_key.len())?.as_bytes());
    for key in &schema.sort_key {
        contract.update(&key.field.to_le_bytes());
    }
    Ok((
        physical.finalize().as_bytes().to_vec(),
        contract.finalize().as_bytes().to_vec(),
    ))
}

pub(super) fn encode(header: &Header) -> Result<Vec<u8>> {
    let schema = &header.schema;
    let profile = &header.profile;
    let descriptor = Descriptor {
        table: header.table_id,
        partition: header.partition.into(),
        schema_version: schema.version.into(),
        schema_hash: schema
            .schema_hash
            .as_slice()
            .try_into()
            .map_err(|_| Error::InvalidSchema)?,
        contract_hash: schema
            .contract_hash
            .as_slice()
            .try_into()
            .map_err(|_| Error::InvalidSchema)?,
        mode: mode(schema),
        state: OPEN,
        // Legacy readers reject nonzero layout bits before parsing column flags.
        page_layout: U16::new(header.layout()),
        fields: count(schema.fields.len())?,
        keys: count(schema.key_fields.len())?,
        order: count(schema.sort_key.len())?,
        readers: count(profile.required_readers.len())?,
        writers: count(profile.required_writers.len())?,
        optional: count(profile.optional.len())?,
        name_len: count(schema.name.len())?,
    };
    let features = profile
        .required_readers
        .iter()
        .chain(&profile.required_writers)
        .chain(&profile.optional);
    let len = size_of::<Descriptor>()
        + std::mem::size_of_val(schema.revision_field.as_slice())
        + schema.fields.len() * size_of::<Column>()
        + (schema.key_fields.len() + schema.sort_key.len()) * size_of::<U32>()
        + (profile.required_readers.len()
            + profile.required_writers.len()
            + profile.optional.len())
            * size_of::<Feature>()
        + schema.name.len()
        + schema.fields.iter().map(|f| f.name.len()).sum::<usize>();
    if len as u64 > HEADER_LIMIT {
        return Err(Error::Unsupported);
    }
    let mut out = Vec::with_capacity(len);
    out.extend_from_slice(descriptor.as_bytes());
    if let Some(id) = schema.revision_field {
        out.extend_from_slice(&id.to_le_bytes());
    }
    for field in &schema.fields {
        out.extend_from_slice(Column::new(field)?.as_bytes());
    }
    for id in schema
        .key_fields
        .iter()
        .chain(schema.sort_key.iter().map(|k| &k.field))
    {
        out.extend_from_slice(&id.to_le_bytes());
    }
    for f in features {
        out.extend_from_slice(
            Feature {
                id: f.id.into(),
                version: f.version.into(),
            }
            .as_bytes(),
        );
    }
    out.extend_from_slice(schema.name.as_bytes());
    for f in &schema.fields {
        out.extend_from_slice(f.name.as_bytes());
    }
    Ok(out)
}

fn name(pool: &mut &[u8], len: U32) -> Result<String> {
    let bytes = pool.split_off(..len.get() as usize).ok_or(Error::Corrupt)?;
    Ok(str::from_utf8(bytes)
        .map_err(|_| Error::Corrupt)?
        .to_owned())
}

fn table<'a, T: FromBytes + KnownLayout + Immutable + Unaligned>(
    rest: &mut &'a [u8],
    count: U32,
) -> Result<&'a [T]> {
    let (slice, tail) = <[T]>::ref_from_prefix_with_elems(rest, count.get() as usize)
        .map_err(|_| Error::Corrupt)?;
    *rest = tail;
    Ok(slice)
}

fn features(input: &[Feature]) -> Vec<FeatureRequirement> {
    input
        .iter()
        .map(|f| FeatureRequirement {
            id: f.id.get(),
            version: f.version.get(),
        })
        .collect()
}

pub(super) fn decode(bytes: &[u8]) -> Result<Header> {
    let (d, mut rest) = Descriptor::ref_from_prefix(bytes).map_err(|_| Error::Corrupt)?;
    if d.state != OPEN
        || !matches!(
            d.page_layout.get(),
            0..=2 | 4 | 8 | 12 | 24 | 28 | 72 | 76 | 200 | 204 | super::DICTIONARY_LAYOUT
        )
    {
        return Err(Error::Unsupported);
    }
    let revision_field = match d.mode {
        APPEND_ONLY => None,
        VERSIONED => {
            let (id, tail) = U32::ref_from_prefix(rest).map_err(|_| Error::Corrupt)?;
            rest = tail;
            Some(id.get())
        }
        _ => return Err(Error::Unsupported),
    };
    // Prove all table extents before allocating from any persisted count.
    let fields = table::<Column>(&mut rest, d.fields)?;
    let keys = table::<U32>(&mut rest, d.keys)?;
    let order = table::<U32>(&mut rest, d.order)?;
    let readers = table::<Feature>(&mut rest, d.readers)?;
    let writers = table::<Feature>(&mut rest, d.writers)?;
    let optional = table::<Feature>(&mut rest, d.optional)?;
    let schema = Record {
        name: name(&mut rest, d.name_len)?,
        version: d.schema_version.get(),
        schema_hash: d.schema_hash.to_vec(),
        contract_hash: d.contract_hash.to_vec(),
        revision_field,
        fields: fields
            .iter()
            .map(|f| f.field(&mut rest))
            .collect::<Result<_>>()?,
        key_fields: keys.iter().map(|key| key.get()).collect(),
        sort_key: order
            .iter()
            .map(|id| SortKey {
                field: id.get(),
                direction: Direction::Ascending,
            })
            .collect(),
    };
    if !rest.is_empty() {
        return Err(Error::Corrupt);
    }
    let header = Header {
        table_id: d.table,
        partition: d.partition.get(),
        schema,
        profile: FileProfile {
            format_major: FORMAT_MAJOR,
            format_minor: 0,
            required_readers: features(readers),
            required_writers: features(writers),
            optional: features(optional),
        },
    };
    if d.page_layout.get() != header.layout() {
        return Err(Error::Unsupported);
    }
    Ok(header)
}

#[cfg(test)]
#[path = "wire.tests.rs"]
mod tests;
