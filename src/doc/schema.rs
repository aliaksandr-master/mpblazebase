//! Closed schemas and the version-one JSON interchange format.

use crate::{Error, Result};
use serde_json::{Value, json};

/// JSON field types. Array elements are non-null, including nested elements.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Type {
    Bool,
    U64,
    I64,
    /// Finite binary64. Integer JSON literals are converted to binary64.
    F64,
    String,
    Object(Vec<Field>),
    Array(Box<Type>),
}

/// Presence and nullability are independent constraints.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Field {
    pub name: String,
    pub kind: Type,
    pub optional: bool,
    pub nullable: bool,
}

impl Field {
    /// Require a present, non-null field.
    #[must_use]
    pub fn required(name: impl Into<String>, kind: Type) -> Self {
        Self {
            name: name.into(),
            kind,
            optional: false,
            nullable: false,
        }
    }

    /// Permit omission, but reject explicit null until requested.
    #[must_use]
    pub fn optional(name: impl Into<String>, kind: Type) -> Self {
        Self {
            optional: true,
            ..Self::required(name, kind)
        }
    }

    /// Accept an explicit JSON null.
    #[must_use]
    pub fn nullable(mut self) -> Self {
        self.nullable = true;
        self
    }
}

/// A checked, canonical field tree. The top-level value is always an object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Schema {
    version: u32,
    pub(super) root: Type,
}

impl Schema {
    /// Build a schema; declaration order has no effect on identity.
    ///
    /// # Errors
    /// Rejects version zero, depth over 64, duplicate, empty or dotted field names.
    pub fn new(version: u32, fields: Vec<Field>) -> Result<Self> {
        if version == 0 {
            return Err(Error::InvalidSchema);
        }
        let mut root = Type::Object(fields);
        root.prepare(0)?;
        Ok(Self { version, root })
    }

    /// Application schema version, independent of the JSON codec version.
    #[must_use]
    pub fn version(&self) -> u32 {
        self.version
    }

    /// Check a path. Numeric components following arrays are zero-based offsets.
    ///
    /// # Errors
    /// Returns an error if any step is unknown or structurally impossible.
    pub fn field_type(&self, path: &str) -> Result<&Type> {
        Ok(self.resolve(path)?.0)
    }

    pub(super) fn resolve(&self, path: &str) -> Result<(&Type, bool)> {
        let mut kind = &self.root;
        let mut nullable = false;
        for name in path.split('.') {
            (kind, nullable) = match kind {
                Type::Object(fields) => {
                    let field = lookup(fields, name).ok_or(Error::InvalidSchema)?;
                    (&field.kind, field.nullable)
                }
                Type::Array(item)
                    if name.bytes().all(|c| c.is_ascii_digit()) && name.parse::<u32>().is_ok() =>
                {
                    (item.as_ref(), false)
                }
                _ => return Err(Error::InvalidSchema),
            };
        }
        Ok((kind, nullable))
    }

    pub(super) fn extends(&self, old: &Self) -> bool {
        self.version > old.version && self.root.accepts(&old.root)
    }

    pub(super) fn descriptor(&self) -> Vec<u8> {
        let mut hash = blake3::Hasher::new();
        hash.update(b"mpblaze-doc/json-v1");
        hash.update(&self.version.to_le_bytes());
        hash.update(self.root.signature().to_string().as_bytes());
        hash.finalize().as_bytes().to_vec()
    }
}

pub(super) fn lookup<'a>(fields: &'a [Field], name: &str) -> Option<&'a Field> {
    fields
        .binary_search_by(|field| field.name.as_str().cmp(name))
        .ok()
        .map(|pos| &fields[pos])
}

impl Type {
    fn prepare(&mut self, depth: usize) -> Result<()> {
        if depth > 64 {
            return Err(Error::InvalidSchema);
        }
        match self {
            Self::Object(fields) => {
                fields.sort_unstable_by(|a, b| a.name.cmp(&b.name));
                if fields.windows(2).any(|pair| pair[0].name == pair[1].name) {
                    return Err(Error::InvalidSchema);
                }
                for field in fields {
                    if field.name.is_empty() || field.name.contains('.') {
                        return Err(Error::InvalidSchema);
                    }
                    field.kind.prepare(depth + 1)?;
                }
            }
            Self::Array(item) => item.prepare(depth + 1)?,
            _ => {}
        }
        Ok(())
    }

    fn accepts(&self, old: &Self) -> bool {
        match (self, old) {
            (Self::Array(new), Self::Array(prior)) => new.accepts(prior),
            (Self::Object(new), Self::Object(prior)) => {
                prior.iter().all(|prev| {
                    lookup(new, &prev.name).is_some_and(|next| {
                        (!prev.optional || next.optional)
                            && (!prev.nullable || next.nullable)
                            && next.kind.accepts(&prev.kind)
                    })
                }) && new
                    .iter()
                    .all(|field| field.optional || lookup(prior, &field.name).is_some())
            }
            _ => self == old,
        }
    }

    fn signature(&self) -> Value {
        match self {
            Self::Bool => json!("bool"),
            Self::I64 => json!("i64"),
            Self::U64 => json!("u64"),
            Self::F64 => json!("f64"),
            Self::String => json!("string"),
            Self::Array(item) => json!(["array", item.signature()]),
            Self::Object(fields) => Value::Array(
                fields
                    .iter()
                    .map(|f| json!([f.name, f.optional, f.nullable, f.kind.signature()]))
                    .collect(),
            ),
        }
    }

    pub(super) fn scalar(&self) -> bool {
        !matches!(self, Self::Array(_) | Self::Object(_))
    }

    pub(super) fn coerce(&self, value: Value, nullable: bool) -> Option<Value> {
        match self {
            _ if nullable && value.is_null() => Some(value),
            Self::Bool if value.is_boolean() => Some(value),
            Self::U64 if value.is_u64() => Some(value),
            Self::I64 if value.is_i64() => Some(value),
            Self::String if value.is_string() => Some(value),
            Self::F64 => value
                .as_f64()
                .map(|v| Value::from(if v == 0.0 { 0.0 } else { v })),
            _ => None,
        }
    }
}
