//! Versioned schema, types, codecs and transforms.
use super::{Result, Value};

/// Stable field identifier.
pub type FieldId = u32;

/// Logical type and its parameters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DataType {
    pub name: String,
    pub parameters: Vec<String>,
}

/// A schema field.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Field {
    pub id: FieldId,
    pub name: String,
    pub data_type: DataType,
    pub codecs: Vec<String>,
    pub historical_default: Option<Value>,
    pub nullable: bool,
}

/// Sort direction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Direction {
    Ascending,
    Descending,
}

/// Sort key component.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SortKey {
    pub field: FieldId,
    pub direction: Direction,
}

/// Versioned schema and its contract hash.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub name: String,
    pub version: u64,
    pub schema_hash: Vec<u8>,
    pub contract_hash: Vec<u8>,
    pub revision_field: Option<FieldId>,
    pub fields: Vec<Field>,
    pub key_fields: Vec<FieldId>,
    pub sort_key: Vec<SortKey>,
}

/// Supported codec operations.
pub struct Capabilities {
    pub encode: bool,
    pub decode: bool,
    pub ordered: bool,
}

/// Encodes and decodes values.
pub trait Codec {
    fn capabilities(&self) -> Capabilities;
    /// # Errors
    /// Rejects unrepresentable or invalid values.
    fn encode(&self, value: &Value) -> Result<Value>;
    /// # Errors
    /// Rejects damaged bytes, unsupported codecs and oversized decoded data.
    fn decode(&self, value: &Value) -> Result<Value>;
}

/// Reversible transformation contract.
pub trait Transform {
    /// # Errors
    /// Rejects unsupported input types or out-of-range values.
    fn forward(&self, value: &Value) -> Result<Value>;
    /// # Errors
    /// Rejects malformed data or incompatible transform parameters.
    fn reverse(&self, value: &Value) -> Result<Value>;
}

/// Registry of types and codecs.
pub trait Registry {
    type Codec: Codec;
    /// # Errors
    /// Reports missing codecs and unsupported type combinations.
    fn codec(&self, data_type: &DataType, name: &str) -> Result<Self::Codec>;
    /// # Errors
    /// Rejects incompatible inputs, versions or contract dependencies.
    fn validate(&self, schema: &Record, value: &Value) -> Result<()>;
}

/// Static projection supplied by a hand-written or generated Rust type.
pub trait TypedRecord {
    type Key;
    fn descriptor() -> Record;
    fn key(&self) -> Self::Key;
}
