//! The daily route binds an immutable timestamp key to the file contract.

use crate::{
    Error, Result,
    accelerators::FileOptions,
    config::{MAX_CONFIG_BYTES, Settings},
    engine::{data::MAX_CELLS, metadata::Header},
    schema::{DataType, Direction, Field, FieldId, Record, SortKey},
};
use std::path::PathBuf;
use toml_edit::{Array, ArrayOfTables, Document, DocumentMut, Item, Table, Value, value};

const ROUTE: &[(&str, &str)] = &[
    ("path", "{year}/{month}/{day}.mpart"),
    ("timezone", "UTC"),
    ("unit", "ns"),
];
const STORAGE: &[(&str, &str)] = &[
    ("profile", "local"),
    ("access", "positioned"),
    ("mode", "append-only"),
    ("compression", "raw"),
    ("durability", "strict"),
];

pub(super) struct Definition {
    pub table_id: [u8; 16],
    pub schema: Record,
    pub field: FieldId,
    pub index: usize,
    pub max_rows: usize,
    pub ignored_hints: Vec<String>,
}

impl Definition {
    fn new(table_id: [u8; 16], schema: Record, field: FieldId) -> Result<Self> {
        let header = Header::requested(&FileOptions::append_only(table_id, 0, schema))?;
        // Check the descriptor size before any partition can be created.
        header.encode()?;
        let schema = header.schema;
        if !schema.key_fields.contains(&field) {
            return Err(Error::InvalidSchema);
        }
        // The file validator already requires non-null keys and timestamp unit ns.
        let index = schema
            .fields
            .iter()
            .position(|f| f.id == field && f.data_type.name == "timestamp")
            .ok_or(Error::InvalidSchema)?;
        Ok(Self {
            table_id,
            schema,
            field,
            index,
            max_rows: MAX_CELLS,
            ignored_hints: Vec::new(),
        })
    }

    fn route_hash(&self) -> String {
        blake3::Hasher::new()
            .update(b"MPB2/daily/UTC/ns")
            .update(&self.table_id)
            .update(&self.field.to_le_bytes())
            .update(&self.schema.schema_hash)
            .update(&self.schema.contract_hash)
            .finalize()
            .to_string()
    }
}

impl Settings {
    /// Generate a local append-only table routed by UTC day, without touching disk.
    /// The routing field must be a non-nullable timestamp in the record key.
    ///
    /// # Errors
    /// Returns an error for an invalid routing field, an unsupported file
    /// descriptor, a schema version outside the TOML integer range or a
    /// generated configuration larger than 4 MiB.
    pub fn daily(
        root: impl Into<PathBuf>,
        table_id: [u8; 16],
        schema: Record,
        field: FieldId,
    ) -> Result<Self> {
        let definition = Definition::new(table_id, schema, field)?;
        let mut document = DocumentMut::new();
        document["generation"] = value(1);
        let mut table = properties(ROUTE);
        table["id"] = value(format!("{:032x}", u128::from_be_bytes(table_id)));
        table["partition_field"] = value(i64::from(field));
        table["route_hash"] = value(definition.route_hash());
        document["table"] = Item::Table(table);
        let mut storage = properties(STORAGE);
        storage["multi_process"] = value(false);
        document["storage"] = Item::Table(storage);
        document["schema"] = Item::Table(encode_schema(&definition.schema)?);
        let mut limits = Table::new();
        limits["max_rows"] =
            value(i64::try_from(definition.max_rows).map_err(|_| Error::InvalidSchema)?);
        document["limits"] = Item::Table(limits);
        let toml = document.to_string();
        if toml.len() > MAX_CONFIG_BYTES {
            return Err(Error::Unsupported);
        }
        Ok(Self {
            root: root.into(),
            version: 1,
            toml,
        })
    }

    pub(super) fn from_toml(root: PathBuf, toml: String) -> Result<(Self, Definition)> {
        let (version, definition) = decode(&toml)?;
        Ok((
            Self {
                root,
                version,
                toml,
            },
            definition,
        ))
    }
}

fn properties(pairs: &[(&str, &str)]) -> Table {
    pairs
        .iter()
        .map(|&(key, text)| (key, value(text)))
        .collect()
}

fn encode_schema(schema: &Record) -> Result<Table> {
    let mut table = Table::new();
    table["name"] = value(&schema.name);
    table["version"] = value(i64::try_from(schema.version).map_err(|_| Error::InvalidSchema)?);
    for (key, bytes) in [
        ("schema_hash", &schema.schema_hash),
        ("contract_hash", &schema.contract_hash),
    ] {
        let hash = blake3::Hash::from_slice(bytes).map_err(|_| Error::InvalidSchema)?;
        table[key] = value(hash.to_string());
    }
    table["key_fields"] = value(
        schema
            .key_fields
            .iter()
            .copied()
            .map(i64::from)
            .collect::<Array>(),
    );
    table["sort_ascending"] = value(
        schema
            .sort_key
            .iter()
            .map(|key| i64::from(key.field))
            .collect::<Array>(),
    );
    let mut fields = ArrayOfTables::new();
    for field in &schema.fields {
        let mut entry = Table::new();
        entry["id"] = value(i64::from(field.id));
        entry["name"] = value(&field.name);
        entry["type"] = value(&field.data_type.name);
        entry["parameters"] = value(field.data_type.parameters.iter().collect::<Array>());
        entry["codecs"] = value(field.codecs.iter().collect::<Array>());
        entry["nullable"] = value(field.nullable);
        fields.push(entry);
    }
    table["fields"] = Item::ArrayOfTables(fields);
    Ok(table)
}

pub(super) fn parse(settings: &Settings) -> Result<Definition> {
    let (version, definition) = decode(&settings.toml)?;
    if version != settings.version {
        return Err(Error::ContractMismatch);
    }
    Ok(definition)
}

// Consume every required property. Anything left over outside [hints] is mandatory
// and unknown, including nested tables and misspellings of optional-looking keys.
fn take(table: &mut Table, key: &str) -> Result<Item> {
    table.remove(key).ok_or(Error::InvalidSchema)
}

fn section(document: &mut Table, key: &str) -> Result<Table> {
    take(document, key)?
        .into_table()
        .map_err(|_| Error::InvalidSchema)
}

fn finish(table: &Table) -> Result<()> {
    if !table.is_empty() {
        return Err(Error::Unsupported);
    }
    Ok(())
}

fn require(table: &mut Table, pairs: &[(&str, &str)]) -> Result<()> {
    for &(key, text) in pairs {
        if take(table, key)?.as_str() != Some(text) {
            return Err(Error::Unsupported);
        }
    }
    Ok(())
}

fn number<T: TryFrom<i64>>(integer: Option<i64>) -> Result<T> {
    T::try_from(integer.ok_or(Error::InvalidSchema)?).map_err(|_| Error::InvalidSchema)
}

fn text(table: &mut Table, key: &str) -> Result<String> {
    take(table, key)?
        .as_str()
        .map(str::to_owned)
        .ok_or(Error::InvalidSchema)
}

fn array<T>(table: &mut Table, key: &str, element: impl Fn(&Value) -> Result<T>) -> Result<Vec<T>> {
    take(table, key)?
        .as_array()
        .ok_or(Error::InvalidSchema)?
        .iter()
        .map(element)
        .collect()
}

fn string(item: &Value) -> Result<String> {
    item.as_str().map(str::to_owned).ok_or(Error::InvalidSchema)
}

fn decode_field(mut table: Table) -> Result<Field> {
    let field = Field {
        id: number(take(&mut table, "id")?.as_integer())?,
        name: text(&mut table, "name")?,
        data_type: DataType {
            name: text(&mut table, "type")?,
            parameters: array(&mut table, "parameters", string)?,
        },
        codecs: array(&mut table, "codecs", string)?,
        nullable: take(&mut table, "nullable")?
            .as_bool()
            .ok_or(Error::InvalidSchema)?,
        historical_default: None,
    };
    finish(&table)?;
    Ok(field)
}

fn hash(table: &mut Table, key: &str) -> Result<Vec<u8>> {
    let digest = blake3::Hash::from_hex(text(table, key)?).map_err(|_| Error::InvalidSchema)?;
    Ok(digest.as_bytes().to_vec())
}

fn decode_schema(mut table: Table) -> Result<Record> {
    let fields = take(&mut table, "fields")?
        .into_array_of_tables()
        .map_err(|_| Error::InvalidSchema)?;
    let record = Record {
        name: text(&mut table, "name")?,
        version: number(take(&mut table, "version")?.as_integer())?,
        schema_hash: hash(&mut table, "schema_hash")?,
        contract_hash: hash(&mut table, "contract_hash")?,
        fields: fields
            .into_iter()
            .map(decode_field)
            .collect::<Result<_>>()?,
        revision_field: None,
        key_fields: array(&mut table, "key_fields", |id| number(id.as_integer()))?,
        sort_key: array(&mut table, "sort_ascending", |id| {
            Ok(SortKey {
                field: number(id.as_integer())?,
                direction: Direction::Ascending,
            })
        })?,
    };
    finish(&table)?;
    Ok(record)
}

fn decode(toml: &str) -> Result<(u64, Definition)> {
    if toml.len() > MAX_CONFIG_BYTES {
        return Err(Error::Unsupported);
    }
    let mut document = Document::parse(toml)
        .map_err(|_| Error::InvalidSchema)?
        .into_table();
    let generation = number(take(&mut document, "generation")?.as_integer())?;
    if generation == 0 {
        return Err(Error::InvalidSchema);
    }
    let mut table = section(&mut document, "table")?;
    require(&mut table, ROUTE)?;
    let id = text(&mut table, "id")?;
    let uuid = u128::from_str_radix(&id, 16).map_err(|_| Error::InvalidSchema)?;
    if format!("{uuid:032x}") != id {
        return Err(Error::InvalidSchema);
    }
    let field = number(take(&mut table, "partition_field")?.as_integer())?;
    let route_hash = text(&mut table, "route_hash")?;
    finish(&table)?;
    let mut storage = section(&mut document, "storage")?;
    require(&mut storage, STORAGE)?;
    if take(&mut storage, "multi_process")?.as_bool() != Some(false) {
        return Err(Error::Unsupported);
    }
    finish(&storage)?;
    let mut limits = section(&mut document, "limits")?;
    let max_rows = number(take(&mut limits, "max_rows")?.as_integer())?;
    if !(1..=MAX_CELLS).contains(&max_rows) {
        return Err(Error::InvalidSchema);
    }
    finish(&limits)?;
    let schema = decode_schema(section(&mut document, "schema")?)?;
    let mut definition = Definition::new(uuid.to_be_bytes(), schema, field)?;
    if route_hash != definition.route_hash() {
        return Err(Error::ContractMismatch);
    }
    definition.max_rows = max_rows;
    if let Some(hints) = document.remove("hints") {
        definition.ignored_hints = hints
            .as_table_like()
            .ok_or(Error::InvalidSchema)?
            .iter()
            .map(|(key, _)| key.to_owned())
            .collect();
    }
    finish(&document)?;
    Ok((generation, definition))
}

#[cfg(test)]
#[path = "settings.tests.rs"]
mod tests;
