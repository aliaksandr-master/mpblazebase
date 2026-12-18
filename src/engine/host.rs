//! A bounded, runtime-independent Trade adapter. The transport negotiates
//! capabilities before opening the file and owns the handle until shutdown.
use super::{Cell, Local, Partition, Row, ViewCatalog, ViewValue};
use crate::{
    Error, Result,
    accelerators::{
        Capabilities, ColumnarReader, ColumnarWriter, FileFactory, FileOptions, InsertOptions,
        MultiGet,
    },
    bindings::{Bridge, Request, Response},
    concurrency::Snapshots,
    mutation::Version,
    query::{Query, Reader, Versioned},
    schema::{DataType, Direction, Field, Record, SortKey},
    write::{Batch, Operation, Patch, Writer},
};
use std::{path::Path, sync::Mutex};

mod columns;
mod stream;
use columns::{Columns, PageCursor};

#[cfg(test)]
#[path = "host.tests.rs"]
mod tests;

const MULTI_GET_LIMIT: u32 = 8192;

const VIEWS: &str = r#"generation = 1
[views.total]
select = ["count(*)", "sum(price)"]

[views.ids_above]
parameters = { minimum = "decimal(38,4)" }
filter = "price > :minimum"
select = ["trade_id"]

[views.above_price]
parameters = { minimum = "decimal(38,4)" }
filter = "price > :minimum"
"#;

/// One local Trade partition with a single outstanding paged result.
/// Requests and responses own their bytes. No runtime or borrowed guard
/// crosses the host boundary.
pub struct TradeBridge {
    file: Partition,
    views: ViewCatalog,
    read_only: bool,
    cursor: Mutex<stream::Session>,
}

impl TradeBridge {
    /// Return the exact strict file contract used by both native and host callers.
    #[must_use]
    pub fn options(mutable: bool) -> FileOptions {
        let field = |id, name: &str, ty: &str, parameters, nullable| Field {
            id,
            name: name.into(),
            data_type: DataType {
                name: ty.into(),
                parameters,
            },
            nullable,
            codecs: vec![],
            historical_default: None,
        };
        let mut fields = vec![
            field(1, "trade_id", "u64", vec![], false),
            field(2, "price", "decimal", vec!["4".into()], true),
            field(3, "event_time", "timestamp", vec!["ns".into()], false),
        ];
        if mutable {
            fields.push(field(4, "revision", "u64", vec![], false));
        }
        let schema = Record {
            name: "Trade".into(),
            version: 1,
            fields,
            key_fields: vec![1],
            sort_key: vec![SortKey {
                field: 1,
                direction: Direction::Ascending,
            }],
            revision_field: mutable.then_some(4),
            schema_hash: vec![],
            contract_hash: vec![],
        };
        let profile = if mutable {
            FileOptions::mutable
        } else {
            FileOptions::append_only
        };
        profile([23; 16], 7, schema)
    }

    /// Describe the requested session before touching a path. Fields are
    /// core version, registry version, profile, operations and functions.
    #[must_use]
    pub fn hello(mutable: bool, read_only: bool) -> Vec<u8> {
        let profile = if mutable { "mutable" } else { "append" };
        let mut operations =
            String::from("hello,scan,get,total,above,next,finish,ids_above,multi_get");
        if !mutable {
            operations.push_str(",stream,resume,cancel");
        }
        if !read_only {
            operations.push_str(",insert,sync,barrier");
            if mutable {
                operations.push_str(",patch");
            }
        }
        format!(
            "{}\n1\n{profile}\n{operations}\ngt,count,sum",
            env!("CARGO_PKG_VERSION")
        )
        .into_bytes()
    }

    /// MPR2 failure code for a reply or an individual lookup slot.
    #[must_use]
    pub const fn status(error: &Error) -> u8 {
        match error {
            Error::InvalidSchema => 1,
            Error::ContractMismatch => 2,
            Error::Unsupported => 3,
            Error::Corrupt => 4,
            Error::Conflict => 5,
            Error::Backpressure => 6,
            Error::OutOfSpace => 7,
            Error::Sealed => 8,
            Error::StaleOwner => 9,
            Error::InvalidSnapshot => 10,
            Error::UnknownOutcome => 11,
            Error::Io(_) => 12,
        }
    }

    /// Create a new partition exclusively or open an existing compatible one.
    ///
    /// # Errors
    /// Rejects incompatible profiles, read-only creation and storage failures.
    pub fn open(path: &Path, mutable: bool, create: bool, read_only: bool) -> Result<Self> {
        let mut options = Self::options(mutable);
        options.storage.read_only = read_only;
        let file = if create {
            Local.create_file(path, &options)?
        } else {
            Local.open_file(path, &options)?
        };
        if file.file_profile()? != options.profile {
            return Err(Error::Unsupported);
        }
        let select = if mutable {
            r#"select = ["trade_id", "price", "event_time", "revision"]"#
        } else {
            r#"select = ["trade_id", "price", "event_time"]"#
        };
        let views = ViewCatalog::from_toml(&file, &format!("{VIEWS}{select}"))?;
        Ok(Self {
            file,
            views,
            read_only,
            cursor: Mutex::default(),
        })
    }

    fn mutable(&self) -> bool {
        self.file.schema().revision_field.is_some()
    }

    fn insert(&self, payload: &[u8]) -> Result<u64> {
        let rows = Columns::decode(payload, self.mutable())?;
        self.file.insert_columns(
            Batch::durable(vec![rows.batch()]),
            &InsertOptions::default(),
        )
    }

    fn patch(&self, mut payload: &[u8]) -> Result<u64> {
        let key = take::<8>(&mut payload)?.to_vec();
        let base = Version {
            revision: u64::from_le_bytes(take(&mut payload)?),
            commit_seq: u64::from_le_bytes(take(&mut payload)?),
            op_index: u32::from_le_bytes(take(&mut payload)?),
        };
        let revision = u64::from_le_bytes(take(&mut payload)?);
        let price = Cell::I128(i128::from_le_bytes(exact(payload)?));
        let patch = Patch {
            base,
            field_mask: vec![2],
            value: self.file.encode_patch(&[2], &[price])?,
        };
        self.file.mutate(Batch::durable(vec![Operation::Patch {
            key,
            revision,
            patch,
        }]))
    }

    fn get(&self, payload: &[u8]) -> Result<Vec<u8>> {
        let key = exact::<8>(payload)?.to_vec();
        let Some(hit) = self.file.get(&self.file.snapshot()?, &key)? else {
            return Ok(vec![]);
        };
        let mut out = Vec::with_capacity(self.hit_size());
        self.encode_hit(&mut out, &hit)?;
        Ok(out)
    }

    fn multi_get(&self, mut payload: &[u8]) -> Result<Vec<u8>> {
        let count = u32::from_le_bytes(take(&mut payload)?);
        if count > MULTI_GET_LIMIT {
            return Err(Error::Backpressure);
        }
        if payload.len() != count as usize * 8 {
            return Err(Error::ContractMismatch);
        }
        let keys: Vec<_> = payload
            .as_chunks::<8>()
            .0
            .iter()
            .map(|key| key.to_vec())
            .collect();
        let slots = self.file.multi_get(&self.file.snapshot()?, &keys)?;
        let mut out = Vec::with_capacity(4 + slots.len() * (1 + self.hit_size()));
        out.extend(count.to_le_bytes());
        for slot in slots {
            match slot {
                Ok(None) => out.push(0),
                Err(error) => out.push(Self::status(&error)),
                Ok(Some(hit)) => {
                    out.push(255);
                    self.encode_hit(&mut out, &hit)?;
                }
            }
        }
        Ok(out)
    }

    fn hit_size(&self) -> usize {
        if self.mutable() { 57 } else { 37 }
    }

    fn encode_hit(&self, out: &mut Vec<u8>, hit: &Versioned<Row>) -> Result<()> {
        let [Cell::U64(id), price, Cell::I64(timestamp), ..] = hit.row.as_slice() else {
            return Err(Error::Corrupt);
        };
        out.extend(1u32.to_le_bytes());
        out.extend(id.to_le_bytes());
        let price = decimal(price)?;
        out.extend(price.unwrap_or_default().to_le_bytes());
        out.extend(timestamp.to_le_bytes());
        if self.mutable() {
            out.extend(hit.version.revision.to_le_bytes());
        }
        out.push(u8::from(price.is_some()));
        if self.mutable() {
            out.extend(hit.version.commit_seq.to_le_bytes());
            out.extend(hit.version.op_index.to_le_bytes());
        }
        Ok(())
    }

    fn total(&self) -> Result<Vec<u8>> {
        let guard = self.file.snapshot()?;
        let rows = self.views.bind("total", &self.file, &guard)?.read(&[])?;
        let [row] = rows.as_slice() else {
            return Err(Error::Corrupt);
        };
        let [Cell::U64(count), sum] = row.as_slice() else {
            return Err(Error::Corrupt);
        };
        let sum = decimal(sum)?;
        let mut out = count.to_le_bytes().to_vec();
        out.push(u8::from(sum.is_some()));
        out.extend(sum.unwrap_or_default().to_le_bytes());
        Ok(out)
    }

    fn page(&self, operation: &str, payload: &[u8]) -> Result<Vec<u8>> {
        let mut session = self.cursor.lock().map_err(|_| Error::InvalidSnapshot)?;
        let cursor = session.legacy()?;
        match operation {
            "finish" => {
                exact::<0>(payload)?;
                *cursor = None;
                return Ok(vec![]);
            }
            "next" => {
                exact::<0>(payload)?;
            }
            _ if cursor.is_some() => return Err(Error::Conflict),
            _ => {
                let guard = self.file.snapshot()?;
                let query = if operation == "scan" {
                    exact::<0>(payload)?;
                    Query::all(self.file.schema())
                } else {
                    let minimum = ViewValue::decimal(i128::from_le_bytes(exact(payload)?), 4);
                    let name = if operation == "above" {
                        "above_price"
                    } else {
                        "ids_above"
                    };
                    self.views
                        .bind(name, &self.file, &guard)?
                        .query(&[minimum])?
                };
                let batches = self.file.scan_batches(&guard, &query, &[])?;
                *cursor = Some(PageCursor::copy(batches)?);
            }
        }
        let current = cursor.as_mut().ok_or(Error::InvalidSnapshot)?;
        let out = current.next()?;
        if current.done() {
            *cursor = None;
        }
        Ok(out)
    }
}

fn take<const N: usize>(input: &mut &[u8]) -> Result<[u8; N]> {
    let (value, rest) = input.split_first_chunk().ok_or(Error::ContractMismatch)?;
    *input = rest;
    Ok(*value)
}

fn exact<const N: usize>(input: &[u8]) -> Result<[u8; N]> {
    input.try_into().map_err(|_| Error::ContractMismatch)
}

fn decimal(cell: &Cell) -> Result<Option<i128>> {
    match cell {
        Cell::Null => Ok(None),
        Cell::I128(price) => Ok(Some(*price)),
        _ => Err(Error::Corrupt),
    }
}

impl Bridge for TradeBridge {
    fn invoke(&self, request: Request) -> Result<Response> {
        let input = request.payload.as_slice();
        let payload = match request.operation.as_str() {
            "scan" | "above" | "ids_above" | "next" | "finish" => {
                self.page(&request.operation, input)?
            }
            "stream" | "resume" | "cancel" if !self.mutable() => self
                .cursor
                .lock()
                .map_err(|_| Error::InvalidSnapshot)?
                .invoke(&self.file, &request.operation, input)?,
            "get" => self.get(input)?,
            "multi_get" => self.multi_get(input)?,
            "total" => {
                exact::<0>(input)?;
                self.total()?
            }
            _ if self.read_only => return Err(Error::Unsupported),
            "insert" => self.insert(input)?.to_le_bytes().to_vec(),
            "patch" if self.mutable() => self.patch(input)?.to_le_bytes().to_vec(),
            "sync" | "barrier" => {
                let progress = if request.operation == "sync" {
                    exact::<0>(input)?;
                    self.file.force_sync()?
                } else {
                    self.file.barrier(u64::from_le_bytes(exact(input)?))?
                };
                progress
                    .durable_through
                    .unwrap_or_default()
                    .to_le_bytes()
                    .to_vec()
            }
            _ => return Err(Error::Unsupported),
        };
        Ok(Response { payload })
    }
}
