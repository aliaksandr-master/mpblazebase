use super::{Catalog, Codec, Error, Payload, Record, Result};
use crate::{
    concurrency::{Snapshot, Snapshots},
    doc::{Collection, Type, Value},
    engine::{Cell, Partition},
    kv::Store,
    query::{Query, Reader},
    timeseries::Series,
    vector::Database,
};

fn stamp(store: &Store) -> Result<[u8; 32]> {
    let mut h = blake3::Hasher::new();
    h.update(&store.identity());
    h.update(&store.revision().to_le_bytes());
    h.update(&store.digest()?);
    Ok(*h.finalize().as_bytes())
}

impl<'a> Catalog<'a> {
    /// Bind primary keys from KV, a document collection or a text index.
    ///
    /// # Errors
    /// Rejects invalid or repeated names. The scan validates key encodings.
    pub fn keyed(&mut self, name: &str, store: &'a Store, codec: Codec) -> Result<()> {
        if codec != Codec::Binary {
            for (key, _) in store.iter() {
                codec.check(key)?;
            }
        }
        self.register(name, codec, store.contract(), stamp(store)?, move |emit| {
            for (key, _) in store.iter() {
                emit(Record {
                    key: Some(key.to_vec()),
                    payload: Payload::Lookup(key.to_vec()),
                })?;
            }
            Ok(())
        })?;
        self.sources
            .get_mut(name)
            .ok_or(Error::InvalidSchema)?
            .index = Some(Box::new(|key| Ok(store.get(key).is_some())));
        Ok(())
    }

    /// Bind a typed document field, preserving missing and null as SQL null.
    ///
    /// # Errors
    /// Rejects unsupported types, unknown paths and invalid aliases.
    pub fn documents(&mut self, name: &str, docs: &'a Collection, path: &str) -> Result<()> {
        let codec = match docs.schema().field_type(path)? {
            Type::String => Codec::Utf8,
            Type::U64 => Codec::U64,
            Type::I64 => Codec::I64,
            _ => return Err(Error::Unsupported),
        };
        let mut h = blake3::Hasher::new();
        h.update(&docs.store().contract());
        h.update(path.as_bytes());
        let path = path.to_owned();
        self.register(
            name,
            codec,
            *h.finalize().as_bytes(),
            stamp(docs.store())?,
            move |emit| {
                for (primary, _) in docs.store().iter() {
                    let key = match docs.project(primary, &path)? {
                        None | Some(Value::Null) => None,
                        Some(v) => Some(match codec {
                            Codec::Utf8 => v.as_str().ok_or(Error::Corrupt)?.as_bytes().to_vec(),
                            Codec::U64 => v.as_u64().ok_or(Error::Corrupt)?.to_be_bytes().to_vec(),
                            Codec::I64 => v.as_i64().ok_or(Error::Corrupt)?.to_be_bytes().to_vec(),
                            Codec::Binary => return Err(Error::Unsupported),
                        }),
                    };
                    emit(Record {
                        key,
                        payload: Payload::Lookup(primary.to_vec()),
                    })?;
                }
                Ok(())
            },
        )
    }

    /// Bind all ticks by instrument.
    ///
    /// # Errors
    /// Rejects invalid or repeated aliases.
    pub fn series(&mut self, name: &str, series: &'a Series) -> Result<()> {
        self.register(
            name,
            Codec::U64,
            series.store().contract(),
            stamp(series.store())?,
            move |emit| {
                for tick in series.iter() {
                    emit(Record {
                        key: Some(tick.instrument_id.to_be_bytes().to_vec()),
                        payload: Payload::Tick(tick),
                    })?;
                }
                Ok(())
            },
        )
    }

    /// Bind vector primary keys without loading payloads into the join.
    ///
    /// # Errors
    /// Rejects invalid aliases and unavailable vector owners.
    pub fn vectors(&mut self, name: &str, db: &'a Database, codec: Codec) -> Result<()> {
        let (contract, coverage) = db.stamps().map_err(|_| Error::UnknownOutcome)?;
        self.register(name, codec, contract, coverage, move |emit| {
            for key in db.keys().map_err(|_| Error::UnknownOutcome)? {
                emit(Record {
                    key: Some(key.as_bytes().to_vec()),
                    payload: Payload::Lookup(key.as_bytes().to_vec()),
                })?;
            }
            Ok(())
        })?;
        self.sources
            .get_mut(name)
            .ok_or(Error::InvalidSchema)?
            .ordered_keys = true;
        Ok(())
    }

    /// Pin a columnar partition. Use a field ID, independent of column order.
    ///
    /// # Errors
    /// Rejects unsupported keys, missing fields, snapshot errors or invalid aliases.
    pub fn analyst(&mut self, name: &str, file: &'a Partition, field: u32) -> Result<()> {
        let schema = file.schema();
        let pos = schema
            .fields
            .iter()
            .position(|f| f.id == field)
            .ok_or(Error::InvalidSchema)?;
        let codec = match schema.fields[pos].data_type.name.as_str() {
            "u64" => Codec::U64,
            "i64" => Codec::I64,
            "binary" => Codec::Binary,
            "utf8" => Codec::Utf8,
            _ => return Err(Error::Unsupported),
        };
        let pin = file.snapshot()?;
        let mut h = blake3::Hasher::new();
        h.update(&schema.schema_hash);
        h.update(&schema.contract_hash);
        h.update(&field.to_le_bytes());
        let contract = *h.finalize().as_bytes();
        h.update(&file.table_identity());
        h.update(&pin.digest());
        for v in [pin.partition(), pin.generation(), pin.visible_through()] {
            h.update(&v.to_le_bytes());
        }
        self.register(
            name,
            codec,
            contract,
            *h.finalize().as_bytes(),
            move |emit| {
                for row in file.read(&pin, &Query::all(schema))? {
                    let row = row?;
                    let key = match &row[pos] {
                        Cell::Null => None,
                        Cell::U64(v) => Some(v.to_be_bytes().to_vec()),
                        Cell::I64(v) => Some(v.to_be_bytes().to_vec()),
                        Cell::Binary(v) => Some(v.clone()),
                        Cell::Utf8(v) => Some(v.as_bytes().to_vec()),
                        _ => return Err(Error::Corrupt),
                    };
                    emit(Record {
                        key,
                        payload: Payload::Analyst(row),
                    })?;
                }
                Ok(())
            },
        )
    }
}

mod sealed {
    pub trait Keyed {}
    impl Keyed for super::Store {}
    impl Keyed for super::Collection {}
    impl Keyed for crate::fulltext::Index {}
}

/// Shard types with a primary key equal to the route key.
pub trait Keyed: sealed::Keyed {
    fn data(&self) -> &Store;
}

impl Keyed for Store {
    fn data(&self) -> &Store {
        self
    }
}
impl Keyed for Collection {
    fn data(&self) -> &Store {
        self.store()
    }
}
impl Keyed for crate::fulltext::Index {
    fn data(&self) -> &Store {
        self.store()
    }
}

impl<'a> Catalog<'a> {
    /// Bind sharded KV, document or text primary keys. Probes visit one slot per key.
    ///
    /// # Errors
    /// Rejects invalid aliases, empty shard lists and mismatched key domains.
    pub fn sharded<T: Keyed>(
        &mut self,
        name: &str,
        db: &'a crate::routing::Sharded<T>,
        codec: Codec,
    ) -> Result<()> {
        let mut h = blake3::Hasher::new();
        let mut coverage = blake3::Hasher::new();
        for shard in db.shards() {
            let data = shard.data();
            if codec != Codec::Binary {
                for (k, _) in data.iter() {
                    codec.check(k)?;
                }
            }
            h.update(&data.contract());
            coverage.update(&stamp(data)?);
        }
        self.register(
            name,
            codec,
            *h.finalize().as_bytes(),
            *coverage.finalize().as_bytes(),
            move |emit| {
                for shard in db.shards() {
                    for (key, _) in shard.data().iter() {
                        emit(Record {
                            key: Some(key.to_vec()),
                            payload: Payload::Lookup(key.to_vec()),
                        })?;
                    }
                }
                Ok(())
            },
        )?;
        let source = self.sources.get_mut(name).ok_or(Error::InvalidSchema)?;
        source.ordered_keys = true;
        source.index = Some(Box::new(move |key| {
            if key.is_empty() || key.len() > usize::from(u16::MAX) {
                return Ok(false);
            }
            Ok(db.shard(key)?.data().get(key).is_some())
        }));
        Ok(())
    }
}
