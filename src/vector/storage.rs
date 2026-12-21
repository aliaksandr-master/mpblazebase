//! The metadata partition is the commit log. A durable vector alone is invisible.
use super::{
    Error, Key, Layout, Result, catalog::Location, index::Index, validate_json, validate_vector,
};
use crate::{
    accelerators::{FileFactory, FileOptions},
    concurrency::Snapshots,
    engine::{Cell, Local, Partition, Row},
    query::{Query, Reader},
    schema::{DataType, Direction, Field, Record, SortKey},
    write::{Batch, Writer},
};
use std::fs;

pub(crate) struct Change<'a> {
    pub key: Key,
    // Only a tombstone uses an empty vector and empty JSON text.
    pub vector: &'a [f32],
    pub json: &'a str,
}

fn charge(vector_bytes: usize, json_bytes: usize) -> u64 {
    128 + vector_bytes as u64 + json_bytes as u64
}

pub(crate) fn budget(changes: &[Change<'_>]) -> Result<u64> {
    let bytes = changes.iter().fold(0_u64, |sum, c| {
        sum.saturating_add(charge(size_of_val(c.vector), c.json.len()))
    });
    if changes.len() > 100_000 || bytes > 32 * 1024 * 1024 {
        return Err(Error::TooLarge);
    }
    Ok(bytes)
}

pub(crate) struct Shard {
    pub index: Index,
    pub failed: bool,
    location: Location,
    pair: Pair,
    last: u64,
    target: u64,
    history: [u8; 32],
}

struct Pair {
    number: u32,
    bytes: u64,
    vectors: Partition,
    metadata: Partition,
}

impl Shard {
    pub(super) fn digest(&self) -> Result<[u8; 32]> {
        Ok(crate::manifest::extend(self.history, &self.pair.metadata)?)
    }
    pub fn open(location: Location, layout: Layout, creating: bool) -> Result<Self> {
        let mut index = Index::default();
        let mut last = 0;
        let mut history = [0; 32];
        let pair = if let Some(head) = location.current(creating)? {
            let mut number = 0;
            loop {
                let mut pair = Pair::open(&location, number, false)?;
                pair.replay(&location, layout, &mut last, &mut index)?;
                if number == head {
                    break pair;
                }
                history = crate::manifest::extend(history, &pair.metadata)?;
                number += 1;
            }
        } else {
            Pair::open(&location, 0, true)?
        };
        Ok(Self {
            index,
            failed: false,
            location,
            pair,
            last,
            target: layout.segment_bytes,
            history,
        })
    }

    pub fn segment(&self) -> u32 {
        self.pair.number
    }

    pub fn write(&mut self, changes: &[Change<'_>]) -> Result<()> {
        if self.failed {
            return Err(Error::Reopen);
        }
        let bytes = budget(changes)?;
        // An I/O error can leave either durable root ahead of the live view.
        self.failed = true;
        if self.pair.bytes != 0 && self.pair.bytes.saturating_add(bytes) > self.target {
            self.rotate()?;
        }
        let result = self.pair.append(changes, &mut self.last);
        if matches!(result, Err(Error::Storage(crate::Error::Backpressure))) && self.pair.bytes != 0
        {
            self.rotate()?;
            self.pair.append(changes, &mut self.last)?;
        } else {
            result?;
        }
        self.pair.bytes += bytes;
        for change in changes {
            if change.vector.is_empty() {
                self.index.remove(change.key);
            } else {
                self.index
                    .put(change.key, change.vector, change.json.to_owned());
            }
        }
        self.failed = false;
        Ok(())
    }

    fn rotate(&mut self) -> Result<()> {
        let next = self.pair.number.checked_add(1).ok_or(Error::TooLarge)?;
        self.history = self.digest()?;
        self.pair = Pair::open(&self.location, next, true)?;
        Ok(())
    }
}

fn options(location: &Location, number: u32, metadata: bool) -> FileOptions {
    let field = |id, name: &str, ty: &str| Field {
        id,
        name: name.into(),
        data_type: DataType {
            name: ty.into(),
            parameters: Vec::new(),
        },
        nullable: false,
        codecs: Vec::new(),
        historical_default: None,
    };
    let mut fields = vec![field(1, "serial", "u64"), field(2, "key", "binary")];
    let name = if metadata {
        fields.extend([field(3, "json", "utf8"), field(4, "digest", "binary")]);
        "VectorMetadata"
    } else {
        fields.push(field(3, "vector", "binary"));
        "DenseVector"
    };
    let partition =
        (u64::from(number) << 8) | (u64::from(location.slot) << 1) | u64::from(metadata);
    FileOptions::append_only(
        location.id,
        partition,
        Record {
            name: name.into(),
            version: 1,
            fields,
            key_fields: vec![1],
            sort_key: vec![SortKey {
                field: 1,
                direction: Direction::Ascending,
            }],
            revision_field: None,
            schema_hash: Vec::new(),
            contract_hash: Vec::new(),
        },
    )
}

impl Pair {
    fn open(location: &Location, number: u32, create: bool) -> Result<Self> {
        let open = |name: &str, metadata| -> Result<Partition> {
            let settings = options(location, number, metadata);
            let path = location.path.join(format!("{number:08x}-{name}.mpart"));
            if !create {
                return Ok(Local.open_file(&path, &settings)?);
            }
            // Only unpublished segment numbers can enter this branch. Retrying
            // interrupted creation may replace a previously staged empty file.
            let stage = path.with_extension("next");
            if stage.try_exists()? {
                fs::remove_file(&stage)?;
            }
            let file = Local.create_file(&stage, &settings)?;
            fs::rename(stage, path)?;
            Ok(file)
        };
        let pair = Self {
            number,
            bytes: 0,
            vectors: open("vectors", false)?,
            metadata: open("metadata", true)?,
        };
        if create {
            location.advance(number)?;
        }
        Ok(pair)
    }

    fn append(&self, changes: &[Change<'_>], last: &mut u64) -> Result<()> {
        let mut vectors = Vec::with_capacity(changes.len());
        let mut metadata = Vec::with_capacity(changes.len());
        for c in changes {
            *last = last.checked_add(1).ok_or(Error::TooLarge)?;
            let bytes: Vec<_> = c.vector.iter().flat_map(|x| x.to_le_bytes()).collect();
            let digest = blake3::hash(&bytes);
            let key = Cell::Binary(c.key.as_bytes().to_vec());
            vectors.push(vec![Cell::U64(*last), key.clone(), Cell::Binary(bytes)]);
            metadata.push(vec![
                Cell::U64(*last),
                key,
                Cell::Utf8(c.json.to_owned()),
                Cell::Binary(digest.as_bytes().to_vec()),
            ]);
        }
        self.vectors.accept(Batch::durable(vectors))?;
        self.metadata.accept(Batch::durable(metadata))?;
        Ok(())
    }

    fn replay(
        &mut self,
        location: &Location,
        layout: Layout,
        last: &mut u64,
        index: &mut Index,
    ) -> Result<()> {
        let vectors = self.vectors.snapshot()?;
        let metadata = self.metadata.snapshot()?;
        let query = |metadata| Query::all(&options(location, self.number, metadata).schema);
        let mut commits = self.metadata.read(&metadata, &query(true))?;
        let mut commit = commits.next().transpose()?;
        for row in self.vectors.read(&vectors, &query(false))? {
            let row = row?;
            let [Cell::U64(serial), Cell::Binary(raw), Cell::Binary(bytes)] = row.as_slice() else {
                return Err(Error::Corrupt);
            };
            let key = Key::new(raw)?;
            if *serial <= *last || layout.slot(key) != usize::from(location.slot) {
                return Err(Error::Corrupt);
            }
            *last = *serial;
            let json = committed(commit.as_ref(), *serial, raw, bytes)?;
            self.bytes += charge(bytes.len(), json.map_or(0, str::len));
            if let Some(json) = json {
                apply(index, key, bytes, json)?;
                commit = commits.next().transpose()?;
            }
        }
        if commit.is_some() {
            return Err(Error::Corrupt);
        }
        Ok(())
    }
}

fn committed<'a>(
    row: Option<&'a Row>,
    serial: u64,
    key: &[u8],
    bytes: &[u8],
) -> Result<Option<&'a str>> {
    let Some(row) = row else {
        return Ok(None);
    };
    let [
        Cell::U64(id),
        Cell::Binary(raw),
        Cell::Utf8(json),
        Cell::Binary(digest),
    ] = row.as_slice()
    else {
        return Err(Error::Corrupt);
    };
    if *id > serial {
        return Ok(None);
    }
    if *id != serial || raw != key || digest.as_slice() != blake3::hash(bytes).as_bytes() {
        return Err(Error::Corrupt);
    }
    Ok(Some(json))
}

fn apply(index: &mut Index, key: Key, bytes: &[u8], json: &str) -> Result<()> {
    if bytes.is_empty() && json.is_empty() {
        index.remove(key);
        return Ok(());
    }
    let (words, tail) = bytes.as_chunks::<4>();
    if !tail.is_empty() {
        return Err(Error::Corrupt);
    }
    let vector: Vec<_> = words.iter().copied().map(f32::from_le_bytes).collect();
    validate_vector(&vector)?;
    validate_json(json)?;
    index.put(key, &vector, json.to_owned());
    Ok(())
}

#[cfg(test)]
#[path = "storage.tests.rs"]
mod tests;
