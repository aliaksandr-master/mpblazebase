use super::{Change, LIMIT, Snapshot};
use crate::{
    Error, Result,
    accelerators::{FileFactory, FileOptions},
    concurrency::Snapshots,
    engine::{Cell, Local, Partition},
    manifest::{checked, publish, sync},
    query::{Query, Reader},
    schema::{DataType, Direction, Field, Record, SortKey},
    write::{Batch, Writer},
};
use std::{
    fs::{self, File},
    path::{Path, PathBuf},
};

pub(super) const SEGMENT: usize = 64 * 1024 * 1024;

pub(super) struct Directory {
    root: PathBuf,
    _owner: File,
    head: Head,
}

#[derive(Clone, Copy)]
struct Head {
    id: [u8; 16],
    binding: [u8; 32],
    first: u64,
    last: u64,
    base: u64,
}

impl Head {
    fn read(path: &Path, binding: [u8; 32]) -> Result<Self> {
        let bytes = checked::<80>(path)?;
        if &bytes[..8] != b"MPKEY001" || bytes[24..56] != binding {
            return Err(Error::ContractMismatch);
        }
        let number = |i: usize| -> Result<u64> {
            Ok(u64::from_le_bytes(
                bytes[i..i + 8].try_into().map_err(|_| Error::Corrupt)?,
            ))
        };
        let head = Self {
            id: bytes[8..24].try_into().map_err(|_| Error::Corrupt)?,
            binding,
            first: number(56)?,
            last: number(64)?,
            base: number(72)?,
        };
        if head.first > head.last {
            return Err(Error::Corrupt);
        }
        Ok(head)
    }
    fn save(self, path: &Path) -> Result<()> {
        let mut bytes = b"MPKEY001".to_vec();
        bytes.extend(self.id);
        bytes.extend(self.binding);
        for n in [self.first, self.last, self.base] {
            bytes.extend(n.to_le_bytes());
        }
        publish(path, &bytes)
    }
}

impl Directory {
    pub(super) fn open(
        path: &Path,
        descriptor: &[u8],
    ) -> Result<(Self, Partition, Snapshot, usize)> {
        if !path.try_exists()? {
            fs::create_dir(path)?;
        }
        let root = path.canonicalize()?;
        let owner = File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .open(root.join("kv.lock"))?;
        owner.try_lock().map_err(std::io::Error::from)?;
        let head_path = root.join("HEAD");
        let pending = root.join("creating.kv");
        let binding = *blake3::hash(descriptor).as_bytes();
        let creating = !head_path.try_exists()?;
        let head = if !creating {
            Head::read(&head_path, binding)?
        } else if pending.try_exists()? {
            Head::read(&pending, binding)?
        } else {
            for entry in fs::read_dir(&root)? {
                let name = entry?.file_name();
                if name != "kv.lock" && name != "creating.next" {
                    return Err(Error::Corrupt);
                }
            }
            let mut id = [0; 16];
            getrandom::fill(&mut id).map_err(|_| Error::Unsupported)?;
            let h = Head {
                id,
                binding,
                first: 0,
                last: 0,
                base: 0,
            };
            h.save(&pending)?;
            h
        };

        let dir = Self {
            root,
            _owner: owner,
            head,
        };
        if creating {
            drop(dir.create(0)?);
            sync(&dir.root)?;
            fs::rename(pending, head_path)?;
        }
        sync(&dir.root)?;
        sync(dir.root.parent().ok_or(Error::ContractMismatch)?)?;
        let (active, view, used) = dir.recover(head)?;
        Ok((dir, active, view, used))
    }

    fn path(&self, n: u64) -> PathBuf {
        self.root.join(format!("{n:016x}.mpart"))
    }

    fn create(&self, n: u64) -> Result<Partition> {
        let path = self.path(n);
        let stage = path.with_extension("next");
        if stage.try_exists()? {
            fs::remove_file(&stage)?;
        }
        let part = Local.create_file(&stage, &options(self.head.id, n))?;
        fs::rename(stage, path)?;
        Ok(part)
    }

    fn recover(&self, head: Head) -> Result<(Partition, Snapshot, usize)> {
        let mut view = Snapshot {
            revision: head.base,
            ..Snapshot::default()
        };
        for n in head.first..=head.last {
            let schema = options(head.id, n);
            let part = Local.open_file(&self.path(n), &schema)?;
            let mut used = 0usize;
            for row in part.read(&part.snapshot()?, &Query::all(&schema.schema))? {
                let row = row?;
                let [
                    Cell::U64(rev),
                    Cell::Binary(key),
                    Cell::Bool(present),
                    Cell::Binary(value),
                ] = row.as_slice()
                else {
                    return Err(Error::Corrupt);
                };
                if *rev == 0
                    || *rev < view.revision
                    || *rev > view.revision.saturating_add(1)
                    || key.is_empty()
                    || (!present && !value.is_empty())
                {
                    return Err(Error::Corrupt);
                }
                let change = if *present {
                    Change::Put(key, value)
                } else {
                    Change::Delete(key)
                };
                used = used.saturating_add(change.charge());
                view.apply(change);
                view.revision = *rev;
            }
            if n == head.last {
                return Ok((part, view, used));
            }
            view.history = crate::manifest::extend(view.history, &part)?;
        }
        Err(Error::Corrupt)
    }

    fn advance(&mut self, head: Head) -> Result<()> {
        sync(&self.root)?;
        head.save(&self.root.join("HEAD"))?;
        self.head = head;
        Ok(())
    }

    pub(super) fn rotate(&mut self) -> Result<Partition> {
        let last = self.head.last.checked_add(1).ok_or(Error::OutOfSpace)?;
        let next = self.create(last)?;
        self.advance(Head { last, ..self.head })?;
        Ok(next)
    }

    pub(super) fn checkpoint(
        &mut self,
        view: &Snapshot,
        row_limit: usize,
    ) -> Result<(Partition, usize, [u8; 32])> {
        let first = self.head.last.checked_add(1).ok_or(Error::OutOfSpace)?;
        let mut head = Head {
            first,
            last: first,
            base: view.revision,
            ..self.head
        };
        let mut part = self.create(first)?;
        let mut chunk = Vec::new();
        let mut bytes = 0;
        for (k, v) in view.iter() {
            let change = Change::Put(k, v);
            if bytes + change.charge() > LIMIT || chunk.len() == row_limit {
                append(&part, &chunk, view.revision)?;
                head.last = head.last.checked_add(1).ok_or(Error::OutOfSpace)?;
                part = self.create(head.last)?;
                chunk.clear();
                bytes = 0;
            }
            bytes += change.charge();
            chunk.push(change);
        }
        if !chunk.is_empty() {
            append(&part, &chunk, view.revision)?;
        }
        drop(part);
        let (active, copy, used) = self.recover(head)?;
        if copy.data != view.data || copy.revision != view.revision {
            return Err(Error::Corrupt);
        }
        self.advance(head)?;
        Ok((active, used, copy.history))
    }
}

fn options(id: [u8; 16], part: u64) -> FileOptions {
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
    FileOptions::append_only(
        id,
        part,
        Record {
            name: "KeyLog".into(),
            version: 1,
            fields: vec![
                field(1, "revision", "u64"),
                field(2, "key", "binary"),
                field(3, "present", "bool"),
                field(4, "value", "binary"),
            ],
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

pub(super) fn append(part: &Partition, changes: &[Change<'_>], revision: u64) -> Result<()> {
    let rows = changes
        .iter()
        .map(|c| {
            vec![
                Cell::U64(revision),
                Cell::Binary(c.key().to_vec()),
                Cell::Bool(c.value().is_some()),
                Cell::Binary(c.value().unwrap_or_default().to_vec()),
            ]
        })
        .collect();
    part.accept(Batch::durable(rows))?;
    Ok(())
}

impl Directory {
    pub(super) const fn contract(&self) -> [u8; 32] {
        self.head.binding
    }
    pub(super) const fn identity(&self) -> [u8; 16] {
        self.head.id
    }
}
