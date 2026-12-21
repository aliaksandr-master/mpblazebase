//! A locked directory, an immutable layout and one durable segment head per shard.
use crate::{Error, Layout, Result, Routing, storage::Shard};
use std::{
    fs::{self, File},
    io::{Read, Write},
    path::{Path, PathBuf},
};

const MAGIC: &[u8; 8] = b"MPVEC001";

pub(crate) struct Catalog {
    pub layout: Layout,
    pub root: PathBuf,
    _owner: File,
}

impl Catalog {
    pub fn open(path: &Path, requested: Option<Layout>) -> Result<(Self, Vec<Shard>)> {
        let requested = requested.map(Layout::validate).transpose()?;
        if !path.try_exists()? {
            fs::create_dir(path)?;
        }
        let root = path.canonicalize()?;
        let owner = File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .open(root.join("vector.lock"))?;
        owner.try_lock().map_err(std::io::Error::from)?;
        let manifest = root.join("manifest");
        let pending = root.join("creating");
        let creating = !manifest.try_exists()?;
        let (id, layout) = if !creating {
            Self::read(&manifest)?
        } else if pending.try_exists()? {
            Self::read(&pending)?
        } else {
            // Never adopt a nonempty directory after a lost manifest.
            for entry in fs::read_dir(&root)? {
                let name = entry?.file_name();
                if name != "vector.lock" && name != "creating.next" {
                    return Err(Error::Corrupt);
                }
            }
            let mut id = [0; 16];
            getrandom::fill(&mut id).map_err(|_| Error::Generator)?;
            let layout = requested.unwrap_or_default();
            let route = match layout.routing {
                Routing::Hash => 0,
                Routing::FirstByte => 255,
                Routing::Prefix(n) => n,
            };
            let mut body = MAGIC.to_vec();
            body.extend(id);
            body.extend([layout.shards, route]);
            body.extend(layout.segment_bytes.to_le_bytes());
            publish(&pending, &body)?;
            (id, layout)
        };
        if requested.is_some_and(|expected| expected != layout) {
            return Err(Error::LayoutMismatch);
        }
        let catalog = Self {
            layout,
            root,
            _owner: owner,
        };
        let mut shards = Vec::new();
        for slot in 0..layout.shards {
            let path = catalog.root.join(format!("shard-{slot:02}"));
            if creating && !path.try_exists()? {
                fs::create_dir(&path)?;
            }
            let location = Location { path, id, slot };
            shards.push(Shard::open(location, layout, creating)?);
        }
        if creating {
            sync(&catalog.root)?;
            fs::rename(pending, manifest)?;
        }
        sync(&catalog.root)?;
        sync(catalog.root.parent().ok_or(Error::Config)?)?;
        Ok((catalog, shards))
    }

    fn read(path: &Path) -> Result<([u8; 16], Layout)> {
        let bytes = checked::<34>(path)?;
        if &bytes[..8] != MAGIC {
            return Err(Error::Corrupt);
        }
        let routing = match bytes[25] {
            0 => Routing::Hash,
            255 => Routing::FirstByte,
            n => Routing::Prefix(n),
        };
        let layout = Layout {
            shards: bytes[24],
            routing,
            segment_bytes: u64::from_le_bytes(bytes[26..].try_into().map_err(|_| Error::Corrupt)?),
        };
        Ok((
            bytes[8..24].try_into().map_err(|_| Error::Corrupt)?,
            layout.validate()?,
        ))
    }
}

pub(crate) struct Location {
    pub path: PathBuf,
    pub id: [u8; 16],
    pub slot: u8,
}

impl Location {
    pub fn current(&self, creating: bool) -> Result<Option<u32>> {
        let path = self.path.join("head");
        if creating && !path.try_exists()? {
            return Ok(None);
        }
        let bytes = checked::<21>(&path)?;
        if bytes[..16] != self.id || bytes[16] != self.slot {
            return Err(Error::Corrupt);
        }
        Ok(Some(u32::from_le_bytes(
            bytes[17..].try_into().map_err(|_| Error::Corrupt)?,
        )))
    }

    pub fn advance(&self, segment: u32) -> Result<()> {
        let mut body = self.id.to_vec();
        body.push(self.slot);
        body.extend(segment.to_le_bytes());
        sync(&self.path)?;
        publish(&self.path.join("head"), &body)
    }
}

fn sync(dir: &Path) -> Result<()> {
    File::open(dir)?.sync_all()?;
    Ok(())
}

fn checked<const N: usize>(path: &Path) -> Result<[u8; N]> {
    let mut file = File::open(path)?;
    let mut bytes = [0; N];
    let mut digest = [0; 32];
    file.read_exact(&mut bytes)?;
    file.read_exact(&mut digest)?;
    if file.read(&mut [0])? != 0 || blake3::hash(&bytes).as_bytes() != &digest {
        return Err(Error::Corrupt);
    }
    Ok(bytes)
}

fn publish(path: &Path, bytes: &[u8]) -> Result<()> {
    let stage = path.with_extension("next");
    let mut file = File::create(&stage)?;
    file.write_all(bytes)?;
    file.write_all(blake3::hash(bytes).as_bytes())?;
    file.sync_all()?;
    fs::rename(stage, path)?;
    sync(path.parent().ok_or(Error::Config)?)
}
