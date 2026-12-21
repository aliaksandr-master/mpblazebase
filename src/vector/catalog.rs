//! A locked directory, an immutable layout and one durable segment head per shard.
use super::{Error, Layout, Result, Routing, storage::Shard};
use std::{
    fs::{self, File},
    path::{Path, PathBuf},
};

const MAGIC: &[u8; 8] = b"MPVEC001";

pub(crate) struct Catalog {
    pub id: [u8; 16],
    pub layout: Layout,
    pub root: PathBuf,
    _owner: File,
}

impl Catalog {
    pub fn open(
        path: &Path,
        requested: Option<Layout>,
        space: Option<[u8; 32]>,
        roots: &[PathBuf],
    ) -> Result<(Self, Vec<Shard>)> {
        let requested = requested.map(Layout::validate).transpose()?;
        let (roots, space) = placement(requested.unwrap_or_default(), roots, space)?;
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
            Self::read(&manifest, space)?
        } else if pending.try_exists()? {
            Self::read(&pending, space)?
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
            if let Some(tag) = space {
                body.extend(tag);
            }
            publish(&pending, &body)?;
            (id, layout)
        };
        if requested.is_some_and(|expected| expected != layout) {
            return Err(Error::LayoutMismatch);
        }
        let bound = root.join("BOUND");
        let provision = creating && !bound.try_exists()?;
        if bound.try_exists()? && checked::<16>(&bound)? != id {
            return Err(Error::Corrupt);
        }
        if !creating && !roots.is_empty() && !bound.try_exists()? {
            return Err(Error::Corrupt);
        }
        let catalog = Self {
            id,
            layout,
            root,
            _owner: owner,
        };
        let mut shards = Vec::new();
        for slot in 0..layout.shards {
            let path = if let Some(root) = roots.get(usize::from(slot)) {
                root.join(format!("mpv-{}-{slot:02}", blake3::hash(&id).to_hex()))
            } else {
                catalog.root.join(format!("shard-{slot:02}"))
            };
            if provision && !path.try_exists()? {
                fs::create_dir(&path)?;
            }
            if !path.symlink_metadata()?.is_dir() {
                return Err(Error::Corrupt);
            }
            if creating {
                sync(path.parent().ok_or(Error::Config)?)?;
            }
            let location = Location { path, id, slot };
            shards.push(Shard::open(location, layout, provision)?);
        }
        if creating {
            sync(&catalog.root)?;
            if provision {
                publish(&bound, &id)?;
            }
            fs::rename(pending, manifest)?;
        }
        sync(&catalog.root)?;
        sync(catalog.root.parent().ok_or(Error::Config)?)?;
        Ok((catalog, shards))
    }

    fn read(path: &Path, space: Option<[u8; 32]>) -> Result<([u8; 16], Layout)> {
        let bytes = if let Some(tag) = space {
            let extended = checked::<66>(path)?;
            if extended[34..] != tag {
                return Err(Error::LayoutMismatch);
            }
            extended[..34].try_into().map_err(|_| Error::Corrupt)?
        } else {
            checked::<34>(path)?
        };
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
        Ok(publish(&self.path.join("head"), &body)?)
    }
}

use crate::manifest::{checked, publish, sync};

fn placement(
    layout: Layout,
    roots: &[PathBuf],
    space: Option<[u8; 32]>,
) -> Result<(Vec<PathBuf>, Option<[u8; 32]>)> {
    if roots.is_empty() {
        return Ok((Vec::new(), space));
    }
    if roots.len() != usize::from(layout.shards) {
        return Err(Error::Config);
    }
    let mut tag = blake3::Hasher::new();
    tag.update(b"mpblaze/vector/roots/v1");
    tag.update(&[u8::from(space.is_some())]);
    if let Some(binding) = space {
        tag.update(&binding);
    }
    let mut paths = Vec::new();
    for root in roots {
        let path = root.canonicalize()?;
        if !path.is_dir() {
            return Err(Error::Config);
        }
        let bytes = path.as_os_str().as_encoded_bytes();
        tag.update(&(bytes.len() as u64).to_le_bytes());
        tag.update(bytes);
        paths.push(path);
    }
    Ok((paths, Some(*tag.finalize().as_bytes())))
}
