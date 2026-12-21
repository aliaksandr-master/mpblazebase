use crate::{Error, Result};
use std::{
    fs::{self, File},
    io::{Read, Write},
    path::Path,
};
pub(crate) fn sync(dir: &Path) -> Result<()> {
    File::open(dir)?.sync_all()?;
    Ok(())
}

pub(crate) fn checked<const N: usize>(path: &Path) -> Result<[u8; N]> {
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

pub(crate) fn publish(path: &Path, bytes: &[u8]) -> Result<()> {
    let stage = path.with_extension("next");
    if stage.try_exists()? {
        fs::remove_file(&stage)?;
    }
    let mut file = File::create_new(&stage)?;
    file.write_all(bytes)?;
    file.write_all(blake3::hash(bytes).as_bytes())?;
    file.sync_all()?;
    fs::rename(stage, path)?;
    sync(path.parent().ok_or(Error::ContractMismatch)?)
}

/// Fold the active committed prefix into the chain of preceding segments.
pub(crate) fn extend(prior: [u8; 32], part: &crate::engine::Partition) -> Result<[u8; 32]> {
    use crate::concurrency::Snapshots;
    let mut hash = blake3::Hasher::new();
    hash.update(&prior);
    hash.update(&part.snapshot()?.digest());
    Ok(*hash.finalize().as_bytes())
}
