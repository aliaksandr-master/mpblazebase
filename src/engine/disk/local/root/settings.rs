use std::{
    fs::{File, TryLockError},
    io::{self, Read},
    os::unix::fs::MetadataExt,
    path::Path,
};

use rustix::fs::{Mode, OFlags, openat};

use super::{Publication, TableRoot, descriptor, directory_flags, require_local, stage};
use crate::{Error, Result, config::MAX_CONFIG_BYTES as LIMIT, storage::File as _};

mod evolution;

const NAME: &str = "mpblaze.toml";

impl TableRoot {
    pub(in crate::engine) fn read_config(&self) -> Result<String> {
        self.read_document(Path::new(NAME))
    }

    pub(in crate::engine) fn read_document(&self, name: &Path) -> Result<String> {
        let file = descriptor(self.directory(), name, OFlags::RDONLY)?;
        let metadata = file.metadata()?;
        // An open descriptor can have zero links after an atomic replacement.
        if !metadata.is_file() || metadata.nlink() > 1 || metadata.len() > LIMIT as u64 {
            return Err(Error::Unsupported);
        }
        require_local(&file)?;
        let mut bytes = Vec::new();
        file.take(LIMIT as u64 + 1).read_to_end(&mut bytes)?;
        if bytes.len() > LIMIT {
            return Err(Error::Unsupported);
        }
        String::from_utf8(bytes).map_err(|_| Error::Corrupt)
    }

    pub(in crate::engine) fn write_config(&self, expected: Option<&str>, text: &str) -> Result<()> {
        if text.len() > LIMIT || expected.is_some_and(|s| s.len() > LIMIT) {
            return Err(Error::Unsupported);
        }
        // The directory survives rename. Open a distinct file description
        // per attempt so even threads sharing one TableRoot contend.
        let _lock = expected.map(|_| self.lock_config()).transpose()?;
        let publication = if let Some(previous) = expected {
            if self.read_config()? != previous {
                return Err(Error::Conflict);
            }
            Publication::Replace
        } else {
            Publication::Create
        };
        stage(self.directory(), Path::new(NAME), publication, |file| {
            file.write_at(0, text.as_bytes())?;
            file.sync_all()
        })
    }

    pub(in crate::engine) fn lock_config(&self) -> Result<File> {
        let lock: File = openat(self.directory(), ".", directory_flags(), Mode::empty())
            .map_err(io::Error::from)?
            .into();
        lock.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => Error::Conflict,
            TryLockError::Error(error) => Error::Io(error),
        })?;
        Ok(lock)
    }
}

#[cfg(test)]
#[path = "settings.tests.rs"]
mod tests;
