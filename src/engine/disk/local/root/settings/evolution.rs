use std::{fs::File, path::Path};

use rustix::fs::OFlags;

use super::{
    super::{LocalFile, Scope, sync_directory},
    LIMIT, Publication, TableRoot, stage,
};
use crate::{Error, Result, engine::disk::Disk, storage::File as _};

const HEAD: &str = "mpblaze-day.toml";
type Head<'a> = (u64, u64, &'a str);

fn comment((id, nonce, text): Head<'_>) -> String {
    let hash = blake3::Hasher::new()
        .update(b"MPE1")
        .update(&id.to_le_bytes())
        .update(&nonce.to_le_bytes())
        .update(text.as_bytes())
        .finalize();
    format!("# MPE1 {id} {nonce} {}", hash.to_hex())
}

impl TableRoot {
    // Reserve the entire comment line, even with two 20-digit identifiers.
    pub(in crate::engine) const DAY_TEXT_LIMIT: usize = LIMIT - 128;

    pub(in crate::engine) fn lock_day(&self) -> Result<File> {
        let lease = self.lock_config()?;
        // A previous owner may have lost the directory barrier after rename.
        sync_directory(self.directory())?;
        Ok(lease)
    }

    pub(in crate::engine) fn day_head(&self) -> Result<(u64, u64, String)> {
        let document = self.read_document(Path::new(HEAD))?;
        let (line, text) = document.split_once('\n').ok_or(Error::Corrupt)?;
        let mut fields = line
            .strip_prefix("# MPE1 ")
            .ok_or(Error::Corrupt)?
            .split(' ');
        let mut number = || {
            fields
                .next()
                .and_then(|s| s.parse().ok())
                .ok_or(Error::Corrupt)
        };
        let id = number()?;
        let nonce = number()?;
        // Require the exact canonical spelling, including whitespace and digest.
        if text.is_empty()
            || text.len() > Self::DAY_TEXT_LIMIT
            || line != comment((id, nonce, text))
        {
            return Err(Error::Corrupt);
        }
        Ok((id, nonce, text.to_owned()))
    }

    // The owner holds lock_day continuously from open through publication.
    pub(in crate::engine) fn switch_day(
        &self,
        previous: Option<Head<'_>>,
        next: Head<'_>,
    ) -> Result<()> {
        if next.2.is_empty() || next.2.len() > Self::DAY_TEXT_LIMIT {
            return Err(Error::Unsupported);
        }
        let publication = if let Some(expected) = previous {
            let (id, nonce, text) = self.day_head()?;
            if expected != (id, nonce, text.as_str()) {
                return Err(Error::Conflict);
            }
            Publication::ReplaceDay
        } else {
            Publication::Create
        };
        let document = format!("{}\n{}", comment(next), next.2);
        stage(self.directory(), Path::new(HEAD), publication, |file| {
            file.write_at(0, document.as_bytes())?;
            file.sync_all()
        })
    }
}

fn generation_name(id: u64, nonce: u64) -> String {
    format!("day-{id}-{nonce}.mpart")
}

impl Disk {
    pub(in crate::engine) fn create_day(
        root: &TableRoot,
        id: u64,
        nonce: u64,
        header: &[u8],
    ) -> Result<Self> {
        Self::check_header(header)?;
        let name = generation_name(id, nonce);
        stage(
            root.directory(),
            Path::new(&name),
            Publication::Create,
            |file| Self::initialize(file, header),
        )
    }

    pub(in crate::engine) fn open_day(root: &TableRoot, id: u64, nonce: u64) -> Result<Self> {
        let name = generation_name(id, nonce);
        let disk = Self::recover(LocalFile::acquire_at(
            root.directory().try_clone()?,
            Path::new(&name),
            false,
            OFlags::empty(),
            Scope::Table,
        )?)?;
        disk.check_day_roots()?;
        Ok(disk)
    }
}

#[cfg(test)]
#[path = "evolution.tests.rs"]
mod tests;
