use std::{
    fs::File,
    hash::{BuildHasher, RandomState},
    io,
    path::Path,
};

use rustix::{
    fs::{AtFlags, Mode, OFlags, mkdirat, open, openat, unlinkat},
    io::Errno,
};

use super::{LocalFile, Scope, descriptor, require_local, sync_directory};
use crate::{Error, Result};

mod settings;

/// A pinned local directory for relative partition paths such as `2026/01/02.mpart`.
///
/// The low-level [`FileFactory`](crate::accelerators::FileFactory) checks the
/// numeric path shape and verifies the supplied file identity on reopen.
/// The caller supplies the date and partition ID. This layer does not derive
/// calendar dates from rows or enforce a relationship between the two.
/// The application must control the tree. External processes must not move,
/// link or replace entries or change mounts within it while it is in use.
#[derive(Debug)]
pub struct TableRoot {
    directory: File,
}

fn directory_flags() -> OFlags {
    OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW
}

impl TableRoot {
    /// Walk numeric UTC routes through pinned, local, no-follow descriptors.
    /// The visitor can stop the walk without materializing a directory listing.
    pub(in crate::engine) fn for_each_daily_partition(
        &self,
        mut visit: impl FnMut(u64) -> Result<bool>,
    ) -> Result<()> {
        use rustix::fs::{Dir, FileType};
        let entries = Dir::read_from(self.directory()).map_err(io::Error::from)?;
        for year in entries {
            let year = year.map_err(io::Error::from)?;
            let Ok(year_name) = year.file_name().to_str() else {
                continue;
            };
            if year.file_type() != FileType::Directory || !digits(year_name, 4) {
                continue;
            }
            let year_dir = child(self.directory(), year_name, false, true)?;
            for month in Dir::read_from(&year_dir).map_err(io::Error::from)? {
                let month = month.map_err(io::Error::from)?;
                let Ok(month_name) = month.file_name().to_str() else {
                    continue;
                };
                if month.file_type() != FileType::Directory || !digits(month_name, 2) {
                    continue;
                }
                let month_dir = child(&year_dir, month_name, false, true)?;
                for day in Dir::read_from(&month_dir).map_err(io::Error::from)? {
                    let day = day.map_err(io::Error::from)?;
                    let Ok(day_name) = day.file_name().to_str() else {
                        continue;
                    };
                    if day.file_type() != FileType::RegularFile {
                        continue;
                    }
                    let Some(day_name) = day_name.strip_suffix(".mpart") else {
                        continue;
                    };
                    if !digits(day_name, 2) {
                        continue;
                    }
                    let id = format!("{year_name}{month_name}{day_name}")
                        .parse()
                        .map_err(|_| Error::Corrupt)?;
                    if !visit(id)? {
                        return Ok(());
                    }
                }
            }
        }
        Ok(())
    }

    pub(in crate::engine::disk) fn stage_snapshot<T>(
        path: &Path,
        initialize: impl FnOnce(LocalFile) -> Result<T>,
    ) -> Result<T> {
        let name = super::leaf(path)?;
        let parent = super::directory(path)?;
        require_local(&parent)?;
        stage(&parent, name, Publication::Create, initialize)
    }

    /// Pin an existing directory. The caller controls the ancestors of `path`.
    ///
    /// # Errors
    ///
    /// Fails if the final component is a symlink, the directory cannot be opened
    /// or its filesystem does not support strict local storage.
    pub fn open(path: &Path) -> Result<Self> {
        // Strip a trailing slash or "/." so NOFOLLOW applies to the directory itself.
        let path = path.components().as_path();
        let directory = open(path, directory_flags(), Mode::empty())
            .map_err(io::Error::from)?
            .into();
        require_local(&directory)?;
        Ok(Self { directory })
    }

    pub(in crate::engine) fn directory(&self) -> &File {
        &self.directory
    }

    pub(in crate::engine) fn confirm_publication(&self) -> Result<()> {
        // A previous creator may have lost the directory barrier after rename.
        sync_directory(self.directory()).map_err(|_| Error::UnknownOutcome)
    }

    #[cfg(test)]
    pub(in crate::engine) fn fail_directory_sync(fail: bool) {
        super::FAIL_DIRECTORY_SYNC.set(fail);
    }

    pub(in crate::engine::disk) fn create_partition<T>(
        &self,
        path: &Path,
        initialize: impl FnOnce(LocalFile) -> Result<T>,
    ) -> Result<T> {
        let (parent, name) = self.parent(path, true, false)?;
        // A reader must never see the name before the creator holds the
        // exclusive lock and the initial root has crossed its file barrier.
        stage(&parent, name, Publication::Create, initialize)
    }

    pub(in crate::engine::disk) fn open_partition(
        &self,
        path: &Path,
        read_only: bool,
    ) -> Result<LocalFile> {
        let (parent, name) = self.parent(path, false, read_only)?;
        LocalFile::acquire_at(parent, name, read_only, OFlags::empty(), Scope::Table)
    }

    fn parent<'a>(
        &self,
        path: &'a Path,
        create: bool,
        read_only: bool,
    ) -> Result<(File, &'a Path)> {
        let (year, month, file) = route(path)?;
        let year = child(self.directory(), year, create, read_only)?;
        let month = child(&year, month, create, read_only)?;
        Ok((month, file))
    }
}

fn digits(text: &str, width: usize) -> bool {
    text.len() == width && text.bytes().all(|byte| byte.is_ascii_digit())
}

#[derive(Clone, Copy)]
enum Publication {
    Create,
    Replace,
    ReplaceDay,
}

fn stage<T>(
    parent: &File,
    name: &Path,
    publication: Publication,
    initialize: impl FnOnce(LocalFile) -> Result<T>,
) -> Result<T> {
    let temp = format!(".mpblaze-{:016x}.tmp", RandomState::new().hash_one(name));
    let file = descriptor(
        parent,
        Path::new(&temp),
        OFlags::RDWR | OFlags::CREATE | OFlags::EXCL,
    )?;
    let mut pending = Pending {
        parent,
        name: Some(&temp),
    };
    let file = LocalFile::lock(parent.try_clone()?, file, false, Scope::Table)?;
    let ready = initialize(file)?;
    match publication {
        Publication::Create => publish(parent, &temp, name)?,
        Publication::ReplaceDay => {
            rustix::fs::renameat(parent, temp.as_str(), parent, name)
                .map_err(|_| Error::UnknownOutcome)?;
        }
        Publication::Replace => {
            rustix::fs::renameat(parent, temp.as_str(), parent, name).map_err(io::Error::from)?;
        }
    }
    pending.name = None;
    sync_directory(parent).map_err(|_| Error::UnknownOutcome)?;
    Ok(ready)
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn publish(parent: &File, staged: &str, name: &Path) -> Result<()> {
    use rustix::fs::{RenameFlags, renameat_with};
    renameat_with(parent, staged, parent, name, RenameFlags::NOREPLACE).map_err(io::Error::from)?;
    Ok(())
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn publish(_: &File, _: &str, _: &Path) -> Result<()> {
    Err(Error::Unsupported)
}

struct Pending<'a> {
    parent: &'a File,
    name: Option<&'a str>,
}

impl Drop for Pending<'_> {
    fn drop(&mut self) {
        if let Some(name) = self.name {
            let _ = unlinkat(self.parent, name, AtFlags::empty());
        }
    }
}

// Inspect the raw spelling before mkdirat. Path components would hide aliases.
fn route(path: &Path) -> Result<(&str, &str, &Path)> {
    let path = path.to_str().ok_or(Error::Unsupported)?;
    let (year, rest) = path.split_once('/').ok_or(Error::Unsupported)?;
    let (month, file) = rest.split_once('/').ok_or(Error::Unsupported)?;
    let day = file.strip_suffix(".mpart").ok_or(Error::Unsupported)?;
    for (part, width) in [(year, 4), (month, 2), (day, 2)] {
        if part.len() != width || !part.bytes().all(|b| b.is_ascii_digit()) {
            return Err(Error::Unsupported);
        }
    }
    Ok((year, month, Path::new(file)))
}

fn child(parent: &File, name: &str, create: bool, read_only: bool) -> Result<File> {
    if create {
        match mkdirat(parent, name, Mode::RUSR | Mode::WUSR | Mode::XUSR) {
            Ok(()) | Err(Errno::EXIST) => {}
            Err(error) => return Err(io::Error::from(error).into()),
        }
    }
    let directory = match openat(parent, name, directory_flags(), Mode::empty()) {
        Ok(fd) => fd.into(),
        // NOFOLLOW can report ENOTDIR for both a regular file and a link.
        // A link invalidates the entire route set, not just this destination.
        Err(Errno::NOTDIR | Errno::LOOP)
            if rustix::fs::statat(parent, name, AtFlags::SYMLINK_NOFOLLOW)
                .is_ok_and(|s| rustix::fs::FileType::from_raw_mode(s.st_mode).is_symlink()) =>
        {
            return Err(Error::Unsupported);
        }
        Err(e) => return Err(io::Error::from(e).into()),
    };
    require_local(&directory)?;
    if !read_only {
        // A concurrent or interrupted creator may not have synced the entry.
        sync_directory(parent)?;
    }
    Ok(directory)
}

#[cfg(test)]
#[path = "root.tests.rs"]
mod tests;
