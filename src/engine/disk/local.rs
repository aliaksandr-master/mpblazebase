use std::{fs, io, os::unix::fs::MetadataExt, path::Path, sync::Mutex};

use rustix::fs::{Mode, OFlags, open, openat};

use super::Backend;
use crate::{
    Error, Result,
    storage::{Access, Capabilities, Capability, File, Filesystem, FilesystemFactory, Profile},
};

mod root;
pub use root::TableRoot;

#[derive(Clone, Copy)]
enum Scope {
    Standalone,
    Table,
}

/// Positioned access to local files. Writers hold an exclusive lock until drop.
/// Readers hold a shared lock. Neither waits for a conflicting owner.
#[derive(Clone, Copy, Debug)]
pub struct LocalFs;

/// A locked descriptor and its containing directory.
pub struct LocalFile {
    file: fs::File,
    directory: fs::File,
    read_only: bool,
    // Serialize writes, resizes and barriers on this descriptor. Record
    // an I/O failure before a concurrent writer can issue another syscall.
    mutation: Mutex<bool>,
    #[cfg(test)]
    pub(in crate::engine::disk) fail_step: std::sync::atomic::AtomicUsize,
}

fn directory(path: &Path) -> Result<fs::File> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC;
    Ok(open(parent, flags, Mode::empty())
        .map_err(io::Error::from)?
        .into())
}

fn descriptor(dir: &fs::File, path: &Path, access: OFlags) -> Result<fs::File> {
    let name = leaf(path)?;
    let flags = access | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK;
    let fd = openat(dir, name, flags, Mode::RUSR | Mode::WUSR).map_err(io::Error::from)?;
    Ok(fd.into())
}

fn leaf(path: &Path) -> Result<&Path> {
    let name = path.file_name().ok_or(Error::Unsupported)?;
    // Path::file_name strips trailing separators and "/.". Never create a
    // regular file when the caller supplied a directory path.
    if !path
        .as_os_str()
        .as_encoded_bytes()
        .ends_with(name.as_encoded_bytes())
    {
        return Err(Error::Unsupported);
    }
    Ok(Path::new(name))
}

#[cfg(target_os = "macos")]
fn qualified(file: &fs::File) -> Result<bool> {
    let info = rustix::fs::fstatfs(file).map_err(io::Error::from)?;
    Ok(is_local_apfs(
        info.f_flags,
        zerocopy::IntoBytes::as_bytes(&info.f_fstypename),
    ))
}

#[cfg(target_os = "macos")]
fn is_local_apfs(flags: u32, name: &[u8]) -> bool {
    const MNT_LOCAL: u32 = 0x1000;
    flags & MNT_LOCAL != 0 && name.starts_with(b"apfs\0")
}

#[cfg(target_os = "linux")]
fn qualified(file: &fs::File) -> Result<bool> {
    use std::{io::BufRead, os::fd::AsRawFd};

    // ext2, ext3 and ext4 share a magic value. Require the ext4 driver.
    if rustix::fs::fstatfs(file).map_err(io::Error::from)?.f_type != 0xef53 {
        return Ok(false);
    }
    let info = fs::read_to_string(format!("/proc/self/fdinfo/{}", file.as_raw_fd()))?;
    let id = info
        .lines()
        .find_map(|s| s.strip_prefix("mnt_id:"))
        .ok_or(Error::Unsupported)?
        .trim();
    let mounts = io::BufReader::new(fs::File::open("/proc/self/mountinfo")?);
    for line in mounts.split(b'\n') {
        let line = line?;
        let mut fields = line.split(|&v| v == b' ');
        if fields.next() == Some(id.as_bytes()) {
            return Ok(fields.skip_while(|&v| v != b"-").nth(1) == Some(b"ext4"));
        }
    }
    Ok(false)
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
fn qualified(_: &fs::File) -> Result<bool> {
    Ok(false)
}

fn check_access(file: &fs::File, read_only: bool) -> Result<()> {
    if read_only {
        return Ok(());
    }
    require_local(file)
}

fn require_local(file: &fs::File) -> Result<()> {
    if qualified(file)? {
        Ok(())
    } else {
        Err(Error::Unsupported)
    }
}

#[cfg(test)]
thread_local! {
    static FAIL_DIRECTORY_SYNC: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

fn sync_directory(dir: &fs::File) -> Result<()> {
    #[cfg(test)]
    if FAIL_DIRECTORY_SYNC.get() {
        return Err(io::Error::other("Injected directory sync failure").into());
    }
    rustix::fs::fsync(dir).map_err(io::Error::from)?;
    Ok(())
}

impl LocalFile {
    pub(super) fn finish_snapshot(&self) -> Result<()> {
        rustix::fs::fchmod(&self.file, Mode::RUSR).map_err(io::Error::from)?;
        self.barrier()
    }

    pub(super) fn create(path: &Path) -> Result<Self> {
        Self::acquire(path, false, OFlags::CREATE | OFlags::EXCL)
    }

    pub(super) fn open(path: &Path, read_only: bool) -> Result<Self> {
        Self::acquire(path, read_only, OFlags::empty())
    }

    fn acquire(path: &Path, read_only: bool, extra: OFlags) -> Result<Self> {
        let directory = directory(path)?;
        check_access(&directory, read_only)?;
        Self::acquire_at(directory, path, read_only, extra, Scope::Standalone)
    }

    fn acquire_at(
        directory: fs::File,
        path: &Path,
        read_only: bool,
        extra: OFlags,
        scope: Scope,
    ) -> Result<Self> {
        let access = if read_only {
            OFlags::RDONLY
        } else {
            OFlags::RDWR
        };
        let file = descriptor(&directory, path, access | extra)?;
        Self::lock(directory, file, read_only, scope)
    }

    fn lock(directory: fs::File, file: fs::File, read_only: bool, scope: Scope) -> Result<Self> {
        let metadata = file.metadata()?;
        if !metadata.is_file() || (matches!(scope, Scope::Table) && metadata.nlink() != 1) {
            return Err(Error::Unsupported);
        }
        let lock = if read_only {
            file.try_lock_shared()
        } else {
            file.try_lock()
        };
        lock.map_err(|err| match err {
            fs::TryLockError::WouldBlock => Error::Conflict,
            fs::TryLockError::Error(e) => Error::Io(e),
        })?;
        check_access(&file, read_only && matches!(scope, Scope::Standalone))?;
        Ok(Self {
            file,
            directory,
            read_only,
            mutation: Mutex::new(false),
            #[cfg(test)]
            fail_step: std::sync::atomic::AtomicUsize::new(0),
        })
    }

    pub(super) fn index_identity(&self) -> Result<(u64, u64)> {
        let metadata = self.file.metadata()?;
        Ok((metadata.dev(), metadata.ino()))
    }

    pub(super) fn change_stamp(&self) -> Result<(i64, i64, u64)> {
        let metadata = self.file.metadata()?;
        Ok((metadata.ctime(), metadata.ctime_nsec(), metadata.len()))
    }

    fn mutation_guard(&self) -> Result<std::sync::MutexGuard<'_, bool>> {
        if self.read_only {
            return Err(Error::Unsupported);
        }
        let failed = self.mutation.lock().map_err(|_| Error::UnknownOutcome)?;
        if *failed {
            return Err(Error::UnknownOutcome);
        }
        Ok(failed)
    }

    fn mutate(&self, op: impl FnOnce() -> Result<()>) -> Result<()> {
        let mut failed = self.mutation_guard()?;
        #[cfg(test)]
        if tests::interrupt_mutation(self) {
            *failed = true;
            return Err(io::Error::other("interrupted storage mutation").into());
        }
        op().inspect_err(|error| {
            *failed = matches!(error, Error::Io(_));
        })
    }

    fn barrier(&self) -> Result<()> {
        #[cfg(target_os = "macos")]
        rustix::fs::fcntl_fullfsync(&self.file).map_err(io::Error::from)?;
        #[cfg(not(target_os = "macos"))]
        self.file.sync_all()?;
        Ok(())
    }
}

impl super::Disk<LocalFile> {
    pub(in crate::engine) fn check_writer(&self) -> Result<()> {
        self.file.mutation_guard().map(drop)
    }
}

fn validate(profile: &Profile) -> Result<()> {
    if profile.name != "local" || !matches!(profile.access, Access::Auto | Access::Positioned) {
        return Err(Error::Unsupported);
    }
    Ok(())
}

impl Filesystem for LocalFs {
    type File = LocalFile;

    fn open(&self, path: &str, profile: &Profile) -> Result<Self::File> {
        validate(profile)?;
        LocalFile::open(Path::new(path), profile.read_only)
    }
}

impl FilesystemFactory for LocalFs {
    fn capabilities(&self, path: &str) -> Result<Capabilities> {
        let path = Path::new(path);
        let dir = directory(path)?;
        let mut capabilities = vec![Capability::Positioned];
        let supported = match descriptor(&dir, path, OFlags::RDONLY) {
            Ok(file) => file.metadata()?.is_file() && qualified(&file)?,
            Err(Error::Io(e)) if e.kind() == io::ErrorKind::NotFound => true,
            Err(e) => return Err(e),
        };
        if supported && qualified(&dir)? {
            capabilities.extend([
                Capability::SyncData,
                Capability::SyncAll,
                Capability::DurablePublication,
            ]);
        }
        Ok(capabilities)
    }

    fn sync_parent(&self, path: &str) -> Result<()> {
        let dir = directory(Path::new(path))?;
        require_local(&dir)?;
        sync_directory(&dir)
    }

    fn create(&self, path: &str, profile: &Profile) -> Result<Self::File> {
        validate(profile)?;
        if profile.read_only {
            return Err(Error::Unsupported);
        }
        LocalFile::create(Path::new(path))
    }
}

fn check_range(offset: u64, len: usize) -> Result<()> {
    offset
        .checked_add(len as u64)
        .and_then(|end| i64::try_from(end).ok())
        .ok_or(Error::OutOfSpace)?;
    Ok(())
}

pub(super) fn write_all(
    mut offset: u64,
    mut bytes: &[u8],
    mut write: impl FnMut(u64, &[u8]) -> io::Result<usize>,
) -> Result<()> {
    check_range(offset, bytes.len())?;
    while !bytes.is_empty() {
        let n = match write(offset, bytes) {
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            other => other?,
        };
        if n == 0 {
            return Err(io::Error::from(io::ErrorKind::WriteZero).into());
        }
        offset += n as u64;
        bytes = &bytes[n..];
    }
    Ok(())
}

impl File for LocalFile {
    fn read_at(&self, offset: u64, buffer: &mut [u8]) -> Result<usize> {
        check_range(offset, buffer.len())?;
        Ok(rustix::io::pread(&self.file, buffer, offset).map_err(io::Error::from)?)
    }

    fn write_at(&self, offset: u64, bytes: &[u8]) -> Result<()> {
        self.mutate(|| {
            write_all(offset, bytes, |at, src| {
                rustix::io::pwrite(&self.file, src, at).map_err(io::Error::from)
            })
        })
    }

    fn set_len(&self, length: u64) -> Result<()> {
        self.mutate(|| {
            check_range(length, 0)?;
            if length < self.len()? {
                return Err(Error::Unsupported);
            }
            Ok(self.file.set_len(length)?)
        })
    }

    fn sync_data(&self) -> Result<()> {
        self.sync_all()
    }

    fn sync_all(&self) -> Result<()> {
        self.mutate(|| self.barrier())
    }
}

impl Backend for LocalFile {
    fn trim_tail(&self, length: u64) -> Result<()> {
        self.mutate(|| {
            check_range(length, 0)?;
            self.file.set_len(length)?;
            self.barrier()
        })
    }

    fn len(&self) -> Result<u64> {
        Ok(self.file.metadata()?.len())
    }

    fn sync_parent(&self) -> Result<()> {
        sync_directory(&self.directory)
    }
}

#[cfg(test)]
#[path = "local.tests.rs"]
mod tests;
