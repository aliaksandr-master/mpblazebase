use super::*;
use std::os::{
    fd::OwnedFd,
    unix::{fs::symlink, net::UnixStream},
};

#[cfg(target_os = "macos")]
#[test]
fn apfs_requires_local_flag_and_exact_type() {
    assert!(is_local_apfs(0x1000, b"apfs\0"));
    assert!(is_local_apfs(0x1001, b"apfs\0"));
    assert!(!is_local_apfs(0x10, b"apfs\0"));
    assert!(!is_local_apfs(0x1000, b"apfsx\0"));
    assert!(!is_local_apfs(0x1000, b"nfs\0"));
}

#[test]
fn reject_links_and_non_directories() -> Result<()> {
    use rustix::io::{FdFlags, fcntl_getfd};
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("regular");
    let file = LocalFile::create(&path)?;
    assert!(directory(&path.join("child")).is_err());
    for fd in [&file.file, &file.directory] {
        assert!(
            fcntl_getfd(fd)
                .map_err(io::Error::from)?
                .contains(FdFlags::CLOEXEC)
        );
    }
    drop(file);
    let link = temp.path().join("link");
    symlink(path, &link)?;
    assert!(LocalFs.capabilities(link.to_str().unwrap()).is_err());
    assert!(LocalFile::open(&link, true).is_err());
    Ok(())
}

#[test]
fn invalid_sync_target_cannot_confirm_creation() -> Result<()> {
    let (a, b) = UnixStream::pair()?;
    let backend = LocalFile {
        file: fs::File::from(OwnedFd::from(a)),
        directory: fs::File::from(OwnedFd::from(b)),
        read_only: false,
        mutation: Mutex::new(()),
    };
    assert!(require_local(&backend.file).is_err());
    check_access(&backend.file, true)?;
    assert!(check_access(&backend.file, false).is_err());
    assert!(backend.sync_parent().is_err());
    assert!(backend.sync_data().is_err());
    assert!(matches!(backend.read_at(0, &mut [0; 4]), Err(Error::Io(_))));
    Ok(())
}

#[test]
fn raw_handle_rejects_non_files_invalid_profiles_and_poisoned_mutations() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("locked");
    let file = LocalFile::create(&path)?;
    let invalid = Profile {
        name: "local".into(),
        access: Access::Direct,
        read_only: true,
    };
    assert!(matches!(
        LocalFs.open(path.to_str().unwrap(), &invalid),
        Err(Error::Unsupported)
    ));
    assert!(LocalFile::open(temp.path(), true).is_err());
    assert!(matches!(
        LocalFile::open(Path::new("."), true),
        Err(Error::Unsupported)
    ));
    std::thread::scope(|scope| {
        let owner = scope.spawn(|| {
            let _guard = file.mutation.lock().unwrap();
            panic!("simulated mutation failure");
        });
        assert!(owner.join().is_err());
    });
    assert!(matches!(file.set_len(8), Err(Error::UnknownOutcome)));
    assert!(matches!(
        file.write_at(0, b"data"),
        Err(Error::UnknownOutcome)
    ));
    assert_eq!(file.len()?, 0);
    Ok(())
}

#[test]
fn shared_resize_never_truncates_a_concurrent_write() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let file = LocalFile::create(&temp.path().join("grow"))?;
    std::thread::scope(|scope| {
        let writer = scope.spawn(|| file.write_at(4096, b"tail"));
        let resize = scope.spawn(|| file.set_len(2048));
        writer.join().unwrap()?;
        assert!(matches!(
            resize.join().unwrap(),
            Ok(()) | Err(Error::Unsupported)
        ));
        Ok::<_, Error>(())
    })?;
    let mut tail = [0; 4];
    assert_eq!(file.read_at(4096, &mut tail)?, 4);
    assert_eq!(&tail, b"tail");
    Ok(())
}
