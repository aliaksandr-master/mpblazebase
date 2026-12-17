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
        mutation: Mutex::new(false),
        fail_step: std::sync::atomic::AtomicUsize::new(0),
    };
    assert!(require_local(&backend.file).is_err());
    check_access(&backend.file, true)?;
    assert!(check_access(&backend.file, false).is_err());
    assert!(backend.sync_parent().is_err());
    assert!(matches!(backend.sync_data(), Err(Error::Io(_))));
    assert!(matches!(backend.sync_all(), Err(Error::UnknownOutcome)));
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

#[test]
fn failed_spare_write_or_truncation_fences_the_shared_descriptor() -> Result<()> {
    use crate::{
        accelerators::FileFactory,
        compaction::{Control, Policy},
        engine::{Local, tests::trades},
        write::{Batch, Writer},
    };
    let dir = tempfile::tempdir()?;
    let mut profile = trades::options();
    profile.enable_compaction()?;
    for trim in [false, true] {
        let path = dir.path().join(format!("fence-{trim}"));
        let file = Local.create_file(&path, &profile)?;
        let append = || file.accept(Batch::durable(vec![trades::trade(2, 20)]));
        append()?;
        if trim {
            file.compact(7, Policy::Manual)?;
            file.compact(7, Policy::Manual)?;
        }
        // Keep the exclusive lock alive but let the OS reject writes.
        let original = {
            let mut state = file.state()?;
            let local = std::sync::Arc::get_mut(&mut state.disk.file).unwrap();
            std::mem::replace(&mut local.file, fs::File::open(&path)?)
        };
        let result = if trim {
            file.defragment(7)
        } else {
            file.compact(7, Policy::Manual)
        };
        assert!(matches!(result, Err(Error::Io(_))));
        assert!(matches!(file.force_sync(), Err(Error::UnknownOutcome)));
        assert!(matches!(append(), Err(Error::UnknownOutcome)));
        assert!(matches!(file.sync_all(), Err(Error::UnknownOutcome)));
        drop(original);
        drop(file);
        assert_eq!(Local.open_file(&path, &profile)?.force_sync()?.durable, 1);
    }
    Ok(())
}

pub(super) fn interrupt_mutation(file: &LocalFile) -> bool {
    use std::sync::atomic::Ordering::Relaxed;
    file.fail_step
        .try_update(Relaxed, Relaxed, |step| step.checked_sub(1))
        == Ok(1)
}

#[test]
fn every_sealing_failure_preserves_reads_and_reopens_a_complete_cutoff() -> Result<()> {
    use crate::{
        accelerators::FileFactory,
        compaction::Control,
        concurrency::Snapshots,
        engine::{Local, Partition, tests::trades},
        query::{Query, Reader},
        write::{Batch, Writer},
    };
    let dir = tempfile::tempdir()?;
    let mut profile = trades::options();
    profile.enable_sealing()?;
    let rows = [trades::trade(2, 20), trades::trade(3, 30)];
    for step in 1..=14 {
        let path = dir.path().join(format!("resume-{step}"));
        let file = Local.create_file(&path, &profile)?;
        for row in rows.iter().rev() {
            file.accept(Batch::durable(vec![row.clone()]))?;
        }
        let query = Query::all(file.schema());
        let earlier = file.snapshot()?;
        file.state()?
            .disk
            .file
            .fail_step
            .store(step, std::sync::atomic::Ordering::Relaxed);
        let result = file.seal(7);
        if (5..=8).contains(&step) {
            assert!(matches!(result, Err(Error::Io(_))));
        } else {
            assert!(matches!(result, Err(Error::UnknownOutcome)));
        }
        assert!(
            file.accept(Batch::durable(vec![trades::trade(4, 40)]))
                .is_err()
        );
        assert!(matches!(file.seal(7), Err(Error::UnknownOutcome)));
        let now = file.snapshot()?;
        for guard in [&earlier, &now] {
            assert_eq!(file.read(guard, &query)?.collect::<Result<Vec<_>>>()?, rows);
        }
        drop(file);
        if step == 12 {
            let disk = super::super::Disk::open(&path, false)?;
            disk.file
                .fail_step
                .store(1, std::sync::atomic::Ordering::Relaxed);
            assert!(matches!(
                Partition::seal_disk(disk, false),
                Err(Error::Io(_))
            ));
        }
        let report = Partition::seal_file(&path, false)?;
        assert_eq!(report.through, 2);
        let archive = Partition::open_sealed(&path, &profile)?;
        assert_eq!(archive.report(), report);
        assert_eq!(
            archive
                .read(&archive.snapshot()?, &query)?
                .collect::<Result<Vec<_>>>()?,
            rows
        );
    }
    Ok(())
}

#[test]
fn failed_compaction_and_trimming_cannot_bypass_the_seal_barrier() -> Result<()> {
    use crate::{
        accelerators::FileFactory,
        compaction::{Control, Policy},
        engine::{Local, Partition, tests::trades},
        write::{Batch, Writer},
    };
    let dir = tempfile::tempdir()?;
    let mut profile = trades::options();
    profile.enable_sealing()?;
    for step in 1..=9 {
        let path = dir.path().join(format!("maintenance-{step}"));
        let file = Local.create_file(&path, &profile)?;
        file.accept(Batch::durable(vec![trades::trade(2, 20)]))?;
        file.compact(7, Policy::Manual)?;
        file.state()?
            .disk
            .file
            .fail_step
            .store(step, std::sync::atomic::Ordering::Relaxed);
        assert!(file.defragment(7).is_err());
        assert!(matches!(file.seal(7), Err(Error::UnknownOutcome)));
        drop(file);
        assert_eq!(Partition::seal_file(&path, false)?.visible_rows, 1);
        assert_eq!(Partition::open_sealed(&path, &profile)?.report().through, 1);
    }
    Ok(())
}
