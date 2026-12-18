use super::*;
use crate::{
    accelerators::FileFactory,
    engine::{
        Local,
        tests::trades::{options, trade},
    },
    write::{Batch, Writer},
};
use std::{
    fs, io,
    os::unix::fs::{FileExt, symlink},
    thread,
};

#[test]
fn export_never_replaces_an_existing_name_or_includes_a_tail() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("live");
    let writer = Local.create_file(&path, &options())?;
    let alias = dir.path().join("alias");
    fs::hard_link(&path, &alias)?;
    let link = dir.path().join("link");
    symlink(&path, &link)?;
    let output = dir.path().join("output");
    assert_eq!(writer.publish_snapshot(&output)?, 0);
    for dest in [&path, &alias, &link, &output] {
        assert!(
            matches!(writer.publish_snapshot(dest), Err(Error::Io(e)) if e.kind() == io::ErrorKind::AlreadyExists)
        );
    }
    let mut reader = options();
    reader.storage.read_only = true;
    let empty = Local.open_file(&output, &reader)?;
    assert!(matches!(
        empty.publish_snapshot(&dir.path().join("bad")),
        Err(Error::Unsupported)
    ));
    assert_eq!(writer.accept(Batch::durable(vec![trade(1, 2); 8192]))?, 1);
    let extent = fs::metadata(&path)?.len();
    let raw = fs::OpenOptions::new().write(true).open(&path)?;
    raw.write_all_at(b"abandoned", extent)?;
    let snapshot = dir.path().join("snapshot");
    assert_eq!(writer.publish_snapshot(&snapshot)?, 1);
    assert_eq!(fs::metadata(snapshot)?.len(), extent);
    assert_eq!(fs::read_dir(dir.path())?.count(), 5);
    Ok(())
}

#[test]
fn reject_torn_slots_and_damaged_data_before_rename() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let source = dir.path().join("day");
    let output = dir.path().join("snapshot");
    let writer = Local.create_file(&source, &options())?;
    writer.accept(Batch::durable(vec![trade(1, 2)]))?;
    let raw = fs::OpenOptions::new().write(true).open(&source)?;
    let bytes = fs::read(&source)?;
    for index in [
        0,
        usize::try_from(super::super::STRIDE).unwrap(),
        bytes.len() - 1,
    ] {
        raw.write_all_at(&[bytes[index] ^ 1], index as u64)?;
        assert!(matches!(
            writer.publish_snapshot(&output),
            Err(Error::Corrupt)
        ));
        raw.write_all_at(&[bytes[index]], index as u64)?;
        assert_eq!(fs::read_dir(dir.path())?.count(), 1);
    }
    let mut compact = options();
    compact.enable_compaction()?;
    let other = Local.create_file(&dir.path().join("other"), &compact)?;
    assert!(matches!(
        other.publish_snapshot(&output),
        Err(Error::Unsupported)
    ));
    assert!(!output.exists());
    Ok(())
}

#[test]
fn interrupted_second_write_cleans_up_the_partial_copy() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let writer = Local.create_file(&dir.path().join("day"), &options())?;
    writer.accept(Batch::durable(vec![trade(1, 2); 8192]))?;
    let output = dir.path().join("snapshot");
    let attempt = TableRoot::stage_snapshot(&output, |file| {
        file.fail_step
            .store(2, std::sync::atomic::Ordering::Relaxed);
        writer.state()?.disk.copy_prefix(&file)
    });
    assert!(matches!(attempt, Err(Error::Io(_))));
    assert_eq!(fs::read_dir(dir.path())?.count(), 1);
    assert_eq!(writer.publish_snapshot(&output)?, 1);
    Ok(())
}

#[test]
fn failed_directory_barrier_leaves_a_verified_file_and_writer() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let writer = Local.create_file(&dir.path().join("day"), &options())?;
    let output = dir.path().join("snapshot");
    TableRoot::fail_directory_sync(true);
    let result = writer.publish_snapshot(&output);
    TableRoot::fail_directory_sync(false);
    assert!(matches!(result, Err(Error::UnknownOutcome)));
    assert_eq!(Disk::open(&output, true)?.generation(), 0);
    assert_eq!(writer.accept(Batch::durable(vec![trade(1, 2)]))?, 1);
    Ok(())
}

#[test]
fn concurrent_copies_compete_for_one_name_while_appends_continue() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let writer = Local.create_file(&dir.path().join("day"), &options())?;
    let output = dir.path().join("snapshot");
    let publish = || writer.publish_snapshot(&output);
    let (a, b) = thread::scope(|scope| {
        let first = scope.spawn(publish);
        let second = scope.spawn(publish);
        for id in 1..=4 {
            writer.accept(Batch::durable(vec![trade(id, 2)]))?;
        }
        Ok::<_, Error>((first.join().unwrap(), second.join().unwrap()))
    })?;
    let (Ok(generation), Err(Error::Io(error))) = (if a.is_ok() { (a, b) } else { (b, a) }) else {
        panic!("one snapshot must win");
    };
    assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
    let copy = Disk::open(&output, true)?;
    assert_eq!(copy.generation(), generation);
    assert_eq!(copy.root.rows, generation);
    assert_eq!(fs::read_dir(dir.path())?.count(), 2);
    Ok(())
}
