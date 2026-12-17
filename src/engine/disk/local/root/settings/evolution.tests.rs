use super::HEAD;
use crate::{
    Error, Result,
    config::MAX_CONFIG_BYTES,
    engine::disk::{Disk, TableRoot},
};
use std::{fs, io, os::unix::fs::symlink, path::Path};

#[test]
fn owner_and_generations_follow_the_pinned_directory() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("table");
    let moved = temp.path().join("moved");
    fs::create_dir(&path)?;
    let root = TableRoot::open(&path)?;
    fs::rename(&path, &moved)?;
    fs::create_dir(&path)?;
    let lease = root.lock_day()?;
    let other = TableRoot::open(&moved)?;
    assert!(matches!(root.lock_day(), Err(Error::Conflict)));
    assert!(matches!(other.lock_day(), Err(Error::Conflict)));
    assert!(matches!(
        root.day_head(), Err(Error::Io(e)) if e.kind() == io::ErrorKind::NotFound
    ));
    let mut disk = Disk::create_day(&root, 42, 7, b"old")?;
    disk.append(b"row", 1)?;
    let old = (42, 7, "generation = 1\n# comment\n");
    root.switch_day(None, old)?;
    assert!(matches!(
        Disk::open_day(&other, 42, 7),
        Err(Error::Conflict)
    ));
    assert!(matches!(
        Disk::create_day(&root, 42, 7, b"duplicate"), Err(Error::Io(e)) if e.kind() == io::ErrorKind::AlreadyExists
    ));
    let new = (42, 8, "generation = 2\n");
    let next = Disk::create_day(&root, 42, 8, b"new")?;
    assert!(matches!(
        root.switch_day(None, new), Err(Error::Io(e)) if e.kind() == io::ErrorKind::AlreadyExists
    ));
    for stale in [(43, 7, old.2), (42, 6, old.2), (42, 7, "generation = 1\n")] {
        assert!(matches!(
            root.switch_day(Some(stale), new),
            Err(Error::Conflict)
        ));
        assert_eq!(other.day_head()?, (42, 7, old.2.into()));
    }
    let previous = fs::File::open(moved.join(HEAD))?;
    let before = fs::read(moved.join(HEAD))?;
    root.switch_day(Some(old), new)?;
    assert_eq!(io::read_to_string(previous)?.as_bytes(), before);
    assert_eq!(disk.generation(), 1);
    drop((next, disk, lease));
    let _lease = other.lock_day()?;
    let (id, nonce, text) = other.day_head()?;
    assert_eq!((id, nonce, text.as_str()), new);
    let mut current = Disk::open_day(&other, id, nonce)?;
    assert_eq!(current.header(), b"new");
    current.append(b"new row", 1)?;
    let old_disk = Disk::open_day(&other, 42, 7)?;
    assert_eq!(old_disk.header(), b"old");
    assert_eq!(old_disk.generation(), 1);
    assert!(moved.join("day-42-7.mpart").is_file());
    assert!(moved.join("day-42-8.mpart").is_file());
    assert_eq!(fs::read_dir(moved)?.count(), 3);
    assert!(fs::read_dir(path)?.next().is_none());
    Ok(())
}

#[test]
fn malformed_head_and_changed_fields_cannot_authorize_a_switch() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let root = TableRoot::open(temp.path())?;
    let _lease = root.lock_day()?;
    let path = temp.path().join(HEAD);
    let old = (123, 456, "generation = 1\n");
    root.switch_day(None, old)?;
    let valid = fs::read_to_string(&path)?;
    let mut encoded = b"MPE1".to_vec();
    encoded.extend(old.0.to_le_bytes());
    encoded.extend(old.1.to_le_bytes());
    encoded.extend(old.2.as_bytes());
    let digest = blake3::hash(&encoded).to_hex();
    assert_eq!(valid, format!("# MPE1 123 456 {digest}\n{}", old.2));
    for bad in [
        "unframed".into(),
        "wrong\ntext".into(),
        "# MPE1 ?\ntext".into(),
        "# MPE1 1\ntext".into(),
        valid.replacen("123", "0123", 1),
        valid.replacen("123", "124", 1),
        valid.replacen("456", "457", 1),
        valid.replace(" = 1", " = 2"),
        valid.replace("generation = 1\n", ""),
        valid.replace('\n', " \n"),
    ] {
        fs::write(&path, &bad)?;
        assert!(matches!(root.day_head(), Err(Error::Corrupt)));
        assert!(matches!(
            root.switch_day(Some(old), (123, 9, "new")),
            Err(Error::Corrupt)
        ));
        assert_eq!(fs::read_to_string(&path)?, bad);
    }
    fs::write(&path, [0xff])?;
    assert!(matches!(root.day_head(), Err(Error::Corrupt)));
    Ok(())
}

#[test]
fn head_has_a_bounded_envelope_even_for_wide_identifiers() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let root = TableRoot::open(temp.path())?;
    let _lease = root.lock_day()?;
    let path = temp.path().join(HEAD);
    let large = "x".repeat(MAX_CONFIG_BYTES + 1);
    let text = &large[..MAX_CONFIG_BYTES - 128];
    let old = (u64::MAX, u64::MAX, text);
    root.switch_day(None, old)?;
    assert!(fs::metadata(&path)?.len() <= MAX_CONFIG_BYTES as u64);
    for invalid in ["", &large[..=text.len()]] {
        assert!(matches!(
            root.switch_day(Some(old), (0, 0, invalid)),
            Err(Error::Unsupported)
        ));
    }
    assert_eq!(root.day_head()?, (u64::MAX, u64::MAX, text.into()));
    fs::write(&path, format!("# MPE1 0 0 bad\n{text}x"))?;
    assert!(matches!(root.day_head(), Err(Error::Corrupt)));
    fs::write(path, large)?;
    assert!(matches!(root.day_head(), Err(Error::Unsupported)));
    Ok(())
}

#[test]
fn aliases_cannot_redirect_either_document_or_generation() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let root = TableRoot::open(temp.path())?;
    let _lease = root.lock_day()?;
    let head = temp.path().join(HEAD);
    let data = temp.path().join("day-0-0.mpart");
    let old = (0, 0, "generation = 1");
    root.switch_day(None, old)?;
    drop(Disk::create_day(&root, 0, 0, b"saved")?);
    let saved_head = temp.path().join("saved.toml");
    let saved_data = temp.path().join("saved.mpart");
    fs::rename(&head, &saved_head)?;
    fs::rename(&data, &saved_data)?;
    let before = fs::read(&saved_data)?;
    for link in [symlink::<&Path, &Path>, fs::hard_link::<&Path, &Path>] {
        link(&saved_head, &head)?;
        link(&saved_data, &data)?;
        assert!(root.day_head().is_err());
        assert!(root.switch_day(Some(old), (0, 1, "new")).is_err());
        assert!(root.switch_day(None, old).is_err());
        assert!(Disk::open_day(&root, 0, 0).is_err());
        assert!(Disk::create_day(&root, 0, 0, b"new").is_err());
        fs::remove_file(&head)?;
        fs::remove_file(&data)?;
    }
    assert_eq!(fs::read(saved_data)?, before);
    fs::rename(saved_head, head)?;
    assert_eq!(root.day_head()?, (0, 0, old.2.into()));
    Ok(())
}

#[test]
fn an_interrupted_import_never_replaces_the_day_pointer() -> Result<()> {
    use std::sync::atomic::Ordering;
    let temp = tempfile::tempdir()?;
    let root = TableRoot::open(temp.path())?;
    let _lease = root.lock_day()?;
    let old = (42, 7, "generation = 1\n");
    let mut source = Disk::create_day(&root, 42, 7, b"old")?;
    source.append(b"source", 1)?;
    root.switch_day(None, old)?;
    assert!(matches!(source.load_day(|_| Ok(())), Err(Error::Conflict)));
    for step in 1..=10 {
        let mut target = Disk::create_day(&root, 42, 100 + step as u64, b"new")?;
        target.file.fail_step.store(step, Ordering::Relaxed);
        assert!(
            target
                .load_day(|write| {
                    write(b"first", 1)?;
                    write(b"second", 1)
                })
                .is_err()
        );
        assert_eq!(root.day_head()?, (42, 7, old.2.to_owned()));
        assert_eq!(source.generation(), 1);
    }
    Ok(())
}

#[test]
fn import_rejects_an_invalid_predecessor_and_exhausted_epoch() -> Result<()> {
    use crate::storage::File;
    let temp = tempfile::tempdir()?;
    let root = TableRoot::open(temp.path())?;
    let _lease = root.lock_day()?;
    let mut disk = Disk::create_day(&root, 42, 10, b"test")?;
    disk.file.write_at(0, &[0; 32])?;
    assert!(matches!(
        disk.load_day(|write| write(b"one", 1)),
        Err(Error::Corrupt)
    ));
    let mut other = Disk::create_day(&root, 42, 11, b"test")?;
    assert!(other.load_day(|write| write(&[], 1)).is_err());
    other.layout.epoch = u64::MAX;
    assert!(other.load_day(|write| write(b"one", 1)).is_err());
    Ok(())
}

#[test]
fn a_damaged_second_root_cannot_be_silently_discarded_on_reopen() -> Result<()> {
    use crate::storage::File;
    let temp = tempfile::tempdir()?;
    let root = TableRoot::open(temp.path())?;
    let _lease = root.lock_day()?;
    let oversized = vec![0; 1024 * 1024 + 1];
    assert!(matches!(
        Disk::create_day(&root, 42, 10, &oversized),
        Err(Error::Unsupported)
    ));
    let mut disk = Disk::create_day(&root, 42, 10, b"test")?;
    disk.append(b"row", 1)?;
    disk.file.write_at(crate::engine::disk::STRIDE, &[0; 32])?;
    disk.file.sync_all()?;
    drop(disk);
    assert!(matches!(Disk::open_day(&root, 42, 10), Err(Error::Corrupt)));
    Ok(())
}
