use super::*;

#[test]
fn ordered_updates_survive_recovery() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path();
    let mut store = Store::open(path)?;
    assert!(Store::open(path).is_err());
    assert!(store.is_empty());
    assert_eq!(
        store.merge(
            &[
                Change::Put(b"c", b"1"),
                Change::Put(b"a", b""),
                Change::Put(b"b", b"2")
            ],
            Merge::Insert
        )?,
        1
    );
    let snap = store.snapshot();
    assert_eq!(snap.payload_bytes(), 5);
    assert_eq!(snap.range(b"a", b"c").count(), 2);
    assert_eq!(snap.range(b"b", b"a").count(), 0);
    assert_eq!(
        snap.multi_get(&[b"b", b"z", b"a", b"b"]),
        [Some(&b"2"[..]), None, Some(&b""[..]), Some(&b"2"[..])]
    );
    assert!(store.compare_exchange(Change::Delete(b"b"), None).is_err());
    assert_eq!(store.compare_exchange(Change::Delete(b"b"), Some(b"2"))?, 2);
    assert_eq!(store.merge(&[Change::Put(b"c", b"333")], Merge::Update)?, 3);
    store.used = disk::SEGMENT;
    store.put(b"d", b"x")?;
    assert_eq!(snap.len(), 3);
    assert_ne!(snap.get(b"c"), store.get(b"c"));
    drop(store);
    assert!(Store::open_bound(path, b"foreign").is_err());
    let mut store = Store::open(path)?;
    assert_eq!(store.revision(), 4);
    assert_eq!(store.payload_bytes(), 7);
    assert_eq!(store.get(b"b"), None);
    store.compact()?;
    store.delete(b"c")?;
    drop(store);
    let mut store = Store::open(path)?;
    assert_eq!(
        store.iter().collect::<Vec<_>>(),
        [(&b"a"[..], &b""[..]), (b"d", b"x")]
    );
    store.write(&[Change::Delete(b"a"), Change::Delete(b"d")])?;
    store.compact()?;
    drop(store);
    let mut store = Store::open(path)?;
    assert!(store.is_empty());
    assert_eq!(store.put(b"a", b"v")?, 7);
    Ok(())
}

#[test]
fn validation_is_atomic_and_manifest_loss_fails_closed() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut store = Store::open(dir.path())?;
    store.put(b"a", b"value")?;
    assert!(matches!(
        store.merge(&[Change::Delete(b"x")], Merge::Update),
        Err(Error::Conflict)
    ));
    assert!(
        store
            .merge(&[Change::Put(b"a", b"y")], Merge::Insert)
            .is_err()
    );
    assert!(store.write(&[]).is_err());
    assert!(
        store
            .write(&[Change::Delete(b"a"), Change::Delete(b"a")])
            .is_err()
    );
    assert!(
        store
            .write(&[Change::Delete(b"a"), Change::Put(b"", b"a")])
            .is_err()
    );
    assert!(store.put(&vec![0; 65536], b"a").is_err());
    assert!(
        store
            .write(&vec![Change::Delete(b"a"); ROW_LIMIT + 1])
            .is_err()
    );
    let value = vec![0; LIMIT];
    assert!(store.put(b"a", &value).is_err());
    assert_eq!(store.revision(), 1);
    assert_eq!(store.get(b"a"), Some(&b"value"[..]));
    store.failed = true;
    assert!(store.compact().is_err());
    assert!(store.delete(b"a").is_err());
    drop(store);
    let head = dir.path().join("HEAD");
    std::fs::write(&head, [0u8; 112])?;
    assert!(Store::open(dir.path()).is_err());
    std::fs::remove_file(head)?;
    assert!(Store::open(dir.path()).is_err());
    Ok(())
}

#[test]
fn creation_resumes_and_checkpoints_span_multiple_files() -> Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path();
    drop(Store::open(path)?);
    std::fs::rename(path.join("HEAD"), path.join("creating.kv"))?;
    std::fs::write(path.join("0000000000000000.next"), b"incomplete")?;
    let mut store = Store::open(path)?;
    store.write(&[Change::Put(b"a", b"1"), Change::Put(b"b", b"2")])?;
    let view = store.snapshot();
    drop(store.dir.checkpoint(&view, 1)?);
    drop(store);
    assert_eq!(Store::open(path)?.data, view.data);
    Ok(())
}

#[test]
fn invalid_manifests_locks_and_directory_entries_fail_closed() -> Result<()> {
    use crate::manifest::{checked, publish};
    use std::{fs, os::unix::fs::symlink};
    let dir = tempfile::tempdir()?;
    let path = dir.path();
    assert!(Store::open(path.join("missing/child")).is_err());
    let oversized = path.join("x".repeat(300));
    assert!(Store::open(&oversized).is_err());
    assert!(publish(&oversized, b"").is_err());
    assert!(publish(&path.join("missing/child"), b"x").is_err());
    assert!(crate::manifest::sync(&path.join("missing")).is_err());
    for name in ["kv.lock", "HEAD", "creating.kv"] {
        let blocker = path.join(name);
        symlink(&blocker, &blocker)?;
        assert!(Store::open(path).is_err());
        fs::remove_file(blocker)?;
    }
    let stage = path.join("creating.next");
    fs::create_dir(&stage)?;
    assert!(Store::open(path).is_err());
    fs::remove_dir(stage)?;
    let pending = path.join("creating.kv");
    for len in [0, 80, 113] {
        fs::write(&pending, vec![0; len])?;
        assert!(Store::open(path).is_err());
    }
    fs::remove_file(&pending)?;
    drop(Store::open(path)?);
    let head = path.join("HEAD");
    let mut bytes = checked::<80>(&head)?;
    bytes[56..64].copy_from_slice(&2_u64.to_le_bytes());
    publish(&head, &bytes)?;
    assert!(matches!(Store::open(path), Err(Error::Corrupt)));
    Ok(())
}

#[test]
fn aborted_publications_keep_the_last_on_disk_revision() -> Result<()> {
    use std::fs;
    for (name, compact) in [
        ("HEAD.next", false),
        ("HEAD.next", true),
        ("0000000000000001.next", false),
        ("0000000000000001.mpart", true),
    ] {
        let dir = tempfile::tempdir()?;
        let path = dir.path();
        let mut store = Store::open(path)?;
        store.put(b"a", b"old")?;
        let digest = store.digest()?;
        let blocker = path.join(name);
        fs::create_dir(&blocker)?;
        if compact {
            assert!(store.compact().is_err());
        } else {
            store.used = disk::SEGMENT;
            assert!(store.put(b"a", b"new").is_err());
        }
        assert!(store.digest().is_err());
        assert_eq!(store.get(b"a"), Some(b"old".as_slice()));
        drop(store);
        fs::remove_dir(blocker)?;
        let mut recovered = Store::open(path)?;
        assert_eq!(recovered.digest()?, digest);
        recovered.compact()?;
        let after = recovered.digest()?;
        drop(recovered);
        assert_eq!(Store::open(path)?.digest()?, after);
    }
    Ok(())
}

#[test]
fn missing_damaged_or_invalid_log_entries_are_not_misses() -> Result<()> {
    use crate::{
        engine::Cell,
        write::{Batch, Writer},
    };
    use std::fs;
    for rev in [0, 2, 1] {
        let dir = tempfile::tempdir()?;
        let db = Store::open(dir.path())?;
        db.active.accept(Batch::durable(vec![vec![
            Cell::U64(rev),
            Cell::Binary(b"a".to_vec()),
            Cell::Bool(false),
            Cell::Binary(vec![1]),
        ]]))?;
        drop(db);
        assert!(matches!(Store::open(dir.path()), Err(Error::Corrupt)));
        let file = dir.path().join("0000000000000000.mpart");
        fs::remove_file(&file)?;
        assert!(Store::open(dir.path()).is_err());
        fs::write(&file, b"incomplete")?;
        assert!(Store::open(dir.path()).is_err());
    }
    Ok(())
}

#[test]
fn staged_segment_creation_can_be_retried() -> Result<()> {
    use std::{fs, os::unix::fs::symlink};
    let dir = tempfile::tempdir()?;
    let path = dir.path();
    drop(Store::open(path)?);
    fs::rename(path.join("HEAD"), path.join("creating.kv"))?;
    let stage = path.join("0000000000000000.next");
    symlink(&stage, &stage)?;
    assert!(Store::open(path).is_err());
    fs::remove_file(stage)?;
    let mut db = Store::open(path)?;
    db.put(b"first", b"v")?;
    db.used = disk::SEGMENT;
    db.put(b"next", b"x")?;
    let digest = db.digest()?;
    drop(db);
    let db = Store::open(path)?;
    assert_eq!(digest, db.digest()?);
    Ok(())
}
