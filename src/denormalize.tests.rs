use super::*;

fn input(count: usize) -> impl Iterator<Item = Result<(Key, Value)>> {
    (0..count).map(|id| Ok((id.to_be_bytes().to_vec(), id.to_le_bytes().to_vec())))
}

#[test]
fn refresh_streams_batches_and_preserves_pins_and_history() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("joined");
    let mut view = Materialized::open(&path)?;
    assert!(Materialized::open(&path).is_err());
    assert!(matches!(view.current([1; 32]), Err(Error::InvalidSnapshot)));
    let count = BATCH_ROWS + 1;
    let pinned = view.refresh([1; 32], input(count))?;
    assert_eq!(pinned.id(), 1);
    assert_eq!(pinned.rows().revision(), 2);
    assert_eq!(pinned.rows().len(), count);
    assert_eq!(view.generation(1)?.fingerprint(), [1; 32]);
    assert!(matches!(view.current([2; 32]), Err(Error::InvalidSnapshot)));

    let changed = view.refresh([2; 32], [Ok((b"new".to_vec(), b"payload".to_vec()))])?;
    assert_eq!(changed.rows().get(b"new"), Some(b"payload".as_slice()));
    assert_eq!(pinned.rows().len(), count);
    assert!(view.current([1; 32]).is_err());
    let last = view.refresh([3; 32], input(0))?;
    assert_eq!(last.rows().len(), 0);
    drop(view);

    let reopened = Materialized::open(&path)?;
    assert_eq!(reopened.current([3; 32])?.id(), 3);
    assert_eq!(reopened.generation(1)?.fingerprint(), [1; 32]);
    assert_eq!(reopened.generation(2)?.rows().len(), 1);
    assert!(reopened.generation(0).is_err());
    assert!(reopened.generation(4).is_err());
    let restored = reopened.generation(1)?;
    for (actual, expected) in restored.rows().iter().zip(input(count)) {
        let (key, value) = expected?;
        assert_eq!(actual, (key.as_slice(), value.as_slice()));
    }
    Ok(())
}

#[test]
fn interrupted_builds_and_duplicates_never_publish() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut view = Materialized::open(dir.path())?;
    view.refresh([1; 32], input(1))?;
    for count in [1, BATCH_ROWS] {
        let duplicate = input(count).chain(input(1));
        assert!(matches!(
            view.refresh([2; 32], duplicate),
            Err(Error::Conflict)
        ));
    }
    let aborted = input(BATCH_ROWS + 1).chain([Err(Error::StaleOwner)]);
    assert!(matches!(
        view.refresh([2; 32], aborted),
        Err(Error::StaleOwner)
    ));
    assert!(matches!(
        view.refresh([2; 32], [Ok((vec![], vec![]))]),
        Err(Error::ContractMismatch)
    ));
    assert!(matches!(
        view.refresh([2; 32], [Ok((vec![1], vec![0; kv::LIMIT]))]),
        Err(Error::Backpressure)
    ));
    drop(view);
    let mut reopened = Materialized::open(dir.path())?;
    assert_eq!(reopened.current([1; 32])?.id(), 1);
    let next = reopened.refresh([2; 32], input(2))?;
    assert!(next.id() > 2);
    assert!(reopened.generation(2).is_err());
    assert_eq!(reopened.generation(1)?.rows().len(), 1);
    Ok(())
}

#[test]
fn failed_current_switch_fences_until_reopened_and_ignores_orphans() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut view = Materialized::open(dir.path())?;
    let pinned = view.refresh([1; 32], input(1))?;
    let stage = dir.path().join("CURRENT.next");
    fs::create_dir(&stage)?;
    assert!(matches!(
        view.refresh([2; 32], input(2)),
        Err(Error::UnknownOutcome)
    ));
    assert!(matches!(view.current([1; 32]), Err(Error::UnknownOutcome)));
    assert!(matches!(
        view.refresh([3; 32], input(1)),
        Err(Error::UnknownOutcome)
    ));
    assert_eq!(pinned.rows().len(), 1);
    drop(view);
    fs::rename(&stage, dir.path().join("aborted-stage"))?;
    fs::write(&stage, b"partial manifest")?;
    let mut recovered = Materialized::open(dir.path())?;
    assert_eq!(recovered.current([1; 32])?.id(), 1);
    assert_eq!(recovered.refresh([3; 32], input(3))?.id(), 3);
    assert!(recovered.generation(2).is_err());
    Ok(())
}

#[test]
fn rejects_broken_chain_and_tampered_generation() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut view = Materialized::open(dir.path())?;
    let first = view.refresh([1; 32], input(1))?;
    let last = view.refresh([2; 32], input(1))?;
    let first_path = first.manifest.location(dir.path()).join("JOIN");
    let altered = Manifest {
        fingerprint: [7; 32],
        ..first.manifest
    };
    publish(&first_path, altered.as_bytes())?;
    assert!(matches!(view.generation(first.id()), Err(Error::Corrupt)));
    drop(view);
    let current = last.manifest.location(dir.path());
    Store::open_bound(&current, &last.manifest.binding())?.put(b"extra", b"unpublished")?;
    assert!(matches!(
        Materialized::open(dir.path()),
        Err(Error::Corrupt)
    ));
    publish(&current.join("JOIN"), first.manifest.as_bytes())?;
    assert!(matches!(
        Materialized::open(dir.path()),
        Err(Error::Corrupt)
    ));
    Ok(())
}

#[test]
fn never_initializes_over_corrupt_or_unrelated_data() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path();
    fs::write(path.join("CURRENT.next"), b"partial")?;
    drop(Materialized::open(path)?);
    let current = path.join(CURRENT);
    let invalid = Manifest {
        id: 2.into(),
        previous: 2.into(),
        ..Manifest::EMPTY
    };
    publish(&current, invalid.as_bytes())?;
    assert!(matches!(Materialized::open(path), Err(Error::Corrupt)));
    fs::rename(current, path.join("unrelated"))?;
    assert!(matches!(Materialized::open(path), Err(Error::Corrupt)));
    Ok(())
}

#[test]
fn unavailable_directory_and_manifest_paths_fail_closed() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let file = root.join("file");
    fs::write(&file, b"not a directory")?;
    for path in [file.join("view"), root.join("missing/view"), file] {
        assert!(matches!(Materialized::open(&path), Err(Error::Io(_))));
    }
    let stage = root.join("staging");
    fs::create_dir(&stage)?;
    fs::create_dir(stage.join("CURRENT.next"))?;
    assert!(matches!(Materialized::open(&stage), Err(Error::Io(_))));
    assert!(!stage.join(CURRENT).exists());
    let broken = root.join("broken");
    fs::create_dir(&broken)?;
    fs::write(broken.join(CURRENT), b"torn")?;
    assert!(Materialized::open(&broken).is_err());
    assert_eq!(fs::read(broken.join(CURRENT))?, b"torn");
    Ok(())
}

#[test]
fn missing_history_and_unreadable_generation_do_not_trigger_recreation() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let mut view = Materialized::open(root)?;
    assert!(matches!(view.generation(1), Err(Error::InvalidSnapshot)));
    let old = view.refresh([1; 32], input(1))?;
    let new = view.refresh([2; 32], input(2))?;
    let old_path = old.manifest.location(root);
    fs::rename(old_path.join("JOIN"), old_path.join("JOIN.lost"))?;
    assert!(matches!(view.generation(old.id()), Err(Error::Io(_))));
    assert_eq!(view.current([2; 32])?.rows().len(), 2);
    drop(view);

    let path = new.manifest.location(root);
    let held = Store::open_bound(&path, &new.manifest.binding())?;
    assert!(Materialized::open(root).is_err());
    drop(held);
    fs::rename(path.join("JOIN"), path.join("JOIN.lost"))?;
    assert!(matches!(Materialized::open(root), Err(Error::Io(_))));
    fs::rename(path.join("JOIN.lost"), path.join("JOIN"))?;
    fs::rename(path.join("HEAD"), path.join("HEAD.lost"))?;
    assert!(matches!(Materialized::open(root), Err(Error::Corrupt)));
    assert!(!path.join("HEAD").exists());
    assert_eq!(new.rows().len(), 2);
    Ok(())
}

#[test]
fn failed_staging_and_failed_verification_preserve_published_snapshot() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let mut view = Materialized::open(root)?;
    view.refresh([1; 32], input(1))?;
    let bad_stage = root.join("join-0000000000000002");
    let staging_failure = std::iter::once_with(|| {
        fs::create_dir(bad_stage.join("JOIN.next"))?;
        Ok((vec![1], vec![2]))
    });
    assert!(matches!(
        view.refresh([2; 32], staging_failure),
        Err(Error::Io(_))
    ));
    let missing_head = root.join("join-0000000000000003");
    let replay_failure = std::iter::once_with(|| {
        fs::rename(missing_head.join("HEAD"), missing_head.join("HEAD.lost"))?;
        Ok((vec![1], vec![2]))
    });
    assert!(matches!(
        view.refresh([3; 32], replay_failure),
        Err(Error::Corrupt)
    ));
    let duplicate_inside_batch = input(1).chain(input(BATCH_ROWS));
    assert!(matches!(
        view.refresh([4; 32], duplicate_inside_batch),
        Err(Error::Conflict)
    ));
    drop(view);
    assert_eq!(Materialized::open(root)?.current([1; 32])?.id(), 1);
    Ok(())
}

#[test]
fn last_representable_generation_is_readable_but_cannot_wrap() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let mut last = Manifest {
        id: u64::MAX.into(),
        fingerprint: [1; 32],
        ..Manifest::EMPTY
    };
    let path = last.location(root);
    let store = Store::open_bound(&path, &last.binding())?;
    last.digest = digest(&store);
    drop(store);
    publish(&path.join("JOIN"), last.as_bytes())?;
    publish(&root.join(CURRENT), last.as_bytes())?;
    let mut view = Materialized::open(root)?;
    assert!(matches!(
        view.refresh([2; 32], input(1)),
        Err(Error::OutOfSpace)
    ));
    assert_eq!(view.current([1; 32])?.id(), u64::MAX);
    Ok(())
}

#[cfg(unix)]
#[test]
fn invalid_local_links_do_not_redirect_refresh_or_reinitialize_current() -> Result<()> {
    use std::os::unix::fs::symlink;
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let current = root.join(CURRENT);
    symlink(&current, &current)?;
    assert!(matches!(Materialized::open(root), Err(Error::Io(_))));
    fs::rename(&current, root.join("old-link"))?;
    let mut view = Materialized::open(root.join("joined"))?;
    view.refresh([1; 32], input(1))?;
    let next = root.join("joined/join-0000000000000002");
    symlink(&next, &next)?;
    assert!(matches!(view.refresh([2; 32], input(2)), Err(Error::Io(_))));
    fs::rename(&next, root.join("loop"))?;
    symlink(root.join("missing"), &next)?;
    assert!(matches!(view.refresh([2; 32], input(2)), Err(Error::Io(_))));
    assert_eq!(view.current([1; 32])?.id(), 1);
    Ok(())
}
