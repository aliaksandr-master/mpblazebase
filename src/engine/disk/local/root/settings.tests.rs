use super::*;
use std::{fs, os::unix::fs::symlink, sync::Barrier};

#[test]
fn create_and_replace_use_the_pinned_root_and_preserve_open_versions() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("table");
    let moved = temp.path().join("moved");
    fs::create_dir(&path)?;
    let root = TableRoot::open(&path)?;
    fs::rename(&path, &moved)?;
    fs::create_dir(&path)?;
    assert!(matches!(
        root.write_config(Some("missing"), "new"),
        Err(Error::Io(e)) if e.kind() == io::ErrorKind::NotFound
    ));
    root.write_config(None, "original")?;
    assert!(matches!(
        root.write_config(None, "duplicate"),
        Err(Error::Io(e)) if e.kind() == io::ErrorKind::AlreadyExists
    ));
    assert!(matches!(
        root.write_config(Some("stale"), "invalid"),
        Err(Error::Conflict)
    ));
    let mut previous = File::open(moved.join(NAME))?;
    root.write_config(Some("original"), "next")?;
    let mut text = String::new();
    previous.read_to_string(&mut text)?;
    assert_eq!(text, "original");
    assert_eq!(root.read_config()?, "next");
    assert_eq!(fs::read_dir(moved)?.count(), 1);
    assert!(fs::read_dir(path)?.next().is_none());
    Ok(())
}

#[test]
fn only_one_descriptor_can_replace_the_same_version() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let first = TableRoot::open(temp.path())?;
    let second = TableRoot::open(temp.path())?;
    first.write_config(None, "old")?;
    {
        let _guard = first.lock_config()?;
        for root in [&first, &second] {
            assert!(matches!(
                root.write_config(Some("old"), "locked"),
                Err(Error::Conflict)
            ));
        }
    }
    let start = Barrier::new(2);
    let update = |root: &TableRoot, value: &str| {
        start.wait();
        root.write_config(Some("old"), value)
    };
    let (a, b) = std::thread::scope(|scope| {
        let a = scope.spawn(|| update(&first, "a"));
        let b = update(&second, "b");
        (a.join().unwrap(), b)
    });
    match (a, b) {
        (Ok(()), Err(Error::Conflict)) => assert_eq!(second.read_config()?, "a"),
        (Err(Error::Conflict), Ok(())) => assert_eq!(first.read_config()?, "b"),
        result => panic!("expected exactly one successful replacement: {result:?}"),
    }
    assert_eq!(fs::read_dir(temp.path())?.count(), 1);
    Ok(())
}

#[test]
fn invalid_or_oversized_text_cannot_replace_the_file() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let root = TableRoot::open(temp.path())?;
    let path = temp.path().join(NAME);
    let large = "x".repeat(LIMIT + 1);
    assert!(matches!(
        root.write_config(None, &large),
        Err(Error::Unsupported)
    ));
    assert!(!path.exists());
    root.write_config(None, &large[..LIMIT])?;
    assert_eq!(root.read_config()?, large[..LIMIT]);
    assert!(matches!(
        root.write_config(Some(&large[..LIMIT]), &large),
        Err(Error::Unsupported)
    ));
    fs::write(&path, &large)?;
    assert!(matches!(root.read_config(), Err(Error::Unsupported)));
    fs::write(&path, [0xff])?;
    assert!(matches!(root.read_config(), Err(Error::Corrupt)));
    assert!(matches!(
        root.write_config(Some(""), "new"),
        Err(Error::Corrupt)
    ));
    assert_eq!(fs::read(&path)?, [0xff]);
    Ok(())
}

#[test]
fn config_rejects_aliases_and_non_files() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let root = TableRoot::open(temp.path())?;
    let path = temp.path().join(NAME);
    let target = temp.path().join("target");
    fs::write(&target, "old")?;
    let rejected = || {
        assert!(root.read_config().is_err());
        assert!(root.write_config(Some("old"), "new").is_err());
    };
    symlink(&target, &path)?;
    rejected();
    fs::remove_file(&path)?;
    fs::hard_link(&target, &path)?;
    rejected();
    assert_eq!(fs::read_to_string(&target)?, "old");
    fs::remove_file(&path)?;
    #[cfg(target_os = "linux")]
    {
        rustix::fs::mkfifoat(root.directory(), NAME, Mode::RUSR | Mode::WUSR)
            .map_err(io::Error::from)?;
        rejected();
        fs::remove_file(&path)?;
    }
    fs::create_dir(&path)?;
    rejected();
    Ok(())
}
