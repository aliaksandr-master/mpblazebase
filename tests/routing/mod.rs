#[path = "archive.tests.rs"]
mod archive;
mod daily;
mod ttl;
mod versioned;

use super::{Batch, Error, FileFactory, Local, Result, Writer, options, read, trade};
use mpblaze_base::engine::TableRoot;
use std::{fs, path::Path};

const DAY: &str = "2026/01/02.mpart";

#[test]
fn attach_standalone_file_and_reopen_directly() -> Result<()> {
    let dir = tempfile::tempdir()?;
    fs::create_dir_all(dir.path().join("2026/01"))?;
    let path = dir.path().join(DAY);
    let file = Local.create_file(&path, &options())?;
    file.accept(Batch::durable(vec![trade(1, 21)]))?;
    drop(file);
    let root = TableRoot::open(dir.path())?;
    let attached = root.open_file(Path::new(DAY), &options())?;
    attached.accept(Batch::durable(vec![trade(2, 22)]))?;
    drop(attached);
    assert_eq!(
        read(&Local.open_file(&path, &options())?)?,
        [trade(1, 21), trade(2, 22)]
    );
    Ok(())
}

#[test]
fn rooted_files_reopen_through_both_factories() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = TableRoot::open(dir.path())?;
    let path = Path::new(DAY);
    let mut spec = options();
    spec.partition = 20_260_102;
    assert!(root.open_file(path, &spec).is_err());
    assert!(!dir.path().join("2026").exists());
    let file = root.create_file(path, &spec)?;
    file.accept(Batch::durable(vec![trade(1, 21)]))?;
    assert!(root.create_file(path, &spec).is_err());
    assert!(matches!(root.open_file(path, &spec), Err(Error::Conflict)));
    let mut next = options();
    next.partition = spec.partition + 1;
    let other = root.create_file(Path::new("2026/01/03.mpart"), &next)?;
    other.accept(Batch::durable(vec![trade(2, 22)]))?;
    assert_eq!(read(&other)?, [trade(2, 22)]);
    drop(file);
    let direct = dir.path().join(DAY);
    assert_eq!(read(&Local.open_file(&direct, &spec)?)?, [trade(1, 21)]);
    let original = fs::read(&direct)?;
    let mut changed = options();
    changed.partition = spec.partition;
    changed.schema.version += 1;
    assert!(matches!(
        root.open_file(path, &changed),
        Err(Error::ContractMismatch)
    ));
    spec.table_id[0] ^= 1;
    assert!(matches!(
        root.open_file(path, &spec),
        Err(Error::ContractMismatch)
    ));
    spec.table_id[0] ^= 1;
    spec.partition += 1;
    assert!(matches!(
        root.open_file(path, &spec),
        Err(Error::ContractMismatch)
    ));
    assert_eq!(fs::read(&direct)?, original);
    spec.partition -= 1;
    spec.storage.read_only = true;
    let reader = root.open_file(path, &spec)?;
    assert_eq!(read(&reader)?, [trade(1, 21)]);
    assert!(
        root.create_file(Path::new("2027/01/02.mpart"), &spec)
            .is_err()
    );
    assert!(!dir.path().join("2027").exists());
    Ok(())
}

#[test]
fn malformed_routes_have_no_side_effects() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = TableRoot::open(dir.path())?;
    for name in [
        "",
        "/2026/01/02.mpart",
        "../2026/01/02.mpart",
        "2026/../02.mpart",
        "2026//01/02.mpart",
        "2026/01/./02.mpart",
        "2026/01/02.MPART",
        "2026/01/02.mpart/",
        "2026/01/02.mpart\0",
        "2026/1/02.mpart",
        "2026/ab/02.mpart",
    ] {
        assert!(
            root.create_file(Path::new(name), &options()).is_err(),
            "{name}"
        );
    }
    assert!(fs::read_dir(dir.path())?.next().is_none());
    Ok(())
}

#[cfg(unix)]
#[test]
fn rooted_access_rejects_directory_and_leaf_aliases() -> Result<()> {
    use std::os::unix::fs::symlink;
    let dir = tempfile::tempdir()?;
    let outside = tempfile::tempdir()?;
    let root = TableRoot::open(dir.path())?;
    let year = dir.path().join("2026");
    symlink(outside.path(), &year)?;
    assert!(TableRoot::open(&year).is_err());
    assert!(root.create_file(Path::new(DAY), &options()).is_err());
    assert!(fs::read_dir(outside.path())?.next().is_none());
    fs::remove_file(&year)?;
    fs::create_dir(&year)?;
    let month = year.join("01");
    symlink(outside.path(), &month)?;
    assert!(root.create_file(Path::new(DAY), &options()).is_err());
    assert!(fs::read_dir(outside.path())?.next().is_none());
    fs::remove_file(&month)?;
    fs::create_dir(&month)?;
    let target = outside.path().join("trades.mpart");
    drop(Local.create_file(&target, &options())?);
    let original = fs::read(&target)?;
    let leaf = dir.path().join(DAY);
    symlink(&target, &leaf)?;
    assert!(root.open_file(Path::new(DAY), &options()).is_err());
    fs::remove_file(&leaf)?;
    fs::hard_link(&target, &leaf)?;
    assert!(root.open_file(Path::new(DAY), &options()).is_err());
    assert_eq!(fs::read(&target)?, original);
    Ok(())
}

#[test]
fn root_remains_pinned_and_creation_is_exclusive() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let base = dir.path().join("trades");
    let moved = dir.path().join("old");
    fs::create_dir(&base)?;
    let root = TableRoot::open(&base)?;
    fs::rename(&base, &moved)?;
    fs::create_dir(&base)?;
    let start = std::sync::Barrier::new(2);
    let create = || {
        start.wait();
        root.create_file(Path::new(DAY), &options())
    };
    let (a, b) = std::thread::scope(|s| {
        let handle = s.spawn(create);
        let b = create();
        (handle.join().unwrap(), b)
    });
    let file = match (a, b) {
        (Ok(file), Err(Error::Io(e))) | (Err(Error::Io(e)), Ok(file))
            if e.kind() == std::io::ErrorKind::AlreadyExists =>
        {
            file
        }
        _ => panic!("expected exactly one exclusive creator"),
    };
    file.accept(Batch::durable(vec![trade(5, 6)]))?;
    drop(file);
    assert!(!base.join(DAY).exists());
    assert_eq!(
        read(&Local.open_file(&moved.join(DAY), &options())?)?,
        [trade(5, 6)]
    );
    Ok(())
}
