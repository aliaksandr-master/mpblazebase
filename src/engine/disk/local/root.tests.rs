use super::*;
use crate::engine::disk::{Disk, HEADER_LIMIT};
use std::{fs, os::unix::fs::symlink};

#[test]
fn incomplete_partition_is_invisible_and_failure_removes_staging_file() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let root = TableRoot::open(temp.path())?;
    let day = Path::new("2026/01/02.mpart");
    let failed = root.create_partition(day, |_file| {
        assert!(matches!(root.open_partition(day, true), Err(Error::Io(e)) if e.kind() == io::ErrorKind::NotFound));
        Err::<(),_>(Error::OutOfSpace)
    });
    assert!(matches!(failed, Err(Error::OutOfSpace)));
    assert!(fs::read_dir(temp.path().join("2026/01"))?.next().is_none());
    let writer = Disk::create_at(&root, day, b"meta")?;
    assert!(matches!(
        Disk::open_at(&root, day, true),
        Err(Error::Conflict)
    ));
    drop(writer);
    assert_eq!(Disk::open_at(&root, day, true)?.header(), b"meta");
    Ok(())
}

#[test]
fn oversized_header_leaves_no_route() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let root = TableRoot::open(temp.path())?;
    let header = vec![0; usize::try_from(HEADER_LIMIT + 1).unwrap()];
    assert!(matches!(
        Disk::create_at(&root, Path::new("2026/01/02.mpart"), &header),
        Err(Error::Unsupported)
    ));
    assert!(fs::read_dir(temp.path())?.next().is_none());
    Ok(())
}

#[test]
fn trailing_separators_cannot_hide_a_root_symlink() -> Result<()> {
    let temp = tempfile::tempdir()?;
    symlink(temp.path(), temp.path().join("link"))?;
    for path in ["link/", "link/.", "link//./"] {
        assert!(TableRoot::open(&temp.path().join(path)).is_err());
    }
    Ok(())
}

#[test]
fn raw_route_requires_ascii_digits_and_exact_components() {
    for path in [
        "202x/01/02.mpart",
        "2026/01/\u{0660}.mpart",
        "2026/01/2.mpart",
        "2026/01/../02.mpart",
        "2026/01/02.mpart/.",
    ] {
        assert!(matches!(route(Path::new(path)), Err(Error::Unsupported)));
    }
}
