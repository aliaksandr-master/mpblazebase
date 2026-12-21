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

#[test]
fn daily_walk_skips_unrelated_entries_and_honors_the_visitor() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let base = temp.path();
    let month = base.join("2024/02");
    fs::create_dir_all(&month)?;
    for name in ["28.mpart", "29.mpart", "27.tmp", "1.mpart", "xx.mpart"] {
        fs::write(month.join(name), [])?;
    }
    fs::create_dir(month.join("24.mpart"))?;
    symlink("28.mpart", month.join("25.mpart"))?;
    symlink("02", base.join("2024/03"))?;
    symlink("2024", base.join("2025"))?;
    for name in ["202x", "2024/1", "2024/0x"] {
        fs::create_dir(base.join(name))?;
    }
    #[cfg(target_os = "linux")]
    for directory in [base, &base.join("2024"), &month] {
        use std::{ffi::OsStr, os::unix::ffi::OsStrExt};
        fs::write(directory.join(OsStr::from_bytes(b"\xff")), [])?;
    }
    let root = TableRoot::open(base)?;
    let mut ids = Vec::new();
    root.for_each_daily_partition(|id| {
        ids.push(id);
        Ok(true)
    })?;
    ids.sort_unstable();
    assert_eq!(ids, [20_240_228, 20_240_229]);
    let mut visits = 0;
    root.for_each_daily_partition(|_| {
        visits += 1;
        Ok(false)
    })?;
    assert_eq!(visits, 1);
    assert!(matches!(
        root.for_each_daily_partition(|_| Err(Error::Conflict)),
        Err(Error::Conflict)
    ));
    Ok(())
}

#[test]
fn failed_day_replacement_preserves_destination_and_cleans_staging() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let root = TableRoot::open(temp.path())?;
    let name = Path::new("01.mpart");
    fs::create_dir(temp.path().join(name))?;
    let outcome = stage(root.directory(), name, Publication::ReplaceDay, |_| Ok(()));
    assert!(matches!(outcome, Err(Error::UnknownOutcome)));
    assert!(temp.path().join(name).is_dir());
    assert_eq!(fs::read_dir(temp.path())?.count(), 1);
    Ok(())
}

#[test]
fn creating_a_route_below_a_file_reports_the_directory_error() -> Result<()> {
    let file = tempfile::tempfile()?;
    assert!(matches!(
        child(&file, "2024", true, false),
        Err(Error::Io(error)) if error.kind() == io::ErrorKind::NotADirectory
    ));
    Ok(())
}

impl TableRoot {
    pub(in crate::engine) fn invalid_directory_for_test() -> Result<Self> {
        Ok(Self {
            directory: tempfile::tempfile()?,
        })
    }
}

#[test]
fn invalid_routes_and_missing_parents_cannot_stage_a_snapshot() -> Result<()> {
    use std::{ffi::OsStr, os::unix::ffi::OsStrExt};

    let dir = tempfile::tempdir()?;
    for name in [
        Path::new(OsStr::from_bytes(b"2024/01/\xff.mpart")),
        Path::new("2024/01.mpart"),
    ] {
        assert!(matches!(route(name), Err(Error::Unsupported)));
    }
    let missing = dir.path().join("missing/day");
    assert!(matches!(
        TableRoot::stage_snapshot(&missing, |_| Ok(())),
        Err(Error::Io(e)) if e.kind() == io::ErrorKind::NotFound
    ));
    assert!(matches!(
        TableRoot::stage_snapshot(&dir.path().join("day/"), |_| Ok(())),
        Err(Error::Unsupported)
    ));
    assert!(fs::read_dir(dir.path())?.next().is_none());
    Ok(())
}

#[test]
fn settings_publication_preserves_the_original_on_directory_errors() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = TableRoot::open(dir.path())?;
    let name = Path::new("mpblaze.toml");
    fs::create_dir(dir.path().join(name))?;
    let outcome = stage(root.directory(), name, Publication::Replace, |_| Ok(()));
    assert!(matches!(outcome, Err(Error::Io(_))));
    assert!(dir.path().join(name).is_dir());
    assert_eq!(fs::read_dir(dir.path())?.count(), 1);
    let invalid = TableRoot::invalid_directory_for_test()?;
    assert!(matches!(invalid.lock_config(), Err(Error::Io(_))));
    let outcome = stage(invalid.directory(), name, Publication::Create, |_| Ok(()));
    assert!(matches!(outcome, Err(Error::Io(_))));
    Ok(())
}

#[test]
fn missing_directory_barrier_blocks_writable_routes_only() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = TableRoot::open(dir.path())?;
    fs::create_dir_all(dir.path().join("2024/01"))?;
    TableRoot::fail_directory_sync(true);
    let read = child(root.directory(), "2024", false, true);
    let write = child(root.directory(), "2024", false, false);
    TableRoot::fail_directory_sync(false);
    read?;
    assert!(matches!(write, Err(Error::Io(_))));
    Ok(())
}
