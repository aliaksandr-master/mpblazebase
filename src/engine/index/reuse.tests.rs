use super::*;
use crate::{
    accelerators::{FileFactory, IndexedReader},
    compaction::{Control, Policy},
    concurrency::{Snapshot, Snapshots},
    engine::{Inspector, Local, tests::trades},
    maintenance::{Command, CommandControl, Mode},
    query::{Query, Reader},
    write::{Batch, Writer},
};
use std::{
    fs,
    io::{Seek, SeekFrom, Write},
    sync::Barrier,
};

fn check(file: &Partition, guard: &Guard<'_>) -> Result<()> {
    let mut q = Query::all(file.schema());
    q.index = Some("pages".into());
    let indexed = file.read(guard, &q)?.collect::<Result<Vec<_>>>()?;
    q.index = Some("full".into());
    assert_eq!(indexed, file.read(guard, &q)?.collect::<Result<Vec<_>>>()?);
    Ok(())
}

#[test]
fn shared_index_survives_overlapping_appends_with_independent_guards() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut options = trades::options();
    options.schema.sort_key[0].field = 2;
    let file = Local.create_file(&dir.path().join("day"), &options)?;
    let (empty, _) = file.indexed_snapshot(8192, None)?;
    file.accept(Batch::durable(vec![
        trades::trade(2, 8),
        trades::trade(1, 4),
    ]))?;
    let (old, first) = file.indexed_snapshot(8192, None)?;
    assert_eq!(first.reused_rows, 0);
    let mut hint = std::io::Cursor::new(file.index_hint(&old)?);
    let (same, again) = file.indexed_snapshot(8192, Some(&mut hint))?;
    assert_eq!(hint.position(), 0);
    assert_eq!(again.reused_rows, 2);
    assert_eq!(again.verified_bytes, old.usage.bytes);
    assert!(std::ptr::eq(file.catalog(&old)?, file.catalog(&same)?));
    assert!(!Arc::ptr_eq(&old.cache, &same.cache));
    file.accept(Batch::durable(vec![
        trades::trade(0, 7),
        trades::trade(2, 4),
    ]))?;
    let (new, later) = file.indexed_snapshot(8192, None)?;
    assert_eq!(later.reused_rows, 2);
    assert!(later.verified_bytes > first.verified_bytes);
    assert_eq!(file.indexes(&new)?.pages.len(), 4);
    for guard in [&empty, &old, &same, &new] {
        check(&file, guard)?;
    }
    let key = 2_u64.to_le_bytes().to_vec();
    assert!(matches!(file.get(&new, &key), Err(Error::Conflict)));
    assert_eq!(file.get(&old, &key)?.unwrap().row, trades::trade(2, 8));
    let fresh = file.snapshot()?;
    assert_eq!(file.catalog(&fresh)?.by_key, file.catalog(&new)?.by_key);
    assert_eq!(file.catalog(&fresh)?.rank, file.catalog(&new)?.rank);
    assert!(!std::ptr::eq(file.catalog(&fresh)?, file.catalog(&new)?));
    assert_eq!(file.indexed_snapshot(0, None)?.1.filter_bytes, 0);
    Ok(())
}

#[test]
fn racing_builders_and_append_keep_the_newest_snapshot() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("series"), &trades::options())?;
    file.accept(Batch::durable(vec![trades::trade(5, 7)]))?;
    let start = Barrier::new(5);
    std::thread::scope(|scope| -> Result<()> {
        let readers: Vec<_> = (0..4)
            .map(|_| {
                scope.spawn(|| {
                    start.wait();
                    file.indexed_snapshot(0, None)
                })
            })
            .collect();
        start.wait();
        file.accept(Batch::durable(vec![trades::trade(3, 10)]))?;
        let (latest, _) = file.indexed_snapshot(0, None)?;
        for reader in readers {
            let (g, _) = reader.join().unwrap()?;
            check(&file, &g)?;
            if g.generation() == latest.generation() {
                assert!(std::ptr::eq(file.catalog(&g)?, file.catalog(&latest)?));
            }
        }
        let (again, stats) = file.indexed_snapshot(0, None)?;
        assert_eq!(stats.reused_rows, 2);
        check(&file, &again)
    })
}

#[test]
fn rewrites_do_not_reuse_or_pin_an_old_bank() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut options = trades::options();
    options.enable_compaction()?;
    let file = Local.create_file(&dir.path().join("series"), &options)?;
    file.accept(Batch::durable(vec![
        trades::trade(2, 3),
        trades::trade(1, 4),
    ]))?;
    let (old, _) = file.indexed_snapshot(0, None)?;
    let bytes = file.index_hint(&old)?;
    file.compact(7, Policy::Manual)?;
    check(&file, &old)?;
    let (new, stats) = file.indexed_snapshot(0, Some(&mut bytes.as_slice()))?;
    assert_ne!(old.generation(), new.generation());
    assert_eq!(old.visible_through(), new.visible_through());
    assert_eq!(stats.reused_rows, 0);
    assert!(!stats.hint_used);
    check(&file, &new)?;
    drop(old);
    file.accept(Batch::durable(vec![trades::trade(0, 9)]))?;
    file.compact(7, Policy::Manual)?;
    let (latest, stats) = file.indexed_snapshot(0, None)?;
    assert_eq!(stats.reused_rows, 0);
    check(&file, &new)?;
    check(&file, &latest)
}

fn resign(bytes: &mut [u8]) {
    let (body, digest) = bytes.split_at_mut(bytes.len() - DIGEST);
    digest.copy_from_slice(blake3::hash(body).as_bytes());
}

#[test]
fn sidecar_reopen_checks_inodes_lengths_and_untrusted_permutations() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("day");
    let other = dir.path().join("copy");
    let sidecar = dir.path().join("day.idx");
    let mut opts = trades::options();
    opts.schema.sort_key[0].field = 2;
    let file = Local.create_file(&path, &opts)?;
    file.accept(Batch::durable(vec![
        trades::trade(3, 7),
        trades::trade(1, 7),
    ]))?;
    let bytes = file.index_hint(&file.snapshot()?)?;
    drop(file);
    fs::copy(&path, &other)?;
    let load = |path: &std::path::Path, expected| -> Result<()> {
        let file = Local.open_file(path, &opts)?;
        let mut reader = fs::File::open(&sidecar)?;
        let (guard, stats) = file.indexed_snapshot(0, Some(&mut reader))?;
        assert_eq!(stats.hint_used, expected);
        check(&file, &guard)?;
        check(&file, &file.snapshot()?)
    };
    fs::write(&sidecar, &bytes)?;
    load(&path, true)?;
    load(&other, false)?;
    for size in [0, 1, bytes.len() - 1] {
        fs::write(&sidecar, &bytes[..size])?;
        load(&path, false)?;
    }
    let partial = dir.path().join("interrupted");
    fs::write(&sidecar, &bytes)?;
    fs::write(&partial, &bytes[..12])?;
    load(&path, true)?;
    fs::rename(partial, &sidecar)?;
    load(&path, false)?;
    let mut trailing = bytes.clone();
    trailing.push(0);
    fs::write(&sidecar, trailing)?;
    load(&path, false)?;
    let first = MAGIC.len() + DIGEST;
    for (offset, value, valid_digest) in [
        (0, 0, true),
        (first, 0, false),
        (first, 0, true),
        (first, 255, true),
        (first + 8, 1, true),
        (first + 8, 255, true),
    ] {
        let mut damaged = bytes.clone();
        damaged[offset] = value;
        if valid_digest {
            resign(&mut damaged);
        }
        fs::write(&sidecar, damaged)?;
        load(&path, false)?;
    }
    fs::write(&sidecar, &bytes)?;
    let file = Local.open_file(&path, &opts)?;
    file.accept(Batch::durable(vec![trades::trade(2, 6)]))?;
    drop(file);
    load(&path, false)?;
    Inspector::open(&path)?.execute(Command::Check, Mode::ReadOnly, false)?;
    Ok(())
}

#[test]
fn corruption_is_not_hidden_by_warm_or_saved_indexes() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("day");
    let file = Local.create_file(&path, &trades::options())?;
    file.accept(Batch::durable(vec![trades::trade(2, 5)]))?;
    let (guard, _) = file.indexed_snapshot(2048, None)?;
    let hint = file.index_hint(&guard)?;
    let mut writer = fs::OpenOptions::new().write(true).open(&path)?;
    writer.seek(SeekFrom::Start(file.indexes(&guard)?.pages[1].block.offset))?;
    writer.write_all(&[0])?;
    assert!(matches!(
        file.index_hint(&file.snapshot()?),
        Err(Error::Corrupt)
    ));
    assert!(matches!(
        file.indexed_snapshot(2048, None),
        Err(Error::Corrupt)
    ));
    drop(file);
    let file = Local.open_file(&path, &trades::options())?;
    assert!(matches!(
        file.indexed_snapshot(0, Some(&mut hint.as_slice())),
        Err(Error::Corrupt)
    ));
    drop(file);
    assert!(matches!(
        Inspector::open(&path)?.execute(Command::Check, Mode::ReadOnly, false),
        Err(Error::Corrupt)
    ));
    let file = Local.open_file(&path, &trades::options())?;
    writer.set_len(0)?;
    assert!(matches!(
        file.indexed_snapshot(0, None),
        Err(Error::Corrupt)
    ));
    drop(file);
    assert!(matches!(Inspector::open(&path), Err(Error::Corrupt)));
    Ok(())
}

#[test]
fn unverifiable_ancestry_falls_back_to_rebuilding_every_frame() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &trades::options())?;
    let other = Local.create_file(&dir.path().join("other"), &trades::options())?;
    other.accept(Batch::durable(vec![trades::trade(2, 4)]))?;
    let (foreign, _) = other.indexed_snapshot(0, None)?;
    assert!(matches!(
        file.index_hint(&foreign),
        Err(Error::InvalidSnapshot)
    ));
    // Simulate an uncertain predecessor. The new chain must prove ancestry
    // even when counters, generation and descriptor are indistinguishable.
    *file.index.lock().unwrap() = other.index.lock().unwrap().take();
    file.accept(Batch::durable(vec![trades::trade(1, 3)]))?;
    file.accept(Batch::durable(vec![trades::trade(3, 5)]))?;
    let (guard, stats) = file.indexed_snapshot(0, None)?;
    assert_eq!(stats.reused_rows, 0);
    assert_eq!(
        stats.verified_bytes,
        guard.usage.bytes + foreign.usage.bytes
    );
    check(&file, &guard)
}

#[test]
fn broken_hint_io_is_optional_but_lost_storage_is_fatal() -> Result<()> {
    struct Broken;
    impl Read for Broken {
        fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
            Err(std::io::Error::other("sidecar read failed"))
        }
    }

    let dir = tempfile::tempdir()?;
    let path = dir.path().join("day");
    let file = Local.create_file(&path, &trades::options())?;
    file.accept(Batch::durable(vec![trades::trade(2, 5)]))?;
    let (guard, stats) = file.indexed_snapshot(8192, Some(&mut Broken))?;
    assert!(!stats.hint_used);
    check(&file, &guard)?;
    fs::OpenOptions::new().write(true).open(path)?.set_len(0)?;
    assert!(matches!(file.index_hint(&guard), Err(Error::Corrupt)));
    Ok(())
}

#[test]
fn poisoned_preparation_and_publication_locks_refuse_indexed_guards() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &trades::options())?;
    for index in [true, false] {
        std::thread::scope(|scope| {
            let builder = scope.spawn(|| {
                if index {
                    let _index = file.index.lock().unwrap();
                    panic!("interrupted catalog publication");
                }
                let _state = file.state.lock().unwrap();
                panic!("interrupted publication");
            });
            assert!(builder.join().is_err());
        });
        assert!(matches!(
            file.indexed_snapshot(0, None),
            Err(Error::UnknownOutcome)
        ));
    }
    Ok(())
}

#[cfg(target_pointer_width = "64")]
#[test]
fn unrepresentable_cached_positions_cannot_be_exported() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &trades::options())?;
    file.accept(Batch::durable(vec![trades::trade(3, 5)]))?;
    let guard = file.snapshot()?;
    let mut index = Catalog::build(&file.header, guard.usage, file.frames(&guard)?)?;
    index.by_sort[0] = usize::MAX;
    guard.cache.index.get_or_init(|| index.into());
    assert!(matches!(file.index_hint(&guard), Err(Error::Corrupt)));
    Ok(())
}
