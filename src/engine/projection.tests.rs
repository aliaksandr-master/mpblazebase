use super::*;
use crate::{
    accelerators::{FileFactory, FileOptions, IndexedReader},
    compaction::{Control, Policy},
    concurrency::{Snapshot, Snapshots},
    engine::{Local, tests::trades},
    query::{Query, Reader},
    write::{Batch, Writer},
};
use std::{
    fs::OpenOptions,
    io::{Read, Seek, SeekFrom, Write},
    path::Path,
};

fn profile() -> Result<FileOptions> {
    let mut profile = trades::options();
    profile.enable_compaction()?;
    Ok(profile)
}

fn order() -> [SortKey; 1] {
    [SortKey {
        field: 2,
        direction: Direction::Descending,
    }]
}

fn populate(path: &Path) -> Result<Partition> {
    let file = Local.create_file(path, &profile()?)?;
    file.accept(Batch::durable(vec![
        trades::trade(2, 20),
        trades::trade(1, 10),
    ]))?;
    file.accept(Batch::durable(vec![
        trades::trade(1, 20),
        trades::trade(1, 20),
    ]))?;
    Ok(file)
}

fn read_record(path: &Path, block: &Block) -> Result<Vec<u8>> {
    let mut input = std::fs::File::open(path)?;
    input.seek(SeekFrom::Start(block.offset))?;
    let mut bytes = vec![0; usize::try_from(block.length).map_err(|_| Error::Corrupt)?];
    input.read_exact(&mut bytes)?;
    assert_eq!(blake3::hash(&bytes).as_bytes().as_slice(), block.checksum);
    Ok(bytes)
}

fn overwrite(path: &Path, offset: u64, bytes: &[u8]) -> Result<()> {
    let mut output = OpenOptions::new().write(true).open(path)?;
    output.seek(SeekFrom::Start(offset))?;
    output.write_all(bytes)?;
    Ok(())
}

#[test]
fn caches_one_verified_permutation_and_reopens_a_single_named_record() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("day");
    let file = populate(&path)?;
    let guard = file.snapshot()?;
    let other = file.snapshot()?;
    assert_eq!(lookup(&file, &guard, "price", &order())?, (None, "missing"));
    let projection = file.build_projection(&guard, "price", &order())?;
    let block = projection.row_references;
    let bytes = read_record(&path, &block)?;
    assert_eq!(&bytes[..8], b"MPP1SORT");
    assert_eq!(file.snapshot()?.generation(), guard.generation());
    assert_eq!(file.force_sync()?.durable, guard.visible_through());
    let first = lookup(&file, &guard, "price", &order())?
        .0
        .ok_or(Error::Corrupt)?;
    assert_eq!(&*first, [2, 3, 0, 1]);
    let again = lookup(&file, &guard, "price", &order())?
        .0
        .ok_or(Error::Corrupt)?;
    assert!(Arc::ptr_eq(&first, &again));
    assert_eq!(
        lookup(&file, &guard, "other", &order())?,
        (None, "mismatch")
    );
    assert_eq!(
        lookup(&file, &guard, "price", &file.schema().sort_key)?,
        (None, "mismatch")
    );
    assert_eq!(
        file.indexes(&other)?.projections[0].row_references.checksum,
        block.checksum
    );

    let new = file.build_projection(&guard, "x", &file.schema().sort_key)?;
    let current = &new.row_references;
    assert_eq!(current.offset, block.offset);
    assert!(current.length < block.length);
    assert_eq!(
        std::fs::metadata(&path)?.len(),
        current.offset + current.length + 32
    );
    for reader in [&guard, &other] {
        assert_eq!(
            lookup(&file, reader, "price", &order())?,
            (None, "mismatch")
        );
        let listed = file.indexes(reader)?.projections;
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].name, "x");
        assert_eq!(listed[0].order, file.schema().sort_key);
        assert_eq!(listed[0].row_references.checksum, current.checksum);
    }
    drop(file);
    let mut options = profile()?;
    options.storage.read_only = true;
    let reader = Local.open_file(&path, &options)?;
    let snapshot = reader.snapshot()?;
    let listed = reader.indexes(&snapshot)?.projections;
    assert_eq!(listed[0].row_references.checksum, current.checksum);
    assert_eq!(
        lookup(&reader, &snapshot, "x", &reader.schema().sort_key)?
            .0
            .as_deref(),
        Some([1, 2, 3, 0].as_slice())
    );
    assert!(matches!(
        reader.build_projection(&snapshot, "x", &order()),
        Err(Error::Unsupported)
    ));
    Ok(())
}

#[test]
fn binds_empty_results_commits_and_bank_switches_to_the_exact_epoch() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("day");
    let file = Local.create_file(&path, &profile()?)?;
    let initial = file.snapshot()?;
    file.build_projection(&initial, "p", &order())?;
    assert_eq!(
        lookup(&file, &initial, "p", &order())?.0.as_deref(),
        Some([].as_slice())
    );
    file.accept(Batch::durable(vec![trades::trade(1, 10)]))?;
    let first = file.snapshot()?;
    for guard in [&initial, &first] {
        assert_eq!(lookup(&file, guard, "p", &order())?, (None, "stale"));
        assert!(file.indexes(guard)?.projections.is_empty());
    }
    assert!(matches!(
        file.build_projection(&initial, "p", &order()),
        Err(Error::Conflict)
    ));
    file.build_projection(&first, "p", &order())?;
    assert_eq!(lookup(&file, &first, "p", &order())?.1, "hit");
    file.defragment(7)?;
    assert_eq!(lookup(&file, &first, "p", &order())?, (None, "missing"));
    file.build_projection(&first, "p", &order())?;
    file.compact(7, Policy::Manual)?;
    let next = file.snapshot()?;
    assert_eq!(first.visible_through(), next.visible_through());
    assert_ne!(first.generation(), next.generation());
    for guard in [&first, &next] {
        assert_eq!(lookup(&file, guard, "p", &order())?, (None, "stale"));
    }
    file.build_projection(&next, "p", &order())?;
    assert_eq!(lookup(&file, &next, "p", &order())?.1, "hit");
    assert_eq!(lookup(&file, &first, "p", &order())?, (None, "stale"));
    Ok(())
}

#[test]
fn rejects_bad_inputs_and_unavailable_writers_before_any_publication() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("day");
    let plain = Local.create_file(&dir.path().join("plain"), &trades::options())?;
    let foreign = plain.snapshot()?;
    assert!(matches!(
        plain.build_projection(&foreign, "p", &order()),
        Err(Error::Unsupported)
    ));
    assert_eq!(lookup(&plain, &foreign, "p", &order())?, (None, "missing"));
    let file = populate(&path)?;
    let guard = file.snapshot()?;
    let original = std::fs::metadata(&path)?.len();
    assert!(matches!(
        file.build_projection(&foreign, "p", &order()),
        Err(Error::InvalidSnapshot)
    ));
    assert!(matches!(
        lookup(&file, &foreign, "p", &order()),
        Err(Error::InvalidSnapshot)
    ));
    assert!(matches!(
        indexes(&file, &foreign),
        Err(Error::InvalidSnapshot)
    ));
    for name in [
        "",
        " ",
        " x",
        "x ",
        "a\0b",
        "full",
        "pages",
        &"x".repeat(256),
    ] {
        assert!(matches!(
            file.build_projection(&guard, name, &order()),
            Err(Error::ContractMismatch)
        ));
    }
    assert!(matches!(
        file.build_projection(&guard, "p", &[]),
        Err(Error::Unsupported)
    ));
    let job = file.rewrite.lock().map_err(|_| Error::UnknownOutcome)?;
    assert!(matches!(
        file.build_projection(&guard, "p", &order()),
        Err(Error::Conflict)
    ));
    drop(job);
    assert_eq!(std::fs::metadata(&path)?.len(), original);
    let name = "x".repeat(255);
    file.build_projection(&guard, &name, &order())?;
    assert_eq!(lookup(&file, &guard, &name, &order())?.1, "hit");
    file.shutdown()?;
    assert!(matches!(
        file.build_projection(&guard, "p", &order()),
        Err(Error::StaleOwner)
    ));
    Ok(())
}

#[test]
fn sealing_is_a_publication_boundary_even_without_new_commits() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut options = trades::options();
    options.enable_sealing()?;
    for close in [false, true] {
        let path = dir.path().join(format!("close-{close}"));
        let file = Local.create_file(&path, &options)?;
        file.accept(Batch::durable(vec![trades::trade(1, 10)]))?;
        let initial = file.snapshot()?;
        file.build_projection(&initial, "p", &order())?;
        assert_eq!(lookup(&file, &initial, "p", &order())?.1, "hit");
        if close {
            file.seal(7)?;
        } else {
            file.state()?.persist(super::super::Disk::begin_seal)?;
        }
        let guard = file.snapshot()?;
        assert!(file.indexes(&guard)?.projections.is_empty());
        assert!(matches!(
            file.build_projection(&guard, "p", &order()),
            Err(Error::Sealed)
        ));
    }
    Ok(())
}

#[test]
fn checksum_alone_cannot_validate_a_forged_row_order_or_key() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("day");
    let file = populate(&path)?;
    let guard = file.snapshot()?;
    let block = file.build_projection(&guard, "p", &order())?.row_references;
    let record = read_record(&path, &block)?;
    let header = 96;
    let positions = header + 2 + 4 + 5 + 4;
    assert_eq!(&record[positions..positions + 4], &2u32.to_le_bytes());
    assert_eq!(&record[positions + 16..positions + 20], b"MPG1");
    assert_eq!(lookup(&file, &guard, "p", &order())?.1, "hit");
    overwrite(&path, block.offset + block.length - 1, &[0xff])?;
    assert!(file.indexes(&guard)?.projections.is_empty());
    assert_eq!(
        lookup(&file, &file.snapshot()?, "p", &order())?,
        (None, "invalid")
    );

    for (offset, value, reason) in [
        (0, 0, "invalid"),
        (8, record[8] ^ 1, "stale"),
        (40, record[40] ^ 1, "stale"),
        (72, 0, "stale"),
        (80, 0, "stale"),
        (88, record[88] - 1, "invalid"),
        (header, 255, "invalid"),
        (header + 1, 0xff, "invalid"),
        (header + 1, 0, "invalid"),
        (header + 2, 0xff, "invalid"),
        (header + 6, 9, "invalid"),
        (header + 10, 2, "invalid"),
        (positions - 4, 3, "invalid"),
        (positions, 3, "invalid"),
        (positions, 0xff, "invalid"),
        (record.len() - 1, 0xff, "invalid"),
    ] {
        let mut bytes = record.clone();
        bytes[offset] = value;
        bytes.extend(*blake3::hash(&bytes).as_bytes());
        overwrite(&path, block.offset, &bytes)?;
        assert_eq!(
            lookup(&file, &guard, "p", &order())?,
            (None, reason),
            "offset={offset}"
        );
        assert!(file.indexes(&guard)?.projections.is_empty());
    }
    let mut reordered = record.clone();
    reordered.swap(positions, positions + 4);
    reordered.extend(*blake3::hash(&reordered).as_bytes());
    overwrite(&path, block.offset, &reordered)?;
    assert_eq!(lookup(&file, &guard, "p", &order())?, (None, "invalid"));

    let key = OrderKey::bind(file.schema(), &order())?;
    let ranks = key.ranked(&file, &guard, &[0])?;
    assert!(matches!(
        keys(file.schema(), &key, ranks, 0),
        Err(Error::Backpressure)
    ));
    for length in 0..record.len() - header {
        assert!(verify(&file, &guard, &record[header..header + length], &block).is_err());
    }
    Ok(())
}

#[test]
fn open_ignores_damaged_optional_extents_and_rebuild_preserves_unknown_tails() -> Result<()> {
    let dir = tempfile::tempdir()?;
    for suffix in [1, 32, 65 * 1024 * 1024] {
        let path = dir.path().join(format!("suffix-{suffix}"));
        let file = populate(&path)?;
        let block = file
            .build_projection(&file.snapshot()?, "p", &order())?
            .row_references;
        drop(file);
        let end = block.offset + block.length + 32 + suffix;
        overwrite(&path, end - 1, &[42])?;
        let reopened = Local.open_file(&path, &profile()?)?;
        let snapshot = reopened.snapshot()?;
        assert!(reopened.indexes(&snapshot)?.projections.is_empty());
        assert_eq!(
            lookup(&reopened, &snapshot, "p", &order())?,
            (None, "invalid")
        );
        assert!(matches!(
            reopened.build_projection(&snapshot, "p", &order()),
            Err(Error::Unsupported)
        ));
        assert_eq!(
            reopened
                .read(&snapshot, &Query::all(reopened.schema()))?
                .collect::<Result<Vec<_>>>()?
                .len(),
            4
        );
        assert_eq!(
            reopened.accept(Batch::durable(vec![trades::trade(3, 10)]))?,
            3
        );
        assert_eq!(std::fs::metadata(&path)?.len(), end);
        let mut input = std::fs::File::open(&path)?;
        input.seek(SeekFrom::Start(end - 1))?;
        let mut last = [0];
        input.read_exact(&mut last)?;
        assert_eq!(last, [42]);
        drop(input);
        drop(reopened);
        OpenOptions::new()
            .write(true)
            .open(&path)?
            .set_len(block.offset + 1)?;
        let short = Local.open_file(&path, &profile()?)?;
        assert_eq!(
            lookup(&short, &short.snapshot()?, "p", &order())?,
            (None, "invalid")
        );
    }
    Ok(())
}

#[path = "projection/failures.tests.rs"]
mod failures;
