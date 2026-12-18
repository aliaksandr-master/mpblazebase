use super::*;
use crate::{
    accelerators::FileFactory,
    concurrency::Snapshots,
    engine::{Local, tests::trades},
    layout::Block,
    query::{Query, Reader},
    write::{Batch, Writer},
};

#[test]
fn corrupt_extents_and_counters_fail_before_results() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &trades::options())?;
    file.accept(Batch::durable(vec![trades::trade(2, 20)]))?;
    let mut guard = file.snapshot()?;
    let frames = file.frames(&guard)?;
    for (offset, length) in [(0, 1), (u64::MAX, 0), (u64::MAX, 1), (32769, u64::MAX)] {
        assert!(matches!(
            frames.read_page(&Block {
                offset,
                length,
                checksum: vec![]
            }),
            Err(Error::Corrupt)
        ));
    }
    guard.usage.rows = 0;
    assert!(matches!(file.indexes(&guard), Err(Error::Corrupt)));
    guard.usage.rows = 2;
    assert!(matches!(file.indexes(&guard), Err(Error::Corrupt)));
    let mut q = Query::all(file.schema());
    q.index = Some("full".into());
    assert!(matches!(file.read(&guard, &q), Err(Error::Corrupt)));
    guard.usage.rows = 1;
    assert_eq!(file.indexes(&guard)?.pages.len(), 2);
    Ok(())
}

#[test]
fn empty_and_unkeyed_snapshots_do_not_invent_identities() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut spec = trades::options();
    spec.schema.key_fields.clear();
    let file = Local.create_file(&dir.path().join("no-key"), &spec)?;
    let guard = file.snapshot()?;
    assert!(matches!(
        file.multi_get(&guard, &[]),
        Err(Error::Unsupported)
    ));
    assert!(matches!(file.get(&guard, &vec![]), Err(Error::Unsupported)));
    assert_eq!(file.indexes(&guard)?.pages.len(), 0);
    let mut q = Query::all(file.schema());
    q.limit = Some(0);
    assert_eq!(file.read(&guard, &q)?.len(), 0);
    Ok(())
}

#[test]
fn truncated_snapshot_and_impossible_request_sizes_are_rejected() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("day");
    let file = Local.create_file(&path, &trades::options())?;
    file.accept(Batch::durable(vec![trades::trade(2, 20)]))?;
    let warm = file.snapshot()?;
    file.indexes(&warm)?;
    let guard = file.snapshot()?;
    let key = 2_u64.to_le_bytes().to_vec();
    let mut query = Query::all(file.schema());
    query.range = Some(crate::mutation::Range {
        start: key.clone(),
        end: vec![],
    });
    assert!(matches!(
        file.read(&guard, &query),
        Err(Error::ContractMismatch)
    ));
    assert!(matches!(
        file.multi_get(&guard, &vec![Vec::new(); data::MAX_CELLS / 2 + 1]),
        Err(Error::Backpressure)
    ));
    std::fs::OpenOptions::new()
        .write(true)
        .open(path)?
        .set_len(0)?;
    for g in [&warm, &guard] {
        assert!(file.get(g, &key).is_err());
        assert!(file.multi_get(g, std::slice::from_ref(&key)).is_err());
        query.range = None;
        for index in ["full", "pages"] {
            query.index = Some(index.into());
            assert!(file.read(g, &query).is_err());
        }
    }
    Ok(())
}

#[test]
fn multiple_readers_share_the_same_directory() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &trades::options())?;
    let rows = (0..10000).map(|id| trades::trade(id, 0)).collect();
    file.accept(Batch::durable(rows))?;
    let guard = file.snapshot()?;
    let start = std::sync::Barrier::new(4);
    std::thread::scope(|scope| {
        let readers: Vec<_> = (0..4)
            .map(|_| {
                scope.spawn(|| {
                    start.wait();
                    file.catalog(&guard).unwrap()
                })
            })
            .collect();
        for reader in readers {
            assert!(std::ptr::eq(
                reader.join().unwrap(),
                guard.cache.index.get().unwrap().as_ref()
            ));
        }
    });
    Ok(())
}

#[test]
fn shared_page_failures_retain_io_details() {
    for io in [
        std::io::Error::from_raw_os_error(5),
        std::io::Error::other("short page"),
    ] {
        let expected = (io.kind(), io.raw_os_error(), io.to_string());
        let Error::Io(copy) = page_failure(&Error::Io(io)) else {
            panic!()
        };
        assert_eq!(
            (copy.kind(), copy.raw_os_error(), copy.to_string()),
            expected
        );
    }
}

#[test]
fn multi_get_limits_repeated_variable_width_values() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut spec = trades::options();
    spec.schema.fields[1].data_type.name = "binary".into();
    let file = Local.create_file(&dir.path().join("day"), &spec)?;
    let row = vec![Cell::U64(7), Cell::Binary(vec![1, 2, 3])];
    file.accept(Batch::durable(vec![row.clone()]))?;
    let guard = file.snapshot()?;
    let keys = [7_u64.to_le_bytes().to_vec(), 7_u64.to_le_bytes().to_vec()];
    let result = file.multi_get_with_budget(&guard, &keys, 6)?;
    assert_eq!(result.len(), 2);
    for slot in result {
        assert_eq!(slot?.unwrap().row, row);
    }
    assert!(matches!(
        file.multi_get_with_budget(&guard, &keys, 5),
        Err(Error::Backpressure)
    ));
    Ok(())
}
