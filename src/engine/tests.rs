use super::*;
use crate::{
    accelerators::FeatureRequirement,
    concurrency::{Snapshot, Snapshots},
};

pub(super) mod trades {
    use crate as mpblaze_base;
    include!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/clients/rust/examples/trades.rs"
    ));
}

#[test]
fn panic_during_publication_fences_readers_and_writers() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("poisoned");
    let file = Local.create_file(&path, &trades::options())?;
    let ticket = file.accept(Batch::durable(vec![trades::trade(2, 7)]))?;
    let guard = file.snapshot()?;
    std::thread::scope(|scope| {
        let owner = scope.spawn(|| {
            let _guard = file.state.lock().unwrap();
            panic!("simulated owner failure");
        });
        assert!(owner.join().is_err());
    });
    for result in [
        file.flush(),
        file.sync_all(),
        file.sync_data(),
        file.shutdown(),
        file.status(ticket).map(drop),
        file.cancel(ticket).map(drop),
        file.barrier(ticket).map(drop),
        file.force_sync().map(drop),
        file.snapshot().map(drop),
        file.negotiate(&[]).map(drop),
        file.cursor(&guard, &crate::query::Query::all(file.schema()), &[])
            .map(drop),
        file.accept(Batch::durable(vec![trades::trade(2, 8)]))
            .map(drop),
    ] {
        assert!(matches!(result, Err(Error::UnknownOutcome)));
    }
    drop(file);
    let reopened = Local.open_file(&path, &trades::options())?;
    assert_eq!(reopened.force_sync()?.durable, ticket);
    Ok(())
}

#[test]
fn malformed_page_with_a_valid_frame_blocks_scans_and_check() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("bad-page");
    let options = trades::options();
    let file = Local.create_file(&path, &options)?;
    file.accept(Batch::durable(vec![trades::trade(2, 7)]))?;
    let before = file.snapshot()?;
    file.state()?.disk.append(b"invalid page", 1)?;
    let query = crate::query::Query::all(file.schema());
    file.cursor(&before, &query, &[])?;
    assert!(matches!(
        file.cursor(&file.snapshot()?, &query, &[]),
        Err(Error::Corrupt)
    ));
    drop(file);
    let reopened = Local.open_file(&path, &options)?;
    assert!(matches!(
        reopened.cursor(&reopened.snapshot()?, &query, &[]),
        Err(Error::Corrupt)
    ));
    drop(reopened);
    let inspector = Inspector::open(&path)?;
    assert!(matches!(
        inspector.execute(Command::Check, Mode::ReadOnly, false),
        Err(Error::Corrupt)
    ));
    Ok(())
}

#[test]
fn invalid_column_admission_and_shutdown_are_rejected() -> Result<()> {
    assert!(matches!(preflight(&[], 0), Err(Error::InvalidSchema)));
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("admission");
    let file = Local.create_file(&path, &trades::options())?;
    assert!(matches!(
        file.insert_columns(Batch::durable(Vec::new()), &InsertOptions::default()),
        Err(Error::ContractMismatch)
    ));
    file.shutdown()?;
    assert!(matches!(file.shutdown(), Err(Error::StaleOwner)));
    drop(file);
    let mut options = trades::options();
    options.storage.read_only = true;
    let reader = Local.open_file(&path, &options)?;
    assert!(matches!(reader.shutdown(), Err(Error::Unsupported)));
    Ok(())
}

#[test]
fn failed_sync_fences_every_future_admission() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("strict");
    let file = Local.create_file(&path, &trades::options())?;
    let ticket = file.accept(Batch::durable(vec![trades::trade(2, 7)]))?;
    let mut state = file.state()?;
    assert!(matches!(
        state.persist(|_| Err(Error::OutOfSpace)),
        Err(Error::OutOfSpace)
    ));
    drop(state);
    assert!(matches!(file.sync_data(), Err(Error::UnknownOutcome)));
    assert!(matches!(file.barrier(ticket), Err(Error::UnknownOutcome)));
    assert!(matches!(file.sync_all(), Err(Error::UnknownOutcome)));
    assert!(matches!(file.force_sync(), Err(Error::UnknownOutcome)));
    assert!(matches!(
        file.insert_columns(
            Batch::durable(vec![trades::columns(&[2], &[5])]),
            &InsertOptions::default()
        ),
        Err(Error::UnknownOutcome)
    ));
    assert_eq!(file.snapshot()?.generation(), ticket);
    Ok(())
}

#[test]
fn exact_limits_and_no_partial_publication() -> Result<()> {
    let fits = Usage::default().extend(2, 2 * data::MAX_CELLS, 4 * data::MAX_BYTES)?;
    assert_eq!(fits.rows, 2_000_000);
    assert_eq!(fits.bytes, 268_435_456);
    assert!(fits.extend(2, 1, 0).is_err());
    assert!(fits.extend(2, 0, 1).is_err());
    assert!(fits.extend(2, usize::MAX, 0).is_err());
    assert!(fits.extend(2, 0, usize::MAX).is_err());
    let temp = tempfile::tempdir()?;
    let file = Local.create_file(&temp.path().join("full"), &trades::options())?;
    assert_eq!(file.snapshot()?.visible_through(), 0);
    file.state()?.usage = fits;
    assert!(matches!(
        file.accept(Batch::durable(vec![trades::trade(3, 4)])),
        Err(Error::Backpressure)
    ));
    let mut too_many = trades::columns(&[], &[]);
    too_many.rows = usize::MAX;
    assert!(matches!(
        file.insert_columns(Batch::durable(vec![too_many]), &InsertOptions::default()),
        Err(Error::ContractMismatch)
    ));
    assert_eq!(file.force_sync()?.durable, 0);
    Ok(())
}

#[test]
fn unknown_writer_features_allow_only_readers() -> Result<()> {
    let mut expected = trades::options();
    expected.storage.read_only = true;
    expected
        .profile
        .required_writers
        .push(FeatureRequirement { id: 77, version: 2 });
    let mut header = Header::requested(&expected)?;
    let bytes = header.encode()?;
    assert!(Header::decode(&bytes, true).is_ok());
    assert!(matches!(
        Header::decode(&bytes, false),
        Err(Error::Unsupported)
    ));
    assert!(matches!(Header::decode(b"{", true), Err(Error::Corrupt)));
    header.schema.schema_hash.clear();
    assert!(matches!(header.encode(), Err(Error::InvalidSchema)));
    header = Header::requested(&expected)?;
    header.schema.contract_hash.clear();
    assert!(matches!(header.encode(), Err(Error::InvalidSchema)));
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("old-reader");
    drop(Disk::create(&path, &bytes)?);
    expected.profile.required_writers.clear();
    let read = Local.open_file(&path, &expected)?;
    assert_eq!(read.file_profile()?.required_writers[0].id, 77);
    assert!(read.flush().is_err());
    drop(read);
    expected.storage.read_only = false;
    assert!(matches!(
        Local.open_file(&path, &expected),
        Err(Error::Unsupported)
    ));
    Ok(())
}

#[test]
fn optional_metadata_survives_write_and_required_changes_fail_closed() -> Result<()> {
    let path = tempfile::tempdir()?;
    let opts = trades::options();
    let mut header = Header::requested(&opts)?;
    header.profile.optional.push(FeatureRequirement {
        id: 123,
        version: 4,
    });
    let bytes = header.encode()?;
    let file = path.path().join("extensions");
    drop(Disk::create(&file, &bytes)?);
    let p = Local.open_file(&file, &opts)?;
    assert_eq!(p.file_profile()?.optional[0].id, 123);
    p.accept(Batch::durable(vec![trades::trade(2, 7)]))?;
    drop(p);
    assert_eq!(Disk::open(&file, true)?.header(), bytes);
    let file = path.path().join("unknown");
    header.profile.required_readers.push(FeatureRequirement {
        id: 456,
        version: 1,
    });
    drop(Disk::create(&file, &header.encode()?)?);
    assert!(matches!(Inspector::open(&file), Err(Error::Unsupported)));
    assert!(matches!(
        Local.open_file(&file, &opts),
        Err(Error::Unsupported)
    ));
    Ok(())
}
#[test]
fn aggregate_budgets_are_checked_before_copying_columns() -> Result<()> {
    use crate::accelerators::Column;
    let mut fragment = trades::columns(&[1], &[1]);
    fragment.rows = 500_000;
    preflight(std::slice::from_ref(&fragment), 2)?;
    fragment.rows += 1;
    assert!(preflight(&[fragment], 2).is_err());
    let bytes = "x".repeat(1024);
    let inputs: Vec<_> = (0..65_536)
        .map(|i| ColumnarBatch {
            rows: 1,
            columns: vec![Column {
                field: 1,
                validity: None,
                values: if i % 2 == 0 {
                    Values::Binary {
                        offsets: &[0, 1024],
                        data: bytes.as_bytes(),
                    }
                } else {
                    Values::Utf8 {
                        offsets: &[0, 1024],
                        data: &bytes,
                    }
                },
            }],
        })
        .collect();
    preflight(&inputs, 1)?;
    let mut more = inputs;
    more.push(ColumnarBatch {
        rows: 1,
        columns: vec![Column {
            field: 1,
            validity: None,
            values: Values::Utf8 {
                offsets: &[0, 1],
                data: "x",
            },
        }],
    });
    assert!(preflight(&more, 1).is_err());
    Ok(())
}

#[test]
fn single_fragment_type_mismatch_never_reaches_disk() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("shape");
    let file = Local.create_file(&path, &trades::options())?;
    let initial = std::fs::read(&path)?;
    let bad = trades::columns(&[1, 2], &[1]);
    let result = file.insert_columns(Batch::durable(vec![bad]), &InsertOptions::default());
    assert!(matches!(result, Err(Error::ContractMismatch)));
    assert_eq!(std::fs::read(path)?, initial);
    Ok(())
}

#[test]
fn pinned_frames_allow_publication_and_reject_counter_drift() -> Result<()> {
    use crate::{accelerators::BatchCursor, query::Query};
    let temp = tempfile::tempdir()?;
    let mut opt = trades::options();
    opt.schema.sort_key.clear();
    let file = Local.create_file(&temp.path().join("concurrent"), &opt)?;
    let append = || file.accept(Batch::durable(vec![trades::trade(2, 5)]));
    append()?;
    append()?;
    let mut guard = file.snapshot()?;
    let mut frames = file.frames(&guard)?;
    assert!(frames.advance()?);
    assert!(file.state.try_lock().is_ok());
    std::thread::scope(|scope| scope.spawn(append).join().unwrap())?;
    assert!(frames.advance()?);
    assert!(!frames.advance()?);
    assert_eq!(file.snapshot()?.generation(), 3);
    let query = Query::all(file.schema());
    let expected = guard.usage;
    for rows in [0, 1, 3] {
        guard.usage.rows = rows;
        let mut cursor = file.stream_batches(&guard, &query)?;
        if rows > expected.rows {
            assert!(cursor.next_batch()?.is_some());
        }
        assert!(matches!(cursor.next_batch(), Err(Error::Corrupt)));
    }
    guard.usage = expected;
    for bytes in [1, expected.bytes - 1, expected.bytes + data::MAX_BYTES] {
        guard.usage.bytes = bytes;
        let mut cursor = file.stream_batches(&guard, &query)?;
        assert!(matches!(cursor.next_batch(), Err(Error::Corrupt)));
    }
    Ok(())
}

#[test]
fn streaming_fails_closed_on_bad_pages_and_truncation() -> Result<()> {
    use crate::{accelerators::ColumnarReader, query::Query};
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("bad-page");
    let file = Local.create_file(&path, &trades::options())?;
    file.accept(Batch::durable(vec![trades::trade(2, 5)]))?;
    let end = path.metadata()?.len();
    {
        let mut state = file.state()?;
        let invalid = vec![0; data::minimum_payload(file.schema())?];
        state.disk.append(&invalid, 1)?;
        state.usage = state.usage.extend(2, 1, invalid.len())?;
    }
    let guard = file.snapshot()?;
    let q = Query::all(file.schema());
    assert!(matches!(file.prepare_ordered(&guard), Err(Error::Corrupt)));
    assert!(matches!(
        file.stream_batches(&guard, &q),
        Err(Error::Unsupported)
    ));
    std::fs::OpenOptions::new()
        .write(true)
        .open(path)?
        .set_len(end)?;
    assert!(matches!(file.prepare_ordered(&guard), Err(Error::Corrupt)));
    assert!(matches!(
        file.scan_batches(&guard, &q, &[]),
        Err(Error::Corrupt)
    ));
    Ok(())
}
