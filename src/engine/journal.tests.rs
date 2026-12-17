use super::*;
use crate::{
    accelerators::{BatchCursor, FileFactory, IndexedReader},
    concurrency::Snapshots,
    engine::{
        Cell, Inspector, Local,
        tests::trades::{options, trade},
    },
    maintenance::{Command, CommandControl, Mode},
    query::{Query, Reader},
};
use std::time::Duration;

fn group() -> Vec<Submission> {
    vec![
        Submission {
            hash: None,
            admitted_at: 0,
            ticket: 9,
            retry_id: Some([0; 16]),
            rows: vec![trade(3, 30), trade(1, 10)],
        },
        Submission {
            hash: None,
            admitted_at: 0,
            ticket: 4,
            retry_id: Some([1; 16]),
            rows: vec![trade(2, 20)],
        },
    ]
}

fn policy() -> QueueOptions {
    QueueOptions {
        retention: Some(Duration::from_secs(60)),
        reorder: true,
        ..QueueOptions::default()
    }
}

#[test]
fn journal_and_raw_profiles_are_not_interchangeable() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("profiles");
    let mut opts = options();
    drop(Local.create_file(&path, &opts)?);
    assert!(matches!(open(&path, &opts), Err(Error::Unsupported)));
    let mut header = Header::buffered(&opts)?;
    opts.profile = header.profile.clone();
    assert!(matches!(Header::requested(&opts), Err(Error::Unsupported)));
    let mut bytes = header.encode()?;
    assert_eq!(bytes[98], 2);
    bytes[98] = 0;
    assert!(matches!(
        Header::decode(&bytes, true),
        Err(Error::Unsupported)
    ));
    header.profile.required_writers.clear();
    assert!(matches!(
        Header::decode(&header.encode()?, true),
        Err(Error::Unsupported)
    ));
    let mut opts = options();
    opts.schema.fields[0].codecs.push("lz4".into());
    opts.enable_page_codecs()?;
    assert!(matches!(create(&path, &opts), Err(Error::Unsupported)));
    Ok(())
}

#[test]
fn one_commit_keeps_logical_positions_and_retry_boundaries() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("trades");
    let mut opts = options();
    let file = create(&path, &opts)?;
    let first = publish(&file, group(), policy())?;
    assert_eq!(first[0].hash, hash(file.schema(), &group()[0].rows)?);
    assert_ne!(
        first[0].hash,
        hash(file.schema(), &[trade(1, 10), trade(3, 30)])?
    );
    assert_eq!(first[0].commit, 1);
    assert_eq!(first[1].commit, 1);
    let next = Submission {
        hash: None,
        admitted_at: 0,
        ticket: 10,
        retry_id: None,
        rows: vec![trade(4, 40)],
    };
    let second = publish(&file, vec![next], QueueOptions::default())?;
    drop(file);
    let (file, recovered) = open(&path, &opts)?;
    assert_eq!(file.state()?.maximum, Some(vec![Cell::U64(4)]));
    assert_eq!(recovered.len(), 3);
    for (a, b) in recovered.iter().zip(first.iter().chain(&second)) {
        assert_eq!(
            (a.ticket, a.commit, a.hash, a.retry_id, a.expires),
            (b.ticket, b.commit, b.hash, b.retry_id, b.expires)
        );
    }
    drop(file);
    assert!(matches!(
        Local.open_file(&path, &opts),
        Err(Error::Unsupported)
    ));
    opts.partition += 1;
    assert!(matches!(open(&path, &opts), Err(Error::ContractMismatch)));
    opts.partition -= 1;
    opts.storage.read_only = true;
    let file = Local.open_file(&path, &opts)?;
    let guard = file.snapshot()?;
    assert_eq!(file.indexes(&guard)?.pages.len(), 4);
    for (id, commit, op) in [(1_u64, 1, 1), (2, 1, 2), (3, 1, 0), (4, 2, 0)] {
        let version = file
            .get(&guard, &id.to_le_bytes().to_vec())?
            .unwrap()
            .version;
        assert_eq!((version.commit_seq, version.op_index), (commit, op));
    }
    let mut query = Query::all(file.schema());
    for index in [None, Some("full"), Some("pages")] {
        query.index = index.map(str::to_owned);
        let rows = file.read(&guard, &query)?.collect::<Result<Vec<_>>>()?;
        assert_eq!(
            rows,
            [trade(1, 10), trade(2, 20), trade(3, 30), trade(4, 40)]
        );
    }
    file.prepare_ordered(&guard)?;
    let mut cursor = file.stream_batches(&guard, &Query::all(file.schema()))?;
    assert_eq!(cursor.next_batch()?.unwrap().data.rows, 3);
    assert_eq!(cursor.next_batch()?.unwrap().data.rows, 1);
    assert!(cursor.next_batch()?.is_none());
    let report = Inspector::open(&path)?.execute(Command::Check, Mode::ReadOnly, false)?;
    assert!(report.iter().any(|d| d.message.contains("MPQ1")));
    Ok(())
}

fn payload(file: &Partition) -> Result<Vec<u8>> {
    let mut frames = file.frames(&file.snapshot()?)?;
    assert!(frames.advance()?);
    Ok(frames.payload().to_vec())
}

#[test]
fn hostile_lengths_positions_and_expiry_are_checked_before_page_access() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = create(&dir.path().join("bad-fields"), &options())?;
    publish(&file, group(), policy())?;
    let original = payload(&file)?;
    let schema = file.schema();
    let mut unkeyed = schema.clone();
    unkeyed.sort_key.clear();
    assert!(matches!(
        wire::Group::read(&unkeyed, &original),
        Err(Error::Corrupt)
    ));
    let read = |bytes: &[u8]| pages(&file.header, bytes).map(drop);
    let start = 24 + 2 * 68;
    for end in 0..start + 12 + 8 {
        assert!(matches!(read(&original[..end]), Err(Error::Corrupt)));
    }
    for (offset, value) in [
        (0, 0),
        (4, 2),
        (4, 0),
        (8, 0),
        (8, 4),
        (12, u32::MAX),
        (24, 0),
        (88, 0),
        (88, 1),
        (156, 2),
        (start, 2),
        (start, 3),
        (start + 12, 0),
        (start + 16, 2),
    ] {
        let mut bad = original.clone();
        bad[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
        assert!(matches!(read(&bad), Err(Error::Corrupt)), "offset {offset}");
    }
    for (start, end) in [(16, 24), (32, 40), (100, 108)] {
        let mut bad = original.clone();
        bad[start..end].fill(255);
        assert!(matches!(read(&bad), Err(Error::Corrupt)));
    }
    let mut bad = original;
    bad[32..40].fill(0);
    bad[100..108].fill(0);
    assert!(matches!(read(&bad), Err(Error::Corrupt)));
    assert!(matches!(
        frame_size(usize::MAX, 1, 1),
        Err(Error::Backpressure)
    ));
    assert!(matches!(
        frame_size(1, usize::MAX, 1),
        Err(Error::Backpressure)
    ));
    assert!(matches!(
        frame_size(1, 1, usize::MAX),
        Err(Error::Backpressure)
    ));
    assert_eq!(
        frame_size(data::encoded_size(schema, &[trade(1, 0)])?, 1, 1)?,
        24 + 68 + 4 + data::minimum_payload(schema)?
    );
    Ok(())
}

#[test]
fn valid_frame_digest_cannot_hide_a_bad_ledger() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let opts = options();
    let source = create(&dir.path().join("source"), &opts)?;
    publish(&source, group(), policy())?;
    let original = payload(&source)?;
    for (case, offset) in [56, 92, 108, 160].into_iter().enumerate() {
        let mut bad = original.clone();
        match offset {
            56 => bad[56] ^= 1,                  // retry hash
            92 => bad.copy_within(24..32, 92),   // duplicate ticket
            108 => bad.copy_within(40..56, 108), // duplicate retry ID
            _ => bad.swap(160, 164),             // wrong logical permutation
        }
        let path = dir.path().join(format!("case-{case}"));
        let file = create(&path, &opts)?;
        file.state()?.disk.append(&bad, 3)?;
        drop(file);
        assert!(matches!(open(&path, &opts), Err(Error::Corrupt)));
        assert!(matches!(
            Inspector::open(&path)?.execute(Command::Check, Mode::ReadOnly, false),
            Err(Error::Corrupt)
        ));
    }
    Ok(())
}

#[test]
fn retry_id_may_only_be_reused_after_expiry_and_tickets_never_repeat() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let opts = options();
    for (name, ticket, id) in [("ticket", 9, 2), ("retained", 12, 0)] {
        let path = dir.path().join(name);
        let file = create(&path, &opts)?;
        publish(&file, group(), policy())?;
        let next = Submission {
            hash: None,
            admitted_at: 0,
            ticket,
            retry_id: Some([id; 16]),
            rows: vec![trade(7, 70)],
        };
        publish(&file, vec![next], policy())?;
        drop(file);
        assert!(matches!(open(&path, &opts), Err(Error::Corrupt)));
    }
    Ok(())
}

#[test]
fn unpublished_tail_is_ignored_and_damaged_commit_never_falls_back() -> Result<()> {
    use std::io::{Seek, SeekFrom, Write};
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("crash");
    let opts = options();
    let file = create(&path, &opts)?;
    assert!(matches!(
        publish(&file, group(), QueueOptions::default()),
        Err(Error::ContractMismatch)
    ));
    assert_eq!(file.state()?.disk.generation(), 0);
    publish(&file, group(), policy())?;
    drop(file);
    let mut raw = std::fs::OpenOptions::new().write(true).open(&path)?;
    let committed = raw.seek(SeekFrom::End(0))?;
    raw.write_all(b"uncommitted")?;
    let (file, receipts) = open(&path, &opts)?;
    assert_eq!(receipts.len(), 2);
    drop(file);
    raw.seek(SeekFrom::Start(committed - 40))?;
    raw.write_all(&[255; 8])?;
    drop(raw);
    assert!(matches!(open(&path, &opts), Err(Error::Corrupt)));
    let mut reader = opts;
    reader.storage.read_only = true;
    let file = Local.open_file(&path, &reader)?;
    let guard = file.snapshot()?;
    assert!(matches!(
        file.read(&guard, &Query::all(file.schema())),
        Err(Error::Corrupt)
    ));
    assert!(matches!(file.indexes(&guard), Err(Error::Corrupt)));
    Ok(())
}

#[test]
fn stable_order_is_checked_even_for_equal_keys() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let opts = options();
    let file = create(&dir.path().join("ties"), &opts)?;
    let submission = Submission {
        hash: None,
        admitted_at: 0,
        ticket: 1,
        retry_id: Some([1; 16]),
        rows: vec![trade(1, 20), trade(1, 10)],
    };
    publish(&file, vec![submission], policy())?;
    let mut bad = payload(&file)?;
    bad.swap(92, 96);
    let frame = wire::Group::read(file.schema(), &bad)?;
    let rows = data::decode(file.schema(), frame.pages)?;
    assert_eq!(rows, [trade(1, 20), trade(1, 10)]);
    assert!(matches!(frame.restore(&[0], rows), Err(Error::Corrupt)));
    Ok(())
}

#[test]
fn rollback_after_retry_admission_preserves_a_valid_ledger() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("clock");
    let opts = options();
    let file = create(&path, &opts)?;
    let first = publish(&file, group(), policy())?;
    // Model an admission after expiry followed by a clock adjustment.
    let mut retry = group().remove(0);
    retry.ticket = 11;
    retry.hash = Some(first[0].hash);
    retry.admitted_at = first[0].expires;
    let second = publish(&file, vec![retry], policy())?;
    assert!(second[0].expires > first[0].expires);
    drop(file);
    let (_, recovered) = open(&path, &opts)?;
    assert_eq!(recovered.len(), 3);
    assert_eq!(recovered[2].ticket, 11);
    Ok(())
}

#[test]
fn variable_pages_are_lent_from_the_inner_frame_across_batch_boundaries() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("strings");
    let mut opts = options();
    opts.schema.fields[1].data_type.name = "utf8".into();
    opts.schema.fields[1].nullable = true;
    let file = create(&path, &opts)?;
    let mut rows = vec![vec![Cell::U64(0), Cell::Null]; 1024];
    let last = vec![Cell::U64(1), Cell::Utf8("tail".into())];
    rows.push(last.clone());
    let submission = Submission {
        ticket: 1,
        retry_id: None,
        rows,
        admitted_at: 0,
        hash: None,
    };
    publish(&file, vec![submission], QueueOptions::default())?;
    drop(file);
    let (file, _) = open(&path, &opts)?;
    let guard = file.snapshot()?;
    file.prepare_ordered(&guard)?;
    let query = Query::all(file.schema());
    let mut cursor = file.stream_batches(&guard, &query)?;
    assert_eq!(cursor.next_batch()?.unwrap().data.rows, 1024);
    let tail = cursor.next_batch()?.unwrap();
    assert_eq!(data::cell(&tail.data.columns[1].values, 0)?, last[1]);
    assert!(cursor.next_batch()?.is_none());
    assert_eq!(file.read(&guard, &query)?.next_back().unwrap()?, last);
    Ok(())
}

#[test]
fn malformed_frames_reach_every_reader_before_exposing_a_row() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut opts = options();
    let source = create(&dir.path().join("source"), &opts)?;
    publish(&source, group(), policy())?;
    let original = payload(&source)?;
    for (name, offset) in [("envelope", 0), ("pages", original.len() - 1)] {
        let path = dir.path().join(name);
        let mut bad = original.clone();
        bad[offset] ^= 1;
        opts.storage.read_only = false;
        let file = create(&path, &opts)?;
        file.state()?.disk.append(&bad, 3)?;
        drop(file);
        let recovered = open(&path, &opts).map(drop);
        assert!(
            matches!(recovered, Err(Error::Corrupt)),
            "{name}: {recovered:?}"
        );
        opts.storage.read_only = true;
        let file = Local.open_file(&path, &opts)?;
        let guard = file.snapshot()?;
        assert!(matches!(file.prepare_ordered(&guard), Err(Error::Corrupt)));
        assert!(matches!(file.indexes(&guard), Err(Error::Corrupt)));
        let mut query = Query::all(file.schema());
        for index in [None, Some("full"), Some("pages")] {
            query.index = index.map(str::to_owned);
            assert!(matches!(
                file.cursor(&guard, &query, &[]),
                Err(Error::Corrupt)
            ));
        }
        let foreign = source.snapshot()?;
        assert!(matches!(
            file.cursor(&foreign, &query, &[]),
            Err(Error::InvalidSnapshot)
        ));
        assert!(matches!(
            file.validate_query(&foreign, &query),
            Err(Error::InvalidSnapshot)
        ));
    }
    Ok(())
}

#[test]
fn journal_rejects_bad_descriptors_before_replaying_any_rows() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("descriptor");
    let mut opts = options();
    opts.schema.version = 0;
    assert!(matches!(open(&path, &opts), Err(Error::InvalidSchema)));
    opts.schema.version = 1;
    opts.schema.name = "x".repeat(1024 * 1024);
    assert!(matches!(create(&path, &opts), Err(Error::Unsupported)));
    assert!(!path.exists());
    let opts = options();
    let mut header = Header::buffered(&opts)?;
    header.profile.required_writers.clear();
    drop(Disk::create(&path, &header.encode()?)?);
    assert!(matches!(open(&path, &opts), Err(Error::Unsupported)));
    assert!(create(&path, &opts).is_err());
    Ok(())
}

#[test]
fn invalid_submissions_do_not_fence_subsequent_valid_publications() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = create(&dir.path().join("admission"), &options())?;
    for retention in [Duration::MAX, Duration::ZERO] {
        let config = QueueOptions {
            retention: Some(retention),
            ..policy()
        };
        assert!(matches!(
            publish(&file, group(), config),
            Err(Error::Unsupported)
        ));
    }
    for hash in [None, Some([0; 32])] {
        let mut bad = group();
        bad[1].hash = hash;
        bad[1].rows[0].clear();
        assert!(matches!(
            publish(&file, bad, policy()),
            Err(Error::ContractMismatch)
        ));
    }
    let first = publish(&file, group(), policy())?;
    assert_eq!(first[0].commit, 1);
    Ok(())
}

#[test]
fn reordered_frame_with_inverted_keys_is_rejected_on_recovery() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("inverted");
    let opts = options();
    let file = create(&path, &opts)?;
    publish(
        &file,
        group(),
        QueueOptions {
            reorder: false,
            ..policy()
        },
    )?;
    let mut bytes = payload(&file)?;
    bytes[4] = 1;
    let target = dir.path().join("tampered");
    let other = create(&target, &opts)?;
    other.state()?.disk.append(&bytes, 3)?;
    drop(other);
    assert!(matches!(open(&target, &opts), Err(Error::Corrupt)));
    Ok(())
}

#[test]
fn journal_overhead_counts_towards_the_physical_frame_limit() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut opts = options();
    opts.schema.fields[1].data_type.name = "binary".into();
    let file = create(&dir.path().join("limit"), &opts)?;
    let capacity = data::MAX_BYTES - data::minimum_payload(file.schema())?;
    let batch = Submission {
        ticket: 1,
        retry_id: Some([1; 16]),
        admitted_at: 0,
        hash: Some([0; 32]),
        rows: vec![vec![Cell::U64(1), Cell::Binary(vec![0; capacity])]],
    };
    assert!(matches!(
        publish(&file, vec![batch], policy()),
        Err(Error::Backpressure)
    ));
    assert_eq!(file.state()?.disk.generation(), 0);
    Ok(())
}

#[test]
fn ledger_counts_never_truncate_during_serialization() {
    if usize::BITS > 32 {
        let mut receipts = [Receipt {
            ticket: 1,
            retry_id: Some([0; 16]),
            commit: 0,
            hash: [0; 32],
            expires: 0,
        }];
        for (length, index) in [(usize::MAX, 0), (1, usize::MAX)] {
            assert!(matches!(
                wire::encode(&mut receipts, &[length], &[index], &[], policy(), 0),
                Err(Error::Backpressure)
            ));
        }
    }
}

#[test]
fn interrupted_build_and_truncation_do_not_grant_an_order_proof() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("interrupted");
    let file = create(&path, &options())?;
    publish(&file, group(), policy())?;
    let guard = file.snapshot()?;
    let poisoned = std::panic::catch_unwind(|| {
        let _lock = guard.cache.building.lock().unwrap();
        panic!("interrupted directory build");
    });
    assert!(poisoned.is_err());
    assert!(matches!(file.indexes(&guard), Err(Error::UnknownOutcome)));
    std::fs::OpenOptions::new()
        .write(true)
        .open(&path)?
        .set_len(0)?;
    assert!(matches!(file.prepare_ordered(&guard), Err(Error::Corrupt)));
    assert!(matches!(
        file.stream_batches(&guard, &Query::all(file.schema())),
        Err(Error::Unsupported)
    ));
    Ok(())
}

#[test]
fn malformed_grouped_payload_is_never_treated_as_journal_pages() -> Result<()> {
    use crate::{
        accelerators::{ColumnarWriter, IngestOrder, InsertOptions},
        write::Batch,
    };
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("codecs");
    let mut opts = options();
    opts.schema.fields[0].codecs.push("lz4".into());
    opts.enable_page_codecs()?;
    let file = Local.create_file(&path, &opts)?;
    file.state()?.disk.append(b"invalid grouped pages", 1)?;
    drop(file);
    let file = Local.open_file(&path, &opts)?;
    let guard = file.snapshot()?;
    let mut query = Query::all(file.schema());
    for index in [None, Some("full"), Some("pages")] {
        query.index = index.map(str::to_owned);
        assert!(matches!(file.read(&guard, &query), Err(Error::Corrupt)));
    }
    assert!(matches!(file.prepare_ordered(&guard), Err(Error::Corrupt)));
    let order = InsertOptions {
        order: IngestOrder::OrderedAppend,
        ..InsertOptions::default()
    };
    let columns = crate::engine::tests::trades::columns(&[2], &[20]);
    assert!(matches!(
        file.insert_columns(Batch::durable(vec![columns]), &order),
        Err(Error::Corrupt)
    ));
    Ok(())
}
