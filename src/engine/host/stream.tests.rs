use super::*;

fn start(host: &TradeBridge, limit: u32, timestamps: u8) -> Result<Vec<u8>> {
    let mut input = limit.to_le_bytes().to_vec();
    input.push(timestamps);
    call(host, "stream", &input)
}

#[test]
fn validate_before_admission_and_exclude_legacy_operations() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mutable = TradeBridge::open(&dir.path().join("mutable"), true, true, false)?;
    for name in ["stream", "resume", "cancel"] {
        assert!(matches!(call(&mutable, name, &[]), Err(Error::Unsupported)));
    }
    let file = TradeBridge::open(&dir.path().join("file"), false, true, false)?;
    for (limit, flag) in [(0, 0), (1023, 1), (8193, 1), (8192, 2)] {
        assert!(matches!(
            start(&file, limit, flag),
            Err(Error::ContractMismatch)
        ));
    }
    for payload in [&[][..], &[0; 6]] {
        assert!(matches!(
            call(&file, "stream", payload),
            Err(Error::ContractMismatch)
        ));
    }
    let empty = start(&file, 8192, 0)?;
    assert_eq!(empty.len(), 24);
    assert_eq!(&empty[..12], &[0; 12]);
    assert_eq!(&empty[12..16], &24u32.to_le_bytes());
    call(&file, "insert", &trades(8200))?;
    assert_eq!(call(&file, "scan", &[])?[0], 1);
    assert!(matches!(start(&file, 1024, 1), Err(Error::Conflict)));
    call(&file, "finish", &[])?;
    let first = start(&file, 8192, 0)?;
    assert_eq!(file.file.state()?.disk.reader_pins(), 1);
    assert_eq!(first.len(), 24 + 8192 * 24 + 1024);
    for name in ["scan", "next", "finish", "stream"] {
        assert!(matches!(call(&file, name, &[]), Err(Error::Conflict)));
    }
    for name in ["resume", "cancel"] {
        assert!(matches!(
            call(&file, name, &[]),
            Err(Error::ContractMismatch)
        ));
        assert!(matches!(
            call(&file, name, &[0; 8]),
            Err(Error::InvalidSnapshot)
        ));
    }
    assert_eq!(call(&file, "cancel", &first[..8])?, [] as [u8; 0]);
    assert_eq!(file.file.state()?.disk.reader_pins(), 0);
    assert!(matches!(
        call(&file, "resume", &first[..8]),
        Err(Error::InvalidSnapshot)
    ));
    assert_eq!(call(&file, "scan", &[])?[0], 1);
    Ok(())
}

#[test]
fn continuation_tokens_rotate_and_do_not_admit_later_writes() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("file");
    let file = TradeBridge::open(&path, false, true, false)?;
    let rows = trades(2048);
    call(&file, "insert", &rows)?;
    call(&file, "insert", &trade(None, None))?;
    let first = start(&file, 1024, 1)?;
    assert_eq!(&first[8..12], &1024u32.to_le_bytes());
    assert_eq!(&first[12..16], &32u32.to_le_bytes());
    assert_eq!(&first[24..24 + 8192], &rows[4..4 + 8192]);
    call(&file, "insert", &trade(Some(-2), None))?;
    let next = call(&file, "resume", &first[..8])?;
    assert_eq!(file.file.state()?.disk.reader_pins(), 1);
    assert_ne!(&first[..8], &next[..8]);
    assert_eq!(&next[24..24 + 8192], &rows[4 + 8192..4 + 16384]);
    for name in ["resume", "cancel"] {
        assert!(matches!(
            call(&file, name, &first[..8]),
            Err(Error::InvalidSnapshot)
        ));
    }
    let last = call(&file, "resume", &next[..8])?;
    assert_eq!(file.file.state()?.disk.reader_pins(), 0);
    assert_eq!(&last[..8], &[0; 8]);
    assert_eq!(&last[24..], &trade(None, None)[4..]);
    assert!(matches!(
        call(&file, "resume", &next[..8]),
        Err(Error::InvalidSnapshot)
    ));
    let full = start(&file, 8192, 1)?;
    assert_eq!(&full[..8], &[0; 8]);
    assert_eq!(&full[24..], &call(&file, "scan", &[])?[5..]);
    let unfinished = start(&file, 1024, 0)?;
    assert_ne!(&unfinished[..8], &[0; 8]);
    drop(file);
    let reopened = TradeBridge::open(&path, false, false, false)?;
    assert!(matches!(
        call(&reopened, "cancel", &unfinished[..8]),
        Err(Error::InvalidSnapshot)
    ));
    Ok(())
}

#[test]
fn late_corruption_and_inversions_release_the_pin() -> Result<()> {
    for corrupt in [false, true] {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("file");
        let file = TradeBridge::open(&path, false, true, false)?;
        call(&file, "insert", &trade(Some(2), None))?;
        call(&file, "insert", &trades(8))?;
        drop(file);
        if corrupt {
            let mut bytes = std::fs::read(&path)?;
            let changed = bytes.len() - 33;
            bytes[changed] ^= 1;
            std::fs::write(&path, bytes)?;
        }
        let reader = TradeBridge::open(&path, false, false, true)?;
        let first = start(&reader, 1024, 1)?;
        assert_eq!(&first[24..], &trade(Some(2), None)[4..]);
        let error = call(&reader, "resume", &first[..8]);
        assert_eq!(reader.file.state()?.disk.reader_pins(), 0);
        if corrupt {
            assert!(matches!(error, Err(Error::Corrupt)));
            assert!(matches!(call(&reader, "scan", &[]), Err(Error::Corrupt)));
        } else {
            assert!(matches!(error, Err(Error::ContractMismatch)));
            assert_eq!(&call(&reader, "scan", &[])?[5..13], &[0; 8]);
        }
        assert!(matches!(
            call(&reader, "cancel", &first[..8]),
            Err(Error::InvalidSnapshot)
        ));
    }
    Ok(())
}

#[test]
fn frame_pin_prevents_reuse_until_the_reader_releases_it() -> Result<()> {
    use crate::{
        compaction::{Control, Policy},
        engine::tests::trades,
    };
    let dir = tempfile::tempdir()?;
    let mut options = trades::options();
    options.enable_compaction()?;
    let file = Local.create_file(&dir.path().join("banks"), &options)?;
    file.accept(Batch::durable(vec![trades::trade(1, 2)]))?;
    // Exercise the underlying Frames owner with a profile that recycles banks.
    let pinned = file.frames(&file.snapshot()?)?;
    file.compact(7, Policy::Manual)?;
    assert!(matches!(
        file.compact(7, Policy::Manual),
        Err(Error::Backpressure)
    ));
    drop(pinned);
    file.compact(7, Policy::Manual)?;
    Ok(())
}

#[test]
fn poisoned_session_or_publisher_fails_closed() -> Result<()> {
    fn poison<T>(lock: &Mutex<T>) {
        assert!(
            std::panic::catch_unwind(|| {
                let _guard = lock.lock().unwrap();
                panic!("simulated interruption");
            })
            .is_err()
        );
    }
    let dir = tempfile::tempdir()?;
    let host = TradeBridge::open(&dir.path().join("owner"), false, true, false)?;
    poison(&host.file.state);
    for (name, data) in [
        ("scan", &[][..]),
        ("stream", &[0, 4, 0, 0, 0]),
        ("sync", &[]),
        ("get", &ID.to_le_bytes()),
        ("multi_get", &keys(&[ID])),
        ("total", &[]),
    ] {
        assert!(
            matches!(call(&host, name, data), Err(Error::UnknownOutcome)),
            "{name}"
        );
    }
    let other = TradeBridge::open(&dir.path().join("cursor"), false, true, false)?;
    poison(&other.cursor);
    for name in ["scan", "stream", "finish", "resume", "cancel"] {
        assert!(matches!(
            call(&other, name, &[]),
            Err(Error::InvalidSnapshot)
        ));
    }
    Ok(())
}

#[test]
fn a_malformed_point_cannot_be_encoded_as_a_trade() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let host = TradeBridge::open(&dir.path().join("layout"), false, true, false)?;
    for row in [vec![], vec![Cell::U64(ID), Cell::I64(7), Cell::I64(NS)]] {
        let hit = Versioned {
            row,
            version: Version {
                revision: 1,
                commit_seq: 1,
                op_index: 0,
            },
        };
        assert!(matches!(
            host.encode_hit(&mut Vec::new(), &hit),
            Err(Error::Corrupt)
        ));
    }
    Ok(())
}
