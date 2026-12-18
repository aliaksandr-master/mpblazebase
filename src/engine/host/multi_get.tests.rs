use super::*;

#[test]
fn mpr2_errors_are_distinct_from_misses_and_hits() {
    for (error, code) in [
        (Error::InvalidSchema, 1),
        (Error::ContractMismatch, 2),
        (Error::Unsupported, 3),
        (Error::Corrupt, 4),
        (Error::Conflict, 5),
        (Error::Backpressure, 6),
        (Error::OutOfSpace, 7),
        (Error::Sealed, 8),
        (Error::StaleOwner, 9),
        (Error::InvalidSnapshot, 10),
        (Error::UnknownOutcome, 11),
        (Error::Io(std::io::ErrorKind::BrokenPipe.into()), 12),
    ] {
        assert_eq!(TradeBridge::status(&error), code);
    }
}

#[test]
fn multi_get_keeps_hits_misses_and_conflicts_in_request_order() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("day");
    let host = TradeBridge::open(&path, false, true, false)?;
    let mut row = trade(None, None);
    row[4..12].copy_from_slice(&u64::MAX.to_le_bytes());
    call(&host, "insert", &row)?;
    for price in [1, 2] {
        call(&host, "insert", &trade(Some(price), None))?;
    }
    drop(host);
    let host = TradeBridge::open(&path, false, false, true)?;
    let ids = keys(&[u64::MAX, 0, u64::MAX, ID, 1, ID]);
    let mut expected = 6u32.to_le_bytes().to_vec();
    expected.push(255);
    expected.extend(&row);
    expected.extend([0, 255]);
    expected.extend(row);
    expected.extend([5, 0, 5]);
    assert_eq!(call(&host, "multi_get", &ids)?, expected);
    Ok(())
}

#[test]
fn multi_get_racing_an_insert_observes_one_snapshot() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let host = TradeBridge::open(&dir.path().join("day"), false, true, false)?;
    let ids = keys(&(0..128).chain(0..128).collect::<Vec<_>>());
    let before = call(&host, "multi_get", &ids)?;
    let gate = std::sync::Barrier::new(2);
    let during = std::thread::scope(|scope| {
        let writer = scope.spawn(|| {
            let rows = trades(128);
            gate.wait();
            call(&host, "insert", &rows)
        });
        gate.wait();
        let reply = call(&host, "multi_get", &ids);
        writer.join().unwrap()?;
        reply
    })?;
    let after = call(&host, "multi_get", &ids)?;
    assert_ne!(before, after);
    assert!(during == before || during == after);
    Ok(())
}

#[test]
fn multi_get_validates_request_before_lookup_and_accepts_both_limits() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let host = TradeBridge::open(&dir.path().join("day"), true, true, false)?;
    let mut truncated = keys(&[ID]);
    truncated.pop();
    for malformed in [
        vec![],
        vec![0; 3],
        vec![0; 5],
        vec![0; 12],
        vec![1, 0, 0, 0],
        truncated,
    ] {
        assert!(matches!(
            call(&host, "multi_get", &malformed),
            Err(Error::ContractMismatch)
        ));
    }
    for size in [8193u32, u32::MAX] {
        assert!(matches!(
            call(&host, "multi_get", &size.to_le_bytes()),
            Err(Error::Backpressure)
        ));
    }
    assert_eq!(call(&host, "multi_get", &keys(&[]))?, [0; 4]);
    call(&host, "insert", &trade(None, Some(4)))?;
    let mut hit = vec![255];
    hit.extend(call(&host, "get", &ID.to_le_bytes())?);
    assert_eq!(hit.len(), 58);
    let payload = keys(&vec![ID; 8192]);
    let mut expected = 8192u32.to_le_bytes().to_vec();
    expected.extend(hit.repeat(8192));
    assert_eq!(call(&host, "multi_get", &payload)?, expected);
    Ok(())
}
