use super::*;
use crate::{
    accelerators::FileFactory,
    engine::{Local, TradeBridge, tests::trades},
    write::{Batch, Writer},
};

const REQUEST: [u8; 5] = [0, 4, 0, 0, 1];

#[test]
fn inconsistent_remaining_rows_never_produce_a_page() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("rows"), &TradeBridge::options(false))?;
    let row = vec![Cell::U64(7), Cell::I128(1), Cell::I64(4)];
    file.accept(Batch::durable(vec![row.clone(), row]))?;
    for remaining in [0, 1, 3] {
        let mut cursor = Stream::open(&file, &[0, 8, 0, 0, 1])?;
        cursor.remaining = remaining;
        assert!(matches!(cursor.read(&file), Err(Error::Corrupt)));
    }
    // A changed file length before the first read invalidates the pinned prefix.
    std::fs::OpenOptions::new()
        .write(true)
        .open(dir.path().join("rows"))?
        .set_len(0)?;
    assert!(matches!(Stream::open(&file, &REQUEST), Err(Error::Corrupt)));
    Ok(())
}

#[test]
fn refuse_a_different_layout_and_exhausted_token_space() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let wrong = Local.create_file(&dir.path().join("other"), &trades::options())?;
    wrong.accept(Batch::durable(vec![trades::trade(2, 20)]))?;
    let mut session = Session::default();
    assert!(matches!(
        session.invoke(&wrong, "stream", &REQUEST),
        Err(Error::Corrupt)
    ));
    let file = Local.create_file(&dir.path().join("trades"), &TradeBridge::options(false))?;
    let row = vec![Cell::U64(7), Cell::Null, Cell::I64(1)];
    for _ in 0..2 {
        file.accept(Batch::durable(vec![row.clone()]))?;
    }
    session.token = u64::MAX;
    assert!(matches!(
        session.invoke(&file, "stream", &REQUEST),
        Err(Error::Backpressure)
    ));
    assert_eq!(file.state()?.disk.reader_pins(), 0);
    assert!(matches!(
        session.invoke(&file, "resume", &u64::MAX.to_le_bytes()),
        Err(Error::InvalidSnapshot)
    ));
    Ok(())
}
