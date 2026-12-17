//! Run with an unused path. The file is kept for inspection or a second build.
mod trades;

use mpblaze_base::{
    Result,
    accelerators::{BatchCursor, ColumnarReader, ColumnarWriter, FileFactory, InsertOptions},
    concurrency::Snapshots,
    engine::Local,
    query::{Query, Reader},
    write::{Batch, Status, Writer},
};
use std::path::PathBuf;
use trades::{columns, options, trade};

fn main() -> Result<()> {
    let path = PathBuf::from(
        std::env::args_os()
            .nth(1)
            .unwrap_or_else(|| "trades.mpart".into()),
    );
    let settings = options();
    let query = Query::all(&settings.schema);
    let first = vec![trade(7, 100), trade(7, 105)];
    let expected = vec![trade(3, 92), trade(7, 100), trade(7, 105), trade(9, 111)];
    {
        let file = Local.create_file(&path, &settings)?;
        let ticket = file.accept(Batch::durable(first.clone()))?;
        assert!(matches!(file.status(ticket)?, Status::Durable(1)));
        let snapshot = file.snapshot()?;
        file.prepare_ordered(&snapshot)?;
        let mut stream = file.stream_batches(&snapshot, &query)?;
        assert_eq!(stream.next_batch()?.map(|batch| batch.data.rows), Some(2));
        assert!(stream.next_batch()?.is_none());
        let next = file.insert_columns(
            Batch::durable(vec![columns(&[9, 3], &[111, 92])]),
            &InsertOptions::default(),
        )?;
        assert!(file.force_sync()?.durable_through >= Some(next));
        assert_eq!(
            file.read(&snapshot, &query)?.collect::<Result<Vec<_>>>()?,
            first
        );
        let latest = file.snapshot()?;
        let mut batches = file.scan_batches(&latest, &query, &[])?;
        assert_eq!(batches.next_batch()?.map(|b| b.data.rows), Some(4));
        assert!(batches.next_batch()?.is_none());
    }
    let file = Local.open_file(&path, &settings)?;
    let snapshot = file.snapshot()?;
    let rows = file.read(&snapshot, &query)?.collect::<Result<Vec<_>>>()?;
    assert_eq!(rows, expected);
    println!("{rows:?}");
    Ok(())
}
