use crate::common::{columns, options, trade};
use mpblaze_base::{
    Error, Result,
    accelerators::{ColumnarWriter, FileFactory, InsertOptions, ReorderWindow, RetryPolicy},
    concurrency::{Snapshot, Snapshots},
    engine::{Buffered, Local, QueueOptions, Row},
    query::{AsyncReader, AsyncRows, Query, Reader},
    write::{AsyncWriter, Batch, Durability, Ordering, Status, Writer},
};
use std::{
    future::{Future, poll_fn},
    pin::{Pin, pin},
    sync::Arc,
    task::{Context, Poll, Wake, Waker},
    thread,
    time::{Duration, Instant},
};

const WINDOW: Duration = Duration::from_secs(60);

fn config() -> QueueOptions {
    QueueOptions {
        retention: Some(WINDOW),
        max_delay: WINDOW,
        reorder: true,
        ..QueueOptions::default()
    }
}

fn batch(id: u8, durability: Durability) -> Batch<Row> {
    Batch {
        retry_id: Some([id; 16]),
        ordering: Ordering::Unordered,
        operations: vec![trade(id.into(), 99)],
        durability,
    }
}

struct Notify(thread::Thread);
impl Wake for Notify {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

fn wait<T>(future: impl Future<Output = T>) -> T {
    let waker = Waker::from(Arc::new(Notify(thread::current())));
    let mut cx = Context::from_waker(&waker);
    let mut pending = pin!(future);
    let start = Instant::now();
    loop {
        if let Poll::Ready(value) = pending.as_mut().poll(&mut cx) {
            return value;
        }
        let remaining = Duration::from_secs(10).saturating_sub(start.elapsed());
        assert!(!remaining.is_zero(), "missing wakeup");
        thread::park_timeout(remaining);
    }
}

#[test]
fn overtake_and_delayed_poll() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Buffered::create(&dir.path().join("log"), &options(), config())?;
    let one = Writer::accept(&file, batch(1, Durability::Buffered))?;
    let two = wait(AsyncWriter::accept(&file, batch(2, Durability::Durable)))?;
    assert_eq!((one, two), (1, 2));
    assert!(matches!(file.status(one)?, Status::Accepted));
    assert!(matches!(file.status(two)?, Status::Durable(1)));
    assert_eq!(file.metrics()?.barrier_lag, 2);
    let guard = file.snapshot()?;
    let sync = AsyncWriter::force_sync(&file);
    drop(AsyncWriter::accept(&file, batch(3, Durability::Buffered)));
    assert_eq!(wait(sync)?.durable_through, Some(two));
    assert!(matches!(file.status(3)?, Status::Accepted));
    assert_eq!(Writer::force_sync(&file)?.durable_through, Some(3));
    let query = Query::all(file.schema());
    assert_eq!(
        Reader::read(&file, &guard, &query)?.collect::<Result<Vec<_>>>()?,
        [trade(2, 99)]
    );
    let mut stream = AsyncReader::read(&file, &guard, &query)?;
    let mut next = || wait(poll_fn(|cx| Pin::new(&mut stream).poll_next(cx))).transpose();
    assert_eq!(next()?, Some(trade(2, 99)));
    assert_eq!(next()?, None);
    let key = 2u64.to_le_bytes().to_vec();
    let found = wait(AsyncReader::get(&file, &guard, &key))?.ok_or(Error::Corrupt)?;
    assert_eq!(found.version.commit_seq, 1);
    assert_eq!(
        found.row,
        Reader::get(&file, &guard, &key)?.ok_or(Error::Corrupt)?.row
    );
    let other = Buffered::create(&dir.path().join("other"), &options(), config())?;
    assert!(matches!(
        AsyncReader::read(&other, &guard, &query),
        Err(Error::InvalidSnapshot)
    ));
    assert!(matches!(
        wait(AsyncReader::get(&other, &guard, &key)),
        Err(Error::InvalidSnapshot)
    ));
    let mut invalid = query;
    invalid.projection.clear();
    assert!(matches!(
        AsyncReader::read(&file, &guard, &invalid),
        Err(Error::ContractMismatch)
    ));
    assert_eq!(file.snapshot()?.generation(), 3);
    Ok(())
}

#[test]
fn concurrent_retry_and_reopen() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("log");
    let file = Buffered::create(&path, &options(), config())?;
    let start = std::sync::Barrier::new(8);
    thread::scope(|scope| -> Result<()> {
        let producers = (0..8)
            .map(|_| {
                scope.spawn(|| {
                    start.wait();
                    Writer::accept(&file, batch(42, Durability::Committed))
                })
            })
            .collect::<Vec<_>>();
        for producer in producers {
            assert_eq!(producer.join().map_err(|_| Error::UnknownOutcome)??, 1);
        }
        Ok(())
    })?;
    assert_eq!(file.metrics()?.retry_hits, 7);
    assert!(Buffered::open(&path, &options(), config()).is_err());
    file.shutdown()?;
    drop(file);
    let file = Buffered::open(&path, &options(), config())?;
    assert_eq!(Writer::accept(&file, batch(42, Durability::Durable))?, 1);
    let mut replay = batch(42, Durability::Buffered);
    replay.operations[0] = trade(42, 100);
    assert!(matches!(
        Writer::accept(&file, replay),
        Err(Error::Conflict)
    ));
    assert_eq!(file.metrics()?.conflicts, 1);
    assert_eq!(file.snapshot()?.generation(), 1);
    Ok(())
}

fn make(prices: &[i64]) -> Batch<mpblaze_base::accelerators::ColumnarBatch<'_>> {
    Batch {
        retry_id: Some([1; 16]),
        durability: Durability::Buffered,
        ordering: Ordering::Ordered,
        operations: vec![columns(&[14, 9], prices), columns(&[13], &[3])],
    }
}

#[test]
fn column_policy_and_ownership() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("log");
    let config = config();
    let file = Buffered::create(&path, &options(), config)?;
    let mut prices = [1, 2];
    let mut policy = InsertOptions::default();
    assert!(matches!(
        file.insert_columns(make(&prices), &policy),
        Err(Error::Unsupported)
    ));
    policy.retry = RetryPolicy::Deduplicate { retention: WINDOW };
    assert!(matches!(
        file.insert_columns(make(&prices), &policy),
        Err(Error::Unsupported)
    ));
    policy.reorder = Some(ReorderWindow {
        max_rows: config
            .batch_rows
            .try_into()
            .map_err(|_| Error::InvalidSchema)?,
        max_bytes: config
            .queue_bytes
            .try_into()
            .map_err(|_| Error::InvalidSchema)?,
        delay_limit: config.max_delay,
    });
    let ticket = file.insert_columns(make(&prices), &policy)?;
    prices.fill(0);
    assert_eq!(Writer::barrier(&file, ticket)?.durable_through, Some(1));
    let snap = file.snapshot()?;
    let query = Query::all(file.schema());
    assert_eq!(
        Reader::read(&file, &snap, &query)?.collect::<Result<Vec<_>>>()?,
        [trade(9, 2), trade(13, 3), trade(14, 1)]
    );
    let key = 9u64.to_le_bytes().to_vec();
    assert_eq!(
        Reader::get(&file, &snap, &key)?
            .ok_or(Error::Corrupt)?
            .version
            .op_index,
        1
    );
    assert!(matches!(
        file.insert_columns(make(&prices), &policy),
        Err(Error::Conflict)
    ));
    let raw = Buffered::create(
        &dir.path().join("raw"),
        &options(),
        QueueOptions {
            batch_rows: 1,
            ..QueueOptions::default()
        },
    )?;
    assert!(matches!(
        raw.insert_columns(
            Batch::durable(vec![columns(&[1, 2], &prices)]),
            &InsertOptions::default()
        ),
        Err(Error::Backpressure)
    ));
    Ok(())
}

#[test]
fn invalid_options_do_not_create_files() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("log");
    let valid = config();
    for invalid in [
        QueueOptions {
            queue_bytes: 0,
            ..valid
        },
        QueueOptions {
            batch_rows: 0,
            ..valid
        },
        QueueOptions {
            max_delay: Duration::ZERO,
            ..valid
        },
        QueueOptions {
            max_delay: Duration::MAX,
            ..valid
        },
        QueueOptions {
            max_waiters: 0,
            ..valid
        },
        QueueOptions {
            retention: Some(Duration::ZERO),
            ..valid
        },
        QueueOptions {
            retention: Some(Duration::MAX),
            ..valid
        },
    ] {
        assert!(matches!(
            Buffered::create(&path, &options(), invalid),
            Err(Error::ContractMismatch)
        ));
        assert!(!path.try_exists()?);
    }
    let mut opts = options();
    opts.schema.sort_key.clear();
    assert!(matches!(
        Buffered::create(&path, &opts, valid),
        Err(Error::ContractMismatch)
    ));
    assert!(!path.try_exists()?);
    Ok(())
}

#[test]
fn abrupt_exit() -> Result<()> {
    const CHILD: &str = "MPB_INGEST_CRASH_FILE";
    if let Some(path) = std::env::var_os(CHILD) {
        let file = Buffered::create(std::path::Path::new(&path), &options(), config())?;
        Writer::accept(&file, batch(1, Durability::Buffered))?;
        Writer::accept(&file, batch(2, Durability::Durable))?;
        // Simulate losing the response without running shutdown or destructors.
        std::process::exit(73);
    }
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("log");
    let result = std::process::Command::new(std::env::current_exe()?)
        .args(["--exact", "ingestion::abrupt_exit"])
        .env(CHILD, &path)
        .status()?;
    assert_eq!(result.code(), Some(73));
    {
        let file = Buffered::open(&path, &options(), config())?;
        assert!(matches!(file.status(1), Err(Error::Conflict)));
        assert_eq!(file.metrics()?.durable_through, 0);
        assert!(matches!(
            Writer::force_sync(&file),
            Err(Error::UnknownOutcome)
        ));
        assert!(matches!(
            wait(AsyncWriter::barrier(&file, 2)),
            Err(Error::UnknownOutcome)
        ));
        assert_eq!(Writer::accept(&file, batch(2, Durability::Durable))?, 2);
        assert_eq!(file.snapshot()?.generation(), 1);
        assert_eq!(Writer::accept(&file, batch(1, Durability::Buffered))?, 3);
    }
    assert!(matches!(
        Local.open_file(&path, &options()),
        Err(Error::Unsupported)
    ));
    let mut read = options();
    read.storage.read_only = true;
    let file = Local.open_file(&path, &read)?;
    let guard = file.snapshot()?;
    assert_eq!(
        file.read(&guard, &Query::all(file.schema()))?
            .collect::<Result<Vec<_>>>()?,
        [trade(1, 99), trade(2, 99)]
    );
    Ok(())
}

#[test]
fn damaged_snapshot_errors_once_on_both_paths() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("log");
    let file = Buffered::create(&path, &options(), QueueOptions::default())?;
    assert!(Buffered::create(&path, &options(), QueueOptions::default()).is_err());
    let invalid = Batch::durable(vec![columns(&[42], &[])]);
    assert!(matches!(
        file.insert_columns(invalid, &InsertOptions::default()),
        Err(Error::ContractMismatch)
    ));
    file.insert_columns(
        Batch::durable(vec![columns(&[42], &[2])]),
        &InsertOptions::default(),
    )?;
    let guard = file.snapshot()?;
    let query = Query::all(file.schema());
    let raw = std::fs::OpenOptions::new().write(true).open(&path)?;
    raw.set_len(raw.metadata()?.len() - 1)?;
    assert!(Reader::read(&file, &guard, &query).is_err());
    let mut stream = AsyncReader::read(&file, &guard, &query)?;
    let mut next = || wait(poll_fn(|cx| Pin::new(&mut stream).poll_next(cx)));
    assert!(matches!(next(), Some(Err(_))));
    assert!(next().is_none());
    assert!(
        wait(AsyncReader::get(
            &file,
            &guard,
            &42u64.to_le_bytes().to_vec()
        ))
        .is_err()
    );
    Ok(())
}

#[test]
fn independent_partitions_keep_separate_cutoffs_and_ids() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut second = options();
    second.partition += 1;
    let a = Buffered::create(&dir.path().join("a"), &options(), config())?;
    let b = Buffered::create(&dir.path().join("b"), &second, config())?;
    thread::scope(|scope| -> Result<()> {
        let pending = scope.spawn(|| Writer::accept(&a, batch(4, Durability::Buffered)));
        let mut other = batch(4, Durability::Durable);
        other.operations[0] = trade(4, 500);
        assert_eq!(Writer::accept(&b, other)?, 1);
        assert_eq!(pending.join().map_err(|_| Error::UnknownOutcome)??, 1);
        Ok(())
    })?;
    assert_eq!(Writer::force_sync(&b)?.durable_through, Some(1));
    assert_eq!(a.snapshot()?.generation(), 0);
    assert_eq!(a.metrics()?.pending_rows, 1);
    a.shutdown()?;
    assert_eq!(a.snapshot()?.generation(), 1);
    Ok(())
}

#[test]
fn scoped_capabilities_and_indexed_readers_agree() -> Result<()> {
    use mpblaze_base::accelerators::{
        BatchCursor, Capabilities, Capability, ColumnarReader, IndexedReader, MultiGet,
    };
    let dir = tempfile::tempdir()?;
    let file = Buffered::create(&dir.path().join("log"), &options(), config())?;
    file.negotiate(&[
        Capability::RetryDeduplication,
        Capability::LateRuns,
        Capability::MultiGet,
        Capability::BatchScan,
    ])?;
    assert!(matches!(
        file.negotiate(&[Capability::OrderedAppend]),
        Err(Error::Unsupported)
    ));
    assert_eq!(file.file_profile()?.required_readers[0].id, 0x4d50_5131);
    Writer::accept(&file, batch(1, Durability::Durable))?;
    let guard = file.snapshot()?;
    assert_eq!(file.indexes(&guard)?.scope.generation, 1);
    let mut cursor = file.scan_batches(&guard, &Query::all(file.schema()), &[])?;
    assert_eq!(cursor.next_batch()?.ok_or(Error::Corrupt)?.data.rows, 1);
    let keys = [1u64, 2].map(|i| i.to_le_bytes().to_vec());
    let mut matches = file.multi_get(&guard, &keys)?;
    assert!(matches.remove(1)?.is_none());
    assert_eq!(matches.remove(0)?.ok_or(Error::Corrupt)?.row, trade(1, 99));
    Ok(())
}

#[test]
fn async_reuses_the_pinned_index_after_unrelated_page_damage() -> Result<()> {
    use mpblaze_base::accelerators::IndexedReader;
    use std::os::unix::fs::FileExt;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("warm");
    let file = Buffered::create(&path, &options(), config())?;
    for id in [1, 2] {
        Writer::accept(&file, batch(id, Durability::Durable))?;
    }
    let guard = file.snapshot()?;
    let offset = file.indexes(&guard)?.pages[3].block.offset;
    let raw = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)?;
    let mut byte = [0];
    raw.read_exact_at(&mut byte, offset)?;
    raw.write_all_at(&[byte[0] ^ 1], offset)?;
    let key = 1u64.to_le_bytes().to_vec();
    let found = Reader::get(&file, &guard, &key)?.ok_or(Error::Corrupt)?;
    assert_eq!(
        found.row,
        wait(AsyncReader::get(&file, &guard, &key))?
            .ok_or(Error::Corrupt)?
            .row
    );
    let mut query = Query::all(file.schema());
    query.limit = Some(1);
    let mut stream = AsyncReader::read(&file, &guard, &query)?;
    assert_eq!(
        wait(poll_fn(|cx| Pin::new(&mut stream).poll_next(cx))).transpose()?,
        Some(found.row)
    );
    let bad = 2u64.to_le_bytes().to_vec();
    assert!(matches!(
        wait(AsyncReader::get(&file, &guard, &bad)),
        Err(Error::Corrupt)
    ));
    assert!(matches!(
        Reader::get(&file, &guard, &bad),
        Err(Error::Corrupt)
    ));
    Ok(())
}
