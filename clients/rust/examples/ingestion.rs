//! Share one owner, retry after reopen and compare strict and grouped publication.
mod trades;
use mpblaze_base::{
    Error, Result,
    accelerators::{ColumnarWriter, FileFactory, InsertOptions, RetryPolicy},
    concurrency::{Snapshot, Snapshots},
    engine::{Buffered, Guard, Local, QueueOptions, Row},
    query::{Query, Reader},
    write::{AsyncWriter, Batch, Durability, Ordering, Writer},
};
use std::{
    path::Path,
    thread,
    time::{Duration, Instant},
};
use trades::{columns, options, trade};

fn identified(id: u8, durability: Durability) -> Batch<Row> {
    Batch {
        retry_id: Some([id; 16]),
        ordering: Ordering::Unordered,
        operations: vec![trade(id.into(), 100)],
        durability,
    }
}

fn create(path: &Path) -> Result<()> {
    let retention = Duration::from_secs(3600);
    let config = QueueOptions {
        max_delay: Duration::from_secs(10),
        retention: Some(retention),
        ..QueueOptions::default()
    };
    let owner = Buffered::create(path, &options(), config)?;
    let first = Writer::accept(&owner, identified(1, Durability::Buffered))?;
    let second = thread::scope(|scope| {
        scope
            .spawn(|| Writer::accept(&owner, identified(2, Durability::Durable)))
            .join()
            .map_err(|_| Error::UnknownOutcome)?
    })?;
    // Admission and cutoff capture happen when called. Even an unpolled
    // future can be dropped without revoking the accepted request.
    drop(AsyncWriter::force_sync(&owner));
    drop(AsyncWriter::accept(
        &owner,
        identified(3, Durability::Buffered),
    ));
    let through = Writer::barrier(&owner, second)?.durable_through;
    assert!(through.is_some_and(|ticket| ticket >= first && ticket >= second));
    owner.shutdown()?;
    drop(owner);

    let owner = Buffered::open(path, &options(), config)?;
    let policy = InsertOptions {
        retry: RetryPolicy::Deduplicate { retention },
        ..InsertOptions::default()
    };
    let replay = Batch {
        retry_id: Some([2; 16]),
        ..Batch::durable(vec![columns(&[2], &[100])])
    };
    assert_eq!(owner.insert_columns(replay, &policy)?, second);
    let guard = owner.snapshot()?;
    let rows = owner
        .read(&guard, &Query::all(owner.schema()))?
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(rows, [1, 2, 3].map(|id| trade(id, 100)));
    println!(
        "rows={} generation={} {:?}",
        rows.len(),
        guard.generation(),
        owner.metrics()?
    );
    owner.shutdown()
}

fn run(
    name: &str,
    path: &Path,
    file: &(impl Writer<Operation = Row> + for<'a> Reader<Row = Row, Guard<'a> = Guard<'a>> + 'static),
    durability: fn() -> Durability,
) -> Result<()> {
    const COUNT: u64 = 256;
    let query = Query::all(&options().schema);
    let start = Instant::now();
    for id in 0..COUNT {
        file.accept(Batch {
            durability: durability(),
            ..Batch::durable(vec![trade(id, 100)])
        })?;
    }
    let admitted = start.elapsed();
    assert_eq!(file.force_sync()?.durable_through, Some(COUNT));
    let durable = start.elapsed();
    let scan = Instant::now();
    let guard = file.snapshot()?;
    let rows = file.read(&guard, &query)?.collect::<Result<Vec<_>>>()?;
    let read = scan.elapsed();
    assert!(rows.into_iter().eq((0..COUNT).map(|id| trade(id, 100))));
    println!(
        "{name} rows={COUNT} commits={} admitted_us={} durable_us={} read_us={} bytes={}",
        guard.generation(),
        admitted.as_micros(),
        durable.as_micros(),
        read.as_micros(),
        path.metadata()?.len()
    );
    file.shutdown()
}

fn bench() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let strict = temp.path().join("strict");
    let queue = temp.path().join("queue");
    run(
        "strict",
        &strict,
        &Local.create_file(&strict, &options())?,
        || Durability::Durable,
    )?;
    let config = QueueOptions {
        batch_rows: 64,
        max_delay: Duration::from_secs(1),
        ..QueueOptions::default()
    };
    run(
        "buffered",
        &queue,
        &Buffered::create(&queue, &options(), config)?,
        || Durability::Buffered,
    )
}

fn main() -> Result<()> {
    let mut args = std::env::args_os().skip(1);
    match args.next().as_deref().and_then(std::ffi::OsStr::to_str) {
        Some("create") => create(Path::new(&args.next().ok_or(Error::ContractMismatch)?)),
        Some("bench") => bench(),
        _ => Err(Error::Unsupported),
    }
}
