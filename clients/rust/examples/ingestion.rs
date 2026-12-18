//! Share one owner, retry after reopen and compare strict and grouped publication.
mod trades;
use mpblaze_base::{
    Error, Result,
    accelerators::{ColumnarWriter, FileFactory, InsertOptions, RetryPolicy},
    concurrency::{Snapshot, Snapshots},
    engine::{Buffered, Cell, Guard, Local, QueueOptions, QueueTuning, Row},
    query::{Query, Reader},
    write::{AsyncWriter, Batch, Durability, Ordering, Status, Writer},
};
use std::{
    collections::VecDeque,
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

fn wide_row(id: u64, width: usize) -> Row {
    let mut row = trade(id, 100);
    row.resize(width, Cell::I64(100));
    row
}

// Poll status without promoting a request or introducing a barrier. Sampling
// gives an upper bound on the wait observed by a buffered caller.
fn observe(
    owner: &Buffered,
    pending: &mut VecDeque<(u64, Instant)>,
    waits: &mut Vec<u128>,
) -> Result<()> {
    while let Some(&(ticket, start)) = pending.front() {
        match Writer::status(owner, ticket)? {
            Status::Durable(_) => waits.push(start.elapsed().as_micros()),
            Status::Failed(error) => return Err(error),
            _ => break,
        }
        pending.pop_front();
    }
    Ok(())
}

fn compare(
    path: &Path,
    name: &str,
    workers: usize,
    requests: u64,
    rows: u64,
    width: usize,
) -> Result<()> {
    let mut opts = options();
    while opts.schema.fields.len() < width {
        let mut field = opts.schema.fields[1].clone();
        field.id =
            u32::try_from(opts.schema.fields.len() + 1).map_err(|_| Error::ContractMismatch)?;
        field.name = format!("price_{}", field.id);
        opts.schema.fields.push(field);
    }
    let config = QueueOptions {
        batch_rows: usize::try_from(rows.max(64)).map_err(|_| Error::ContractMismatch)?,
        queue_bytes: 128 << 20,
        max_delay: Duration::from_millis(5),
        ..QueueOptions::default()
    };
    let owner = if workers == 0 {
        Buffered::create(path, &opts, config)?
    } else {
        Buffered::create_tuned(
            path,
            &opts,
            config,
            QueueTuning {
                workers,
                idle_delay: Duration::from_micros(500),
            },
        )?
    };
    let mut waits = Vec::new();
    let mut pending = VecDeque::new();
    let start = Instant::now();
    for request in 0..requests {
        let operations = (request * rows..(request + 1) * rows)
            .map(|id| wide_row(id, width))
            .collect();
        let admitted = Instant::now();
        let ticket = Writer::accept(
            &owner,
            Batch {
                durability: Durability::Buffered,
                ..Batch::durable(operations)
            },
        )?;
        pending.push_back((ticket, admitted));
        observe(&owner, &mut pending, &mut waits)?;
        if name == "sparse" {
            while !pending.is_empty() {
                thread::sleep(Duration::from_micros(50));
                observe(&owner, &mut pending, &mut waits)?;
            }
        }
    }
    while !pending.is_empty() {
        thread::sleep(Duration::from_micros(50));
        observe(&owner, &mut pending, &mut waits)?;
    }
    let progress = Writer::barrier(&owner, requests)?;
    assert_eq!(progress.durable_through, Some(requests));
    let elapsed = start.elapsed().as_micros();
    waits.sort_unstable();
    let metrics = owner.pipeline_metrics()?;
    let guard = owner.snapshot()?;
    let count = requests * rows;
    let actual = owner
        .read(&guard, &Query::all(owner.schema()))?
        .collect::<Result<Vec<_>>>()?;
    assert!(
        actual
            .into_iter()
            .eq((0..count).map(|id| wide_row(id, width)))
    );
    println!(
        "{name} tuned={} workers={} width={width} rows={count} samples={} wait_p99_us={} durable_us={elapsed} rows_per_s={} commits={} publication_syncs={} peak_rows={} peak_reserved_bytes={} parallel={} page_reuses={} page_allocations={} cpu=external rss=external",
        workers != 0,
        workers.max(1),
        waits.len(),
        waits[(waits.len() * 99).div_ceil(100) - 1],
        u128::from(count) * 1_000_000 / elapsed.max(1),
        progress.durable,
        progress.durable * 2,
        metrics.peak_rows,
        metrics.peak_bytes,
        metrics.parallel,
        metrics.reused,
        progress.durable - metrics.reused
    );
    owner.shutdown()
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
    )?;
    for (name, requests, rows, width) in [
        ("sparse", 100, 1, 2),
        ("burst", 512, 1, 2),
        ("wide", 16, 4096, 16),
    ] {
        for &workers in if name == "wide" {
            &[0, 1, 2, 4, 8][..]
        } else {
            &[0, 1, 4][..]
        } {
            compare(
                &temp.path().join(format!("{name}-{workers}")),
                name,
                workers,
                requests,
                rows,
                width,
            )?;
        }
    }
    Ok(())
}

fn main() -> Result<()> {
    let mut args = std::env::args_os().skip(1);
    match args.next().as_deref().and_then(std::ffi::OsStr::to_str) {
        Some("create") => create(Path::new(&args.next().ok_or(Error::ContractMismatch)?)),
        Some("bench") => bench(),
        _ => Err(Error::Unsupported),
    }
}
