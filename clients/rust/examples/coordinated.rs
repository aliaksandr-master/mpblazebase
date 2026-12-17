//! Run with make example-coordinated ROOT=writers or make bench-coordinated.
pub mod trades;
use mpblaze_base::{
    Error, Result,
    engine::{Buffered, LocalAuthority, QueueOptions, RemoteWriter},
    process::Profile,
    write::{Batch, Durability, Ordering, Writer},
};
use std::{
    fs::{self, DirBuilder},
    os::unix::fs::{DirBuilderExt, PermissionsExt},
    path::Path,
    thread,
    time::{Duration, Instant},
};

fn config() -> QueueOptions {
    QueueOptions {
        retention: Some(Duration::from_secs(300)),
        max_delay: Duration::from_secs(10),
        ..QueueOptions::default()
    }
}
fn start(root: &Path) -> Result<LocalAuthority> {
    let path = root.join("journal.mpart");
    let profile = Profile::MultiProcess {
        coordinator: LocalAuthority::NAME.into(),
    };
    LocalAuthority::create(
        &path,
        &root.join("s"),
        &trades::options(),
        config(),
        &profile,
        &LocalAuthority::capabilities(&path)?,
    )
}
fn example(root: &Path) -> Result<()> {
    let authority = start(root)?;
    let path = root.join("s");
    let connect = || RemoteWriter::connect(&path, &trades::options());
    let a = connect()?;
    let b = connect()?;
    let ticket = a.accept([1; 16], &[trades::trade(42, 100)])?;
    assert_eq!(b.barrier(ticket)?, 1);
    let snapshot = b.snapshot()?;
    b.accept([2; 16], &[trades::trade(42, 200)])?;
    let next = authority.handoff(a.epoch())?;
    assert!(matches!(a.force_sync(), Err(Error::StaleOwner)));
    let fresh = connect()?;
    let retry = fresh.accept([2; 16], &[trades::trade(42, 200)])?;
    assert_eq!(fresh.barrier(retry)?, 2);
    assert_eq!(snapshot.rows, [trades::trade(42, 100)]);
    let current = fresh.snapshot()?;
    assert_eq!(
        current.rows,
        [trades::trade(42, 100), trades::trade(42, 200)]
    );
    let stats = RemoteWriter::inspect(&path)?;
    println!(
        "epoch={} durable={} fenced={} retries={} rows={}",
        next.number,
        stats.durable,
        stats.fenced,
        stats.retries,
        current.rows.len()
    );
    authority.shutdown()
}

const N: u64 = 256;

fn bench(root: &Path) -> Result<()> {
    let file = Buffered::create(&root.join("direct"), &trades::options(), config())?;
    let start_direct = Instant::now();
    for id in 0..N {
        file.accept(Batch {
            operations: vec![trades::trade(id, 100)],
            retry_id: Some(u128::from(id).to_le_bytes()),
            ordering: Ordering::Ordered,
            durability: Durability::Buffered,
        })?;
    }
    let local = start_direct.elapsed();
    let sync = Instant::now();
    assert_eq!(file.force_sync()?.durable_through, Some(N));
    let local_sync = sync.elapsed();
    file.shutdown()?;
    let authority = start(root)?;
    let bulk = RemoteWriter::connect(&root.join("s"), &trades::options())?;
    let rows = (0..N).map(|id| trades::trade(id, 100)).collect::<Vec<_>>();
    let begin = Instant::now();
    let ticket = bulk.accept([1; 16], &rows)?;
    let bulk_admit = begin.elapsed();
    let sync = Instant::now();
    assert_eq!(bulk.barrier(ticket)?, 1);
    let elapsed = sync.elapsed();
    assert_eq!(bulk.snapshot()?.rows, rows);
    println!(
        "rows={N} batch=1 admission_us={} sync_us={}",
        bulk_admit.as_micros(),
        elapsed.as_micros()
    );
    authority.shutdown()?;
    for workers in [1, 2] {
        let dir = root.join(workers.to_string());
        DirBuilder::new().mode(0o700).create(&dir)?;
        let authority = start(&dir)?;
        let path = dir.join("s");
        let clients = (0..workers)
            .map(|_| RemoteWriter::connect(&path, &trades::options()))
            .collect::<Result<Vec<_>>>()?;
        let begin = Instant::now();
        thread::scope(|scope| -> Result<()> {
            let mut handles = Vec::new();
            for (i, c) in clients.iter().enumerate() {
                handles.push(scope.spawn(move || -> Result<()> {
                    for id in (i as u64..N).step_by(workers) {
                        c.accept(u128::from(id).to_le_bytes(), &[trades::trade(id, 100)])?;
                    }
                    Ok(())
                }));
            }
            for h in handles {
                h.join().map_err(|_| Error::UnknownOutcome)??;
            }
            Ok(())
        })?;
        let admit = begin.elapsed();
        let sync = Instant::now();
        assert_eq!(clients[0].force_sync()?, N);
        let durable = sync.elapsed();
        let read = Instant::now();
        let snapshot = clients[0].snapshot()?;
        let copy = read.elapsed();
        assert_eq!(
            snapshot.rows,
            (0..N).map(|id| trades::trade(id, 100)).collect::<Vec<_>>()
        );
        let switch = Instant::now();
        authority.handoff(clients[0].epoch())?;
        println!(
            "rows={N} clients={workers} local_us={} local_sync_us={} admission_us={} sync_us={} copy_us={} handoff_us={}",
            local.as_micros(),
            local_sync.as_micros(),
            admit.as_micros(),
            durable.as_micros(),
            copy.as_micros(),
            switch.elapsed().as_micros()
        );
        authority.shutdown()?;
    }
    Ok(())
}

fn main() -> Result<()> {
    let mut args = std::env::args_os().skip(1);
    match (
        args.next().as_deref().and_then(std::ffi::OsStr::to_str),
        args.next(),
    ) {
        (Some("create"), Some(path)) => {
            DirBuilder::new().mode(0o700).create(&path)?;
            example(&Path::new(&path).canonicalize()?)
        }
        (Some(mode @ ("smoke" | "bench")), None) => {
            let dir = tempfile::tempdir()?;
            fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700))?;
            let root = dir.path().canonicalize()?;
            if mode == "bench" {
                bench(&root)
            } else {
                example(&root)
            }
        }
        _ => Err(Error::Unsupported),
    }
}
