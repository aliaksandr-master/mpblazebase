//! A process launch can transiently inherit a concurrent test's file lock.
//! Do all child launches in a separate test binary without concurrent opens.
pub mod common;
#[path = "ingestion/support.rs"]
mod support;

use common::{options, trade};
use mpblaze_base::{
    Error, Result,
    accelerators::FileFactory,
    concurrency::{Snapshot, Snapshots},
    engine::{Buffered, Local},
    maintenance::Control,
    query::{Query, Reader},
    write::{Durability, Writer},
};
use signal_hook::consts::{SIGINT, SIGTERM};
use std::{
    path::Path,
    sync::Arc,
    thread,
    time::{Duration, Instant},
};
use support::{batch, config, wait};

const CHILD: &str = "MPB_PROCESS_SCENARIO";
const TIMEOUT: Duration = Duration::from_secs(5);

fn wait_for_signal(file: &Buffered) -> Result<()> {
    let start = Instant::now();
    while file.signal_result()?.is_none() {
        assert!(start.elapsed() < TIMEOUT * 2);
        thread::sleep(Duration::from_millis(5));
    }
    Ok(())
}

fn signal_child(signal: i32) -> Result<()> {
    let owner = |name: &str| Buffered::create(Path::new(name), &options(), config()).map(Arc::new);
    let file = owner("signal")?;
    assert!(file.signal_result()?.is_none());
    assert!(file.install_signals_timeout(Duration::ZERO).is_err());
    file.install_signals()?;
    assert!(matches!(file.install_signals(), Err(Error::Conflict)));
    let ticket = file.accept(batch(1, Durability::Buffered))?;
    signal_hook::low_level::raise(signal)?;
    wait_for_signal(&file)?;
    assert_eq!(file.metrics()?.durable_through, ticket);
    assert!(file.accept(batch(2, Durability::Buffered)).is_err());
    assert!(file.signal_result()?.is_none());
    drop(file);
    let file = owner("idle")?;
    file.install_signals()?;
    let weak = Arc::downgrade(&file);
    drop(file);
    assert!(weak.upgrade().is_none());
    let file = owner("deadline")?;
    // The pending group still needs two filesystem barriers.
    file.install_signals_timeout(Duration::from_nanos(1))?;
    let ticket = file.accept(batch(3, Durability::Buffered))?;
    signal_hook::low_level::raise(SIGTERM)?;
    assert!(
        matches!(wait_for_signal(&file), Err(Error::Io(e)) if e.kind() == std::io::ErrorKind::TimedOut)
    );
    file.shutdown_timeout(TIMEOUT)?;
    assert_eq!(file.metrics()?.durable_through, ticket);
    Ok(())
}

#[test]
fn ingestion_process_boundaries() -> Result<()> {
    match std::env::var(CHILD).as_deref() {
        Ok("int") => return signal_child(SIGINT),
        Ok("term") => return signal_child(SIGTERM),
        Ok("crash") => {
            let file = Buffered::create(Path::new("log"), &options(), config())?;
            Writer::accept(&file, batch(1, Durability::Buffered))?;
            Writer::accept(&file, batch(2, Durability::Durable))?;
            // Simulate losing the response without running shutdown or destructors.
            std::process::exit(73);
        }
        _ => {}
    }
    let dir = tempfile::tempdir()?;
    for (kind, code) in [("int", 0), ("term", 0), ("crash", 73)] {
        let cwd = dir.path().join(kind);
        std::fs::create_dir(&cwd)?;
        let result = std::process::Command::new(std::env::current_exe()?)
            .args(["--exact", "ingestion_process_boundaries"])
            .env(CHILD, kind)
            .current_dir(cwd)
            .output()?;
        assert_eq!(result.status.code(), Some(code), "{result:?}");
        if code == 0 {
            assert!(String::from_utf8_lossy(&result.stdout).contains("1 passed"));
        }
    }
    let path = dir.path().join("crash/log");

    {
        let file = Buffered::open(&path, &options(), config())?;
        assert!(matches!(file.status(1), Err(Error::Conflict)));
        assert_eq!(file.metrics()?.durable_through, 0);
        assert!(matches!(
            Writer::force_sync(&file),
            Err(Error::UnknownOutcome)
        ));
        assert!(matches!(
            wait(mpblaze_base::write::AsyncWriter::barrier(&file, 2)),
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
