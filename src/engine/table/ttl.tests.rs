use super::*;
use crate::{
    engine::{Local, table::tests::daily_settings},
    query::{Table, TableFactory},
};
use std::{sync::TryLockError, time::Instant};

fn wait_until(ready: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(8);
    while !ready() {
        assert!(Instant::now() < deadline, "TTL worker timed out");
        thread::sleep(Duration::from_millis(10));
    }
}

fn managed(path: &std::path::Path) -> Result<DailyTable> {
    let mut settings = daily_settings(path)?;
    settings.toml.insert_str(0, "ttl = []\n");
    Local.create(&settings)
}

#[test]
fn shutdown_joins_an_active_sweep_and_stops_before_the_next_day() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut table = managed(root.path())?;
    for timestamp in [-1_i64, 0] {
        table.create_partition(&timestamp.to_le_bytes().to_vec())?;
    }
    let worker = table.maintenance.take().ok_or(Error::Unsupported)?;
    let signal = Arc::clone(&worker.stop);
    let status = Arc::clone(&worker.status);
    let guard = table.active.write().unwrap();
    wait_until(|| matches!(table.gate.try_lock(), Err(TryLockError::WouldBlock)));
    let shutdown = thread::spawn(move || drop(worker));
    wait_until(|| *signal.0.lock().unwrap());
    assert!(!shutdown.is_finished());
    drop(guard);
    shutdown.join().unwrap();
    let last = status.lock().unwrap();
    assert_eq!(last.visited_partitions, 1);
    assert!(last.last_error.is_none(), "{last:?}");
    assert!(table.gate.try_lock().is_ok());
    Ok(())
}

#[test]
fn poisoned_status_fences_observers_and_stops_the_worker() -> Result<()> {
    let root = tempfile::tempdir()?;
    let table = managed(root.path())?;
    let worker = table.maintenance.as_ref().ok_or(Error::Unsupported)?;
    let status = Arc::clone(&worker.status);
    let fault = thread::spawn(move || {
        let _guard = status.lock().unwrap();
        panic!("simulated status update failure");
    });
    assert!(fault.join().is_err());
    assert!(matches!(
        table.ttl_maintenance_status(),
        Err(Error::UnknownOutcome)
    ));
    wait_until(|| worker.thread.as_ref().unwrap().is_finished());
    Ok(())
}

#[test]
fn bound_policy_checks_the_owner_lock_and_persisted_document() -> Result<()> {
    let root = tempfile::tempdir()?;
    let table = managed(root.path())?;
    let file = table.create_partition(&0_i64.to_le_bytes().to_vec())?;
    let owner = table.root.lock_config()?;
    assert!(matches!(file.run_ttl(), Err(Error::Conflict)));
    drop(owner);
    std::fs::remove_file(root.path().join("mpblaze.toml"))?;
    assert!(
        matches!(file.run_ttl(), Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound)
    );
    thread::scope(|scope| {
        let fault = scope.spawn(|| {
            let _guard = table.active.write().unwrap();
            panic!("simulated reload failure");
        });
        assert!(fault.join().is_err());
    });
    assert!(matches!(file.run_ttl(), Err(Error::UnknownOutcome)));
    Ok(())
}

#[test]
fn poisoned_day_gate_rejects_all_attempts_to_open_a_day() -> Result<()> {
    let root = tempfile::tempdir()?;
    let table = managed(root.path())?;
    thread::scope(|scope| {
        let fault = scope.spawn(|| {
            let _guard = table.gate.lock().unwrap();
            panic!("simulated day access failure");
        });
        assert!(fault.join().is_err());
    });
    let day = 19_700_101;
    assert!(matches!(table.run_ttl(day), Err(Error::UnknownOutcome)));
    assert!(matches!(
        table.open_partition(day),
        Err(Error::UnknownOutcome)
    ));
    assert!(matches!(
        table.probe(table.current()?.as_ref(), day),
        Err(Error::UnknownOutcome)
    ));
    Ok(())
}
