use super::daily::settings;
use crate::{common::trade, read};
use mpblaze_base::{
    Error, Result,
    compaction::ttl::{
        Control as TtlControl,
        recovery::{RecoveryControl, RestoreTarget},
    },
    config::{Control, Settings},
    engine::{DailyTable, Local, TtlMaintenanceStatus},
    query::{Table, TableFactory},
    write::{Batch, Writer},
};
use std::{
    num::NonZeroUsize,
    path::Path,
    thread,
    time::{Duration, Instant},
};

const DAY: u64 = 19_700_101;
const POLICY: &str = "\n[[ttl]]\nname = 'old'\ndeadline = 'timestamp + INTERVAL 1 DAY'\nrecoverable = true\nrecovery_period = '1d'\n";

fn managed(root: &Path) -> Result<Settings> {
    let mut settings = settings(root)?;
    settings.toml.push_str(POLICY);
    Ok(settings)
}

fn generation(mut settings: Settings, version: u64) -> Settings {
    settings.toml = settings.toml.replacen(
        &format!("generation = {}", settings.version),
        &format!("generation = {version}"),
        1,
    );
    settings.version = version;
    settings
}

#[test]
fn automatic_daily_ttl_recovers_and_preserves_protection_after_reopen() -> Result<()> {
    let root = tempfile::tempdir()?;
    let table = Local.create(&managed(root.path())?)?;
    let rows = vec![trade(1, 0), trade(2, 1)];
    for outcome in table.append(Batch::durable(rows.clone()))? {
        outcome.result?;
    }
    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        let empty = read(&table.open_partition(DAY)?)?.is_empty();
        let status = table.ttl_maintenance_status()?.ok_or(Error::Unsupported)?;
        if empty && status.completed_sweeps > 0 {
            assert!(status.last_error.is_none(), "{status:?}");
            break;
        }
        assert!(
            Instant::now() < deadline,
            "automatic TTL timed out: {status:?}"
        );
        thread::sleep(Duration::from_millis(25));
    }
    let file = table.open_partition(DAY)?;
    let events = file.history(DAY, None, NonZeroUsize::new(8).unwrap())?;
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].deleted_rows, 2);
    assert_eq!(events[0].policy_revision, 1);
    let operation = events[0].operation;
    assert_eq!(
        file.restore(DAY, RestoreTarget::Operation(operation))?
            .restored,
        2
    );
    assert_eq!(
        file.restore(DAY, RestoreTarget::Operation(operation))?
            .skipped_already_restored,
        2
    );
    assert_eq!(read(&file)?, rows);
    file.run_ttl()?;
    assert_eq!(read(&file)?, rows);
    drop(file);
    drop(table);
    let reopened = DailyTable::load(root.path())?;
    let file = reopened.open_partition(DAY)?;
    file.run_ttl()?;
    assert_eq!(read(&file)?, rows);
    file.release_protection(DAY, operation)?;
    file.release_protection(DAY, operation)?;
    file.run_ttl()?;
    assert_eq!(read(&file)?.len(), 0);
    assert_eq!(
        file.history(DAY, None, NonZeroUsize::new(8).unwrap())?
            .len(),
        2
    );
    Ok(())
}

#[test]
fn daily_reload_fences_stale_handles_and_rejects_profile_migration() -> Result<()> {
    let root = tempfile::tempdir()?;
    let initial = managed(root.path())?;
    let table = Local.create(&initial)?;
    let stale = table.create_partition(&0_i64.to_le_bytes().to_vec())?;
    stale.accept(Batch::durable(vec![trade(1, 0)]))?;
    assert!(matches!(
        stale.replace(DAY, 1, vec![]),
        Err(Error::Conflict)
    ));
    let mut disabled = generation(initial.clone(), 2);
    disabled.toml = format!(
        "ttl = []\n{}",
        disabled.toml.split("\n[[ttl]]").next().unwrap()
    );
    let before = stale.preview(DAY, i64::MAX)?;
    assert_eq!((before.policy_revision, before.deletion_candidates), (1, 1));
    table.reload(&disabled)?;
    stale.accept(Batch::durable(vec![trade(2, 1)]))?;
    assert!(matches!(stale.revision(DAY), Err(Error::Conflict)));
    assert!(matches!(stale.preview(DAY, i64::MAX), Err(Error::Conflict)));
    assert!(matches!(stale.run_ttl(), Err(Error::Conflict)));
    assert_eq!(read(&stale)?, [trade(1, 0), trade(2, 1)]);
    drop(stale);
    table.run_ttl(DAY)?;
    let current = table.open_partition(DAY)?;
    let after = current.preview(DAY, i64::MAX)?;
    assert!(after.snapshot_generation > before.snapshot_generation);
    assert_eq!((after.policy_revision, after.deletion_candidates), (2, 0));
    assert_eq!(read(&current)?, [trade(1, 0), trade(2, 1)]);
    drop(current);
    let absent = generation(settings(root.path())?, 3);
    assert!(matches!(
        table.reload(&absent),
        Err(Error::ContractMismatch)
    ));
    let enabled = generation(initial, 3);
    table.reload(&enabled)?;
    table.run_ttl(DAY)?;
    assert_eq!(read(&table.open_partition(DAY)?)?.len(), 0);
    drop(table);
    let legacy_root = tempfile::tempdir()?;
    let legacy = Local.create(&settings(legacy_root.path())?)?;
    assert!(legacy.ttl_maintenance_status()?.is_none());
    assert!(matches!(legacy.run_ttl(DAY), Err(Error::Unsupported)));
    assert!(matches!(
        legacy.reload(&generation(managed(legacy_root.path())?, 2)),
        Err(Error::ContractMismatch)
    ));
    Ok(())
}

#[test]
fn independent_owner_reload_fences_a_partition_with_cached_rules() -> Result<()> {
    let root = tempfile::tempdir()?;
    let initial = managed(root.path())?;
    let table = Local.create(&initial)?;
    let writer = table.create_partition(&0_i64.to_le_bytes().to_vec())?;
    writer.accept(Batch::durable(vec![trade(1, 0)]))?;
    let other = DailyTable::load(root.path())?;
    other.reload(&generation(initial, 2))?;
    assert_eq!(table.generate()?.version, 1);
    assert_eq!(other.generate()?.version, 2);
    assert!(matches!(
        writer.preview(DAY, i64::MAX),
        Err(Error::Conflict)
    ));
    assert!(matches!(writer.run_ttl(), Err(Error::Conflict)));
    assert_eq!(read(&writer)?, [trade(1, 0)]);
    Ok(())
}

fn wait_for_sweep(
    table: &DailyTable,
    ready: impl Fn(&TtlMaintenanceStatus) -> bool,
) -> Result<TtlMaintenanceStatus> {
    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        let status = table.ttl_maintenance_status()?.ok_or(Error::Unsupported)?;
        if ready(&status) {
            return Ok(status);
        }
        assert!(Instant::now() < deadline, "TTL sweep timed out: {status:?}");
        thread::sleep(Duration::from_millis(25));
    }
}

#[test]
fn sweep_reports_bad_dates_and_retries_busy_days() -> Result<()> {
    let root = tempfile::tempdir()?;
    let table = Local.create(&managed(root.path())?)?;
    let writer = table.create_partition(&0_i64.to_le_bytes().to_vec())?;
    writer.accept(Batch::durable(vec![trade(1, 0)]))?;
    let invalid = root.path().join("1970/01/32.mpart");
    std::fs::write(&invalid, [])?;
    assert!(matches!(table.run_ttl(DAY), Err(Error::Conflict)));
    let blocked = wait_for_sweep(&table, |s| s.visited_partitions == 2)?;
    assert_eq!(blocked.busy_partitions, 1);
    assert_eq!(
        blocked.last_error,
        Some(format!("partition 19700132: {}", Error::ContractMismatch))
    );
    assert_eq!(read(&writer)?, [trade(1, 0)]);
    std::fs::remove_file(invalid)?;
    drop(writer);
    let retried = wait_for_sweep(&table, |s| {
        s.completed_sweeps > blocked.completed_sweeps
            && s.visited_partitions == 1
            && s.busy_partitions == 0
    })?;
    assert!(retried.last_error.is_none(), "{retried:?}");
    assert_eq!(read(&table.open_partition(DAY)?)?.len(), 0);
    Ok(())
}
