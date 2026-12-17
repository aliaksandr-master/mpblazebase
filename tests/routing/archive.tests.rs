use super::{
    daily::settings,
    versioned::{row, schema},
};
use crate::{read, trade};
use mpblaze_base::{
    Error, Result,
    compaction::Control as _,
    concurrency::Snapshots,
    config::{Control as _, Settings},
    engine::{ArchiveTable, DailyTable, Local},
    partition::Router,
    query::{Query, Reader, Table, TableFactory},
    write::{Batch, Writer},
};
use std::{
    fs,
    io::{Read, Seek, SeekFrom, Write},
};
use tempfile::tempdir;

const PREVIOUS: u64 = 19_691_231;
const EPOCH: u64 = 19_700_101;

fn next(mut settings: Settings) -> Settings {
    settings.version = 2;
    settings.toml = settings.toml.replace("generation = 1", "generation = 2");
    settings
}

#[test]
fn sealing_is_opt_in_and_cannot_change_on_reload() -> Result<()> {
    let dir = tempdir()?;
    let ordinary = settings(dir.path())?;
    assert!(matches!(
        ArchiveTable::create(&ordinary),
        Err(Error::Unsupported)
    ));
    assert!(fs::read_dir(dir.path())?.next().is_none());
    let table = Local.create(&ordinary)?;
    assert!(matches!(
        ArchiveTable::open(&ordinary),
        Err(Error::Unsupported)
    ));
    let mut enabled = next(ordinary);
    enabled.enable_sealing()?;
    assert!(matches!(
        table.reload(&enabled),
        Err(Error::ContractMismatch)
    ));
    assert_eq!(table.generate()?.version, 1);
    Ok(())
}

#[test]
fn sealed_day_rejects_late_arrivals_while_the_next_day_commits_once() -> Result<()> {
    let dir = tempdir()?;
    let ordinary = settings(dir.path())?;
    let mut enabled = ordinary.clone();
    enabled.enable_sealing()?;
    let table = ArchiveTable::create(&enabled)?;
    let key = (-1_i64).to_le_bytes().to_vec();
    assert_eq!(table.partition(&key)?, PREVIOUS);
    assert_eq!(table.file(PREVIOUS)?, "1969/12/31.mpart");
    let yesterday = table.create_partition(&key)?;
    let duplicate = trade(1, -1);
    yesterday.accept(Batch::durable(vec![duplicate.clone(), duplicate.clone()]))?;
    let query = Query::all(yesterday.schema());
    yesterday.seal(PREVIOUS)?;
    assert!(matches!(
        yesterday.accept(Batch::durable(vec![trade(3, -1)])),
        Err(Error::Sealed)
    ));
    drop(yesterday);
    let original = table.sealed_partition(PREVIOUS)?.report();
    assert_eq!((original.through, original.visible_rows), (1, 2));
    assert!(matches!(table.open_partition(PREVIOUS), Err(Error::Sealed)));
    assert!(matches!(
        table.reload(&next(ordinary)),
        Err(Error::ContractMismatch)
    ));
    let updated = next(table.generate()?);
    table.reload(&updated)?;
    drop(table);
    let loaded = DailyTable::load(dir.path())?;
    assert_eq!(loaded.generate()?.toml, updated.toml);
    assert!(matches!(
        ArchiveTable::open(&enabled),
        Err(Error::ContractMismatch)
    ));
    let table = ArchiveTable::open(&updated)?;
    let sealed = table.sealed_partition(PREVIOUS)?;
    let guard = sealed.snapshot()?;
    let outcomes = table.append(Batch::durable(vec![trade(2, 0), trade(3, -1)]))?;
    assert_eq!(outcomes.len(), 2);
    assert_eq!(outcomes[0].partition, PREVIOUS);
    assert!(matches!(outcomes[0].result, Err(Error::Sealed)));
    assert_eq!(outcomes[1].partition, EPOCH);
    assert!(matches!(outcomes[1].result, Ok(1)));
    assert!(matches!(
        table.sealed_partition(EPOCH),
        Err(Error::Unsupported)
    ));
    assert_eq!(read(&table.open_partition(EPOCH)?)?, [trade(2, 0)]);
    assert_eq!(
        sealed.read(&guard, &query)?.collect::<Result<Vec<_>>>()?,
        [duplicate.clone(), duplicate]
    );
    assert_eq!(table.sealed_partition(PREVIOUS)?.report(), original);
    Ok(())
}

#[test]
fn sealed_versions_resolve_to_one_winner_per_identity() -> Result<()> {
    let dir = tempdir()?;
    let mut enabled = Settings::daily_versioned(dir.path(), [42; 16], schema(), 7)?;
    enabled.enable_sealing()?;
    let table = ArchiveTable::create(&enabled)?;
    let outcomes = table.append(Batch::durable(vec![row(0, 9, 42), row(0, 6, 43)]))?;
    assert!(matches!(outcomes[0].result, Ok(1)));
    let today = table.open_partition(EPOCH)?;
    let query = Query::all(today.schema());
    today.seal(EPOCH)?;
    drop(today);
    let sealed = ArchiveTable::open(&enabled)?.sealed_partition(EPOCH)?;
    assert_eq!(sealed.report().visible_rows, 1);
    let guard = sealed.snapshot()?;
    assert_eq!(
        sealed.read(&guard, &query)?.collect::<Result<Vec<_>>>()?,
        [row(0, 9, 42)]
    );
    Ok(())
}

#[test]
fn mismatched_sealed_identity_stops_submission_before_creating_another_day() -> Result<()> {
    let dir = tempdir()?;
    let mut enabled = settings(dir.path())?;
    enabled.enable_sealing()?;
    let table = ArchiveTable::create(&enabled)?;
    let file = table.create_partition(&0_i64.to_le_bytes().to_vec())?;
    file.seal(EPOCH)?;
    drop(file);
    let next_day = EPOCH + 1;
    fs::rename(
        dir.path().join(table.file(EPOCH)?),
        dir.path().join(table.file(next_day)?),
    )?;
    assert!(matches!(
        table.sealed_partition(next_day),
        Err(Error::ContractMismatch)
    ));
    let batch = Batch::durable(vec![trade(1, 0), trade(2, 86_400_000_000_000)]);
    assert!(matches!(table.append(batch), Err(Error::ContractMismatch)));
    assert!(!dir.path().join(table.file(EPOCH)?).exists());
    Ok(())
}

#[test]
fn sealed_route_verifies_the_active_frame_before_returning_a_reader() -> Result<()> {
    let dir = tempdir()?;
    let mut enabled = settings(dir.path())?;
    enabled.enable_sealing()?;
    let table = ArchiveTable::create(&enabled)?;
    let file = table.create_partition(&0_i64.to_le_bytes().to_vec())?;
    file.accept(Batch::durable(vec![trade(2, 0)]))?;
    file.seal(EPOCH)?;
    drop(file);
    let mut raw = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(dir.path().join(table.file(EPOCH)?))?;
    let mut byte = [0];
    raw.seek(SeekFrom::End(-1))?;
    raw.read_exact(&mut byte)?;
    raw.seek(SeekFrom::End(-1))?;
    raw.write_all(&[byte[0] ^ 1])?;
    drop(raw);
    assert!(matches!(table.sealed_partition(EPOCH), Err(Error::Corrupt)));
    Ok(())
}

#[test]
fn rejected_archive_settings_never_create_routes() -> Result<()> {
    let dir = tempdir()?;
    let mut config = settings(dir.path())?;
    config.toml = "invalid [table".into();
    assert!(config.enable_sealing().is_err());
    assert!(ArchiveTable::create(&config).is_err());
    assert!(ArchiveTable::open(&config).is_err());
    assert!(fs::read_dir(dir.path())?.next().is_none());
    let mut valid = settings(dir.path())?;
    valid.enable_sealing()?;
    let table = ArchiveTable::create(&valid)?;
    assert!(table.sealed_partition(0).is_err());
    assert!(table.sealed_partition(EPOCH).is_err());
    assert!(ArchiveTable::create(&valid).is_err());
    Ok(())
}
