use crate::{common::options, read};
use mpblaze_base::{
    Error, Result,
    accelerators::{FileFactory, FileOptions},
    concurrency::Snapshots,
    config::{Control, Settings},
    engine::{Cell, DailyTable, Local, Row},
    query::{Reader, Table, TableFactory},
    schema::Record,
    write::Batch,
};
use std::fs;
use tempfile::tempdir;

const ID: [u8; 16] = [42; 16];
const EPOCH: u64 = 19_700_101;

pub(super) fn schema() -> Record {
    let mut schema = options().schema;
    let mut clock = schema.fields[1].clone();
    clock.id = 7;
    clock.name = "event_time".into();
    clock.data_type.name = "timestamp".into();
    clock.data_type.parameters = vec!["ns".into()];
    let mut revision = schema.fields[0].clone();
    revision.id = 8;
    revision.name = "revision".into();
    schema.fields.extend([clock, revision]);
    schema.key_fields.push(7);
    schema.revision_field = Some(8);
    schema
}

pub(super) fn row(ns: i64, revision: u64, price: i64) -> Row {
    vec![
        Cell::U64(42),
        Cell::I64(price),
        Cell::I64(ns),
        Cell::U64(revision),
    ]
}

#[test]
fn daily_replacement_is_explicit_and_checked_before_publication() -> Result<()> {
    let dir = tempdir()?;
    let root = dir.path();
    assert!(Settings::daily(root, ID, schema(), 7).is_err());
    let mut missing = schema();
    missing.revision_field = None;
    let mut wrong_type = schema();
    wrong_type.revision_field = Some(2);
    let mut nullable = schema();
    nullable.fields[3].nullable = true;
    let mut key = schema();
    key.key_fields.push(8);
    let mut unrouted = schema();
    unrouted.key_fields.pop();
    for invalid in [missing, wrong_type, nullable, key, unrouted] {
        assert!(Settings::daily_versioned(root, ID, invalid, 7).is_err());
    }

    let valid = Settings::daily_versioned(root, ID, schema(), 7)?;
    let mode = "mode = \"versioned\"";
    let revision = "revision_field = 8";
    assert!(valid.toml.contains(mode));
    assert!(valid.toml.contains(revision));
    for (from, to) in [
        (mode, ""),
        (mode, "mode = \"append-only\""),
        (mode, "mode = \"future\""),
        (revision, ""),
        (revision, "revision_field = 4294967296"),
        (revision, "revision_field = '8'"),
        (revision, "revision_field = 1"),
        (revision, "revision_field = 99"),
        ("strict", "buffered"),
        ("compression = \"raw\"", "compression = \"auto\""),
    ] {
        let mut candidate = valid.clone();
        candidate.toml = valid.toml.replace(from, to);
        assert!(Local.create(&candidate).is_err(), "{from} -> {to}");
    }
    let mut stale = valid;
    stale.toml = stale
        .toml
        .replace(mode, "mode = \"append-only\"")
        .replace(revision, "");
    assert!(matches!(Local.create(&stale), Err(Error::ContractMismatch)));
    assert!(fs::read_dir(root)?.next().is_none());
    Ok(())
}

#[test]
fn daily_reload_and_partition_access_preserve_the_mode_in_both_directions() -> Result<()> {
    let mut log = schema();
    log.revision_field = None;
    let log_settings = Settings::daily(".", ID, log.clone(), 7)?;
    let replacing = Settings::daily_versioned(".", ID, schema(), 7)?;
    for (mut initial, mut candidate, incompatible) in [
        (
            log_settings.clone(),
            replacing.clone(),
            FileOptions::versioned(ID, EPOCH, schema()),
        ),
        (
            replacing,
            log_settings,
            FileOptions::append_only(ID, EPOCH, log),
        ),
    ] {
        let target = tempdir()?;
        initial.root = target.path().to_owned();
        let table = Local.create(&initial)?;
        candidate.root.clone_from(&initial.root);
        candidate.version = 2;
        candidate.toml = candidate.toml.replace("generation = 1", "generation = 2");
        assert!(matches!(
            table.reload(&candidate),
            Err(Error::ContractMismatch)
        ));
        assert_eq!(table.generate()?.toml, initial.toml);
        assert_eq!(
            DailyTable::load(&initial.root)?.generate()?.toml,
            initial.toml
        );
        let path = target.path().join("1970/01/01.mpart");
        fs::create_dir_all(path.parent().unwrap())?;
        drop(Local.create_file(&path, &incompatible)?);
        let before = fs::read(&path)?;
        assert!(matches!(
            table.open_partition(EPOCH),
            Err(Error::ContractMismatch)
        ));
        assert!(matches!(
            table.append(Batch::durable(vec![row(-1, 1, 10), row(0, 1, 11)])),
            Err(Error::ContractMismatch)
        ));
        assert!(!target.path().join("1969").exists());
        assert_eq!(fs::read(path)?, before);
    }
    Ok(())
}

#[test]
fn daily_winners_keep_partition_local_versions_after_reload_and_restart() -> Result<()> {
    let dir = tempdir()?;
    let settings = Settings::daily_versioned(dir.path(), ID, schema(), 7)?;
    let table = Local.create(&settings)?;
    for rows in [
        vec![row(0, 8, 120), row(-1, 6, 90), row(1, 2, 55)],
        vec![row(0, 8, 95), row(-1, 5, 65), row(0, 8, 100)],
    ] {
        let outcomes = table.append(Batch::durable(rows))?;
        assert_eq!(outcomes.len(), 2);
        for outcome in outcomes {
            outcome.result?;
        }
    }
    let mut updated = table.generate()?;
    updated.version = 2;
    updated.toml = updated
        .toml
        .replace("generation = 1", "generation = 2")
        .replace("max_rows = 1000000", "max_rows = 1");
    table.reload(&updated)?;
    drop(table);
    let reopened = Local.open(&updated)?;
    assert!(matches!(
        reopened.append(Batch::durable(vec![row(0, 9, 0), row(-1, 9, 0)])),
        Err(Error::Backpressure)
    ));
    assert_eq!(
        read(&reopened.open_partition(19_691_231)?)?,
        [row(-1, 6, 90)]
    );
    let partition = reopened.open_partition(EPOCH)?;
    assert_eq!(partition.schema().revision_field, Some(8));
    assert_eq!(read(&partition)?, [row(1, 2, 55), row(0, 8, 100)]);
    let key = partition.encode_key(&[Cell::U64(42), Cell::I64(0)])?;
    let winner = partition.get(&partition.snapshot()?, &key)?.unwrap();
    assert_eq!(winner.row, row(0, 8, 100));
    let token = winner.version;
    assert_eq!(
        (token.revision, token.commit_seq, token.op_index),
        (8, 2, 1)
    );
    Ok(())
}
