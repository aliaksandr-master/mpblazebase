use crate::{
    common::{columns, options, trade},
    read,
};
use mpblaze_base::{
    Error, Key, Result,
    accelerators::{ColumnarWriter, FileFactory, FileOptions, InsertOptions},
    concurrency::Snapshots,
    config::{Control, Settings},
    engine::{Cell, DailyTable, Local, Row},
    partition::Router,
    query::{Query, Reader, Table, TableFactory},
    write::{Batch, Writer},
};
use std::{fs, path::Path, sync::Barrier, thread};
use tempfile::{TempDir, tempdir};

const PREVIOUS: u64 = 19_691_231;
const EPOCH: u64 = 19_700_101;
const CONFIG: &str = "mpblaze.toml";

fn key(ns: i64) -> Key {
    ns.to_le_bytes().to_vec()
}

fn descriptor(day: u64) -> FileOptions {
    let mut spec = options();
    spec.partition = day;
    let field = &mut spec.schema.fields[1];
    field.name = "timestamp".into();
    field.data_type.name = "timestamp".into();
    field.data_type.parameters = vec!["ns".to_owned()];
    spec.schema.key_fields = vec![1, 2];
    spec
}

pub(super) fn settings(root: &Path) -> Result<Settings> {
    let spec = descriptor(EPOCH);
    Settings::daily(root, spec.table_id, spec.schema, 2)
}

fn create() -> Result<(TempDir, DailyTable)> {
    let dir = tempdir()?;
    let table = Local.create(&settings(dir.path())?)?;
    Ok((dir, table))
}

fn midnight() -> Batch<Row> {
    Batch::durable(vec![trade(1, -1), trade(2, 0)])
}

#[test]
fn utc_calendar_boundaries_and_invalid_keys() -> Result<()> {
    let (dir, table) = create()?;
    for (ns, day, path) in [
        (i64::MIN, 16_770_921, "1677/09/21.mpart"),
        (-1, PREVIOUS, "1969/12/31.mpart"),
        (0, EPOCH, "1970/01/01.mpart"),
        (86_399_999_999_999, EPOCH, "1970/01/01.mpart"),
        (86_400_000_000_000, EPOCH + 1, "1970/01/02.mpart"),
        (951_782_400_000_000_000, 20_000_229, "2000/02/29.mpart"),
        (i64::MAX, 22_620_411, "2262/04/11.mpart"),
    ] {
        assert_eq!(table.partition(&key(ns))?, day);
        assert_eq!(table.file(day)?, path);
    }
    for len in [0, 7, 9] {
        assert!(table.partition(&vec![0; len]).is_err());
    }
    for id in [0, 19_000_229, 19_701_301, 20_230_229, 20_240_431, u64::MAX] {
        assert!(table.file(id).is_err(), "{id}");
    }
    assert!(table.open_partition(EPOCH).is_err());
    assert!(matches!(
        table.sealed_partition(EPOCH),
        Err(Error::Unsupported)
    ));
    assert!(!dir.path().join("1970").exists());
    Ok(())
}

#[test]
fn midnight_groups_routes_once_and_reopens_through_both_apis() -> Result<()> {
    let (dir, table) = create()?;
    let outcomes = table.append(Batch::durable(vec![trade(1, 0), trade(2, -1), trade(3, 1)]))?;
    let tickets = outcomes
        .into_iter()
        .map(|outcome| Ok((outcome.partition, outcome.result?)))
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(tickets, [(PREVIOUS, 1), (EPOCH, 1)]);
    drop(table);
    let reopened = DailyTable::load(dir.path())?;
    for (id, expected) in [
        (PREVIOUS, vec![trade(2, -1)]),
        (EPOCH, vec![trade(1, 0), trade(3, 1)]),
    ] {
        let file = reopened.open_partition(id)?;
        assert_eq!(read(&file)?, expected);
        let schema = file.schema().clone();
        drop(file);
        let direct = Local.open_file(&dir.path().join(reopened.file(id)?), &descriptor(id))?;
        assert_eq!(direct.schema(), &schema);
        assert_eq!(read(&direct)?, expected);
    }
    Ok(())
}

#[test]
fn invalid_rows_never_publish_the_valid_prefix() -> Result<()> {
    let (dir, table) = create()?;
    assert!(table.append(Batch::durable(Vec::new())).is_err());
    for invalid in [
        vec![],
        vec![Cell::U64(2)],
        vec![Cell::U64(2), Cell::Null],
        vec![Cell::U64(2), Cell::U64(0)],
        vec![Cell::I64(2), Cell::I64(0)],
        vec![Cell::U64(2), Cell::I64(0), Cell::Null],
    ] {
        assert!(
            table
                .append(Batch::durable(vec![trade(1, -1), invalid]))
                .is_err()
        );
    }
    assert!(!dir.path().join("1969").exists());
    assert!(!dir.path().join("1970").exists());
    Ok(())
}

#[test]
fn routed_writers_validate_every_row_and_column_fragment() -> Result<()> {
    let (_dir, table) = create()?;
    let file = table.create_partition(&key(-1))?;
    assert!(file.accept(midnight()).is_err());
    let options = InsertOptions::default();
    let wrong = Batch::durable(vec![columns(&[1], &[-1]), columns(&[2, 3], &[-1, 0])]);
    assert!(file.insert_columns(wrong, &options).is_err());
    assert_eq!(read(&file)?, Vec::<Row>::new());
    assert_eq!(file.accept(Batch::durable(vec![trade(1, -1)]))?, 1);
    drop(file);
    let file = table.open_partition(PREVIOUS)?;
    assert!(file.accept(Batch::durable(vec![trade(2, 0)])).is_err());
    assert_eq!(
        file.insert_columns(Batch::durable(vec![columns(&[2], &[-2])]), &options)?,
        2
    );
    assert_eq!(read(&file)?, [trade(1, -1), trade(2, -2)]);
    Ok(())
}

#[test]
fn racing_creators_leave_one_writer_and_do_not_block_yesterday() -> Result<()> {
    let (_dir, table) = create()?;
    let start = Barrier::new(2);
    let claim = || {
        start.wait();
        table.create_partition(&key(0))
    };
    let (a, b) = thread::scope(|scope| {
        let first = scope.spawn(claim);
        let second = claim();
        (first.join().unwrap(), second)
    });
    let ((Ok(winner), Err(_)) | (Err(_), Ok(winner))) = (a, b) else {
        panic!("expected exactly one exclusive writer");
    };
    let results = table.append(midnight())?;
    assert_eq!(results.len(), 2);
    assert_eq!(
        (results[0].partition, results[1].partition),
        (PREVIOUS, EPOCH)
    );
    assert!(matches!(results[0].result, Ok(1)));
    assert!(matches!(results[1].result, Err(Error::Conflict)));
    assert_eq!(read(&winner)?, Vec::<Row>::new());
    drop(winner);
    let retried = table.append(Batch::durable(vec![trade(2, 0)]))?;
    assert_eq!(retried.len(), 1);
    assert_eq!(retried[0].partition, EPOCH);
    assert!(matches!(retried[0].result, Ok(1)));
    assert_eq!(read(&table.open_partition(PREVIOUS)?)?, [trade(1, -1)]);
    assert_eq!(read(&table.open_partition(EPOCH)?)?, [trade(2, 0)]);
    Ok(())
}

#[test]
fn second_directory_creation_fails_independently() -> Result<()> {
    let (dir, table) = create()?;
    let blocker = dir.path().join("1970");
    fs::write(&blocker, b"preserve")?;
    let results = table.append(midnight())?;
    assert_eq!(results.len(), 2);
    assert!(matches!(results[0].result, Ok(1)));
    assert_eq!(results[1].partition, EPOCH);
    assert!(results[1].result.is_err());
    assert_eq!(fs::read(blocker)?, b"preserve");
    assert_eq!(read(&table.open_partition(PREVIOUS)?)?, [trade(1, -1)]);
    Ok(())
}

#[test]
fn foreign_files_reject_the_whole_request_before_creation() -> Result<()> {
    let (dir, table) = create()?;
    let path = dir.path().join(table.file(EPOCH)?);
    fs::create_dir_all(path.parent().unwrap())?;
    let mut foreign = descriptor(EPOCH);
    foreign.table_id[0] ^= 1;
    let mut different = descriptor(EPOCH);
    different.schema.version += 1;
    for spec in [foreign, descriptor(PREVIOUS), different] {
        drop(Local.create_file(&path, &spec)?);
        let original = fs::read(&path)?;
        assert!(matches!(
            table.open_partition(EPOCH),
            Err(Error::ContractMismatch)
        ));
        assert!(matches!(
            table.append(midnight()),
            Err(Error::ContractMismatch)
        ));
        assert!(!dir.path().join("1969").exists());
        assert_eq!(fs::read(&path)?, original);
        fs::remove_file(&path)?;
    }
    fs::write(&path, b"incomplete")?;
    assert!(table.open_partition(EPOCH).is_err());
    assert!(table.create_partition(&key(0)).is_err());
    if let Ok(routes) = table.append(Batch::durable(vec![trade(1, 0)])) {
        assert_eq!(routes.len(), 1);
        assert!(routes[0].result.is_err());
    }
    assert_eq!(fs::read(path)?, b"incomplete");
    Ok(())
}

#[test]
fn aliases_and_invalid_rows_fail_before_other_days_are_created() -> Result<()> {
    let (dir, table) = create()?;
    let other = tempdir()?;
    let year = dir.path().join("1970");
    std::os::unix::fs::symlink(other.path(), &year)?;
    assert!(table.append(midnight()).is_err());
    assert!(!dir.path().join("1969").exists());
    fs::remove_file(&year)?;
    fs::create_dir_all(year.join("01"))?;
    let leaf = dir.path().join(table.file(EPOCH)?);
    std::os::unix::fs::symlink(other.path().join("absent"), leaf)?;
    assert!(table.append(midnight()).is_err());
    assert!(
        table
            .append(Batch::durable(vec![trade(1, -1), vec![Cell::U64(2)]]))
            .is_err()
    );
    assert!(
        table
            .append(Batch::durable(vec![
                trade(1, -1),
                vec![Cell::I64(2), Cell::I64(0)]
            ]))
            .is_err()
    );
    assert!(table.append(Batch::durable(Vec::new())).is_err());
    assert!(!dir.path().join("1969").exists());
    Ok(())
}

#[test]
fn two_routes_cannot_alias_one_file() -> Result<()> {
    let (dir, table) = create()?;
    let held = table.create_partition(&key(-1))?;
    let first = dir.path().join(table.file(PREVIOUS)?);
    let second = dir.path().join(table.file(EPOCH)?);
    fs::create_dir_all(second.parent().unwrap())?;
    fs::hard_link(&first, &second)?;
    let original = fs::read(&first)?;
    assert!(matches!(table.append(midnight()), Err(Error::Unsupported)));
    drop(held);
    assert!(table.append(midnight()).is_err());
    assert_eq!(fs::read(second)?, original);
    Ok(())
}

#[test]
fn table_creation_requires_an_immutable_timestamp_and_a_safe_pattern() -> Result<()> {
    let dir = tempdir()?;
    let root = dir.path();
    let mut spec = descriptor(EPOCH);
    assert!(Settings::daily(root, spec.table_id, spec.schema.clone(), 1).is_err());
    spec.schema.key_fields = vec![1];
    assert!(Settings::daily(root, spec.table_id, spec.schema, 2).is_err());
    for path in [
        "../{year}/{month}/{day}.mpart",
        "/{year}/{month}/{day}.mpart",
        "{year}/{month}.mpart",
        "{year}/{month}/{day}.MPART",
    ] {
        let mut candidate = settings(root)?;
        candidate.toml = candidate.toml.replace("{year}/{month}/{day}.mpart", path);
        assert!(Local.create(&candidate).is_err(), "{path}");
    }
    assert!(fs::read_dir(root)?.next().is_none());
    Ok(())
}

fn next(mut settings: Settings) -> Settings {
    settings.version = 2;
    settings.toml = settings.toml.replace("generation = 1", "generation = 2");
    settings
}

#[test]
fn rejected_reload_keeps_both_the_live_and_persisted_contract() -> Result<()> {
    let (dir, table) = create()?;
    let original = table.generate()?;
    assert_eq!(original.version, 1);
    assert!(Local.create(&original).is_err());
    let file = table.create_partition(&key(0))?;
    file.accept(Batch::durable(vec![trade(1, 0)]))?;
    let mut changed = descriptor(EPOCH);
    changed.schema.key_fields.reverse();
    let changed = Settings::daily(dir.path(), changed.table_id, changed.schema, 2)?;
    let mut truncated = next(table.generate()?);
    truncated.toml.push_str("\n[broken");
    let mut unknown = next(table.generate()?);
    unknown.toml.push_str("\n[required]\nfuture = true\n");
    let mut invalid = next(table.generate()?);
    invalid.toml = invalid.toml.replace("max_rows = 1000000", "max_rows = 0");
    let mut oversized = next(table.generate()?);
    oversized.toml.push('#');
    oversized
        .toml
        .extend(std::iter::repeat_n('x', 4 * 1024 * 1024));
    for candidate in [
        oversized,
        table.generate()?,
        next(changed),
        truncated,
        unknown,
        invalid,
    ] {
        assert!(table.reload(&candidate).is_err());
        assert_eq!(table.generate()?.toml, original.toml);
        assert_eq!(fs::read_to_string(dir.path().join(CONFIG))?, original.toml);
    }
    drop(file);
    assert_eq!(read(&table.open_partition(EPOCH)?)?, [trade(1, 0)]);
    Ok(())
}

#[test]
fn accepted_reload_preserves_identity_snapshot_and_optional_hints() -> Result<()> {
    let (dir, table) = create()?;
    let old = table.generate()?;
    let stale = Local.open(&old)?;
    let mut update = next(table.generate()?);
    update.toml = update.toml.replace("max_rows = 1000000", "max_rows = 1");
    update.toml.push_str("\n[hints]\ncache_pages = 9\n");
    {
        let file = table.create_partition(&key(0))?;
        file.accept(Batch::durable(vec![trade(1, 0)]))?;
        let snapshot = file.snapshot()?;
        let query = Query::all(file.schema());
        let rows = file.read(&snapshot, &query)?;
        table.reload(&update)?;
        assert_eq!(rows.collect::<Result<Vec<_>>>()?, [trade(1, 0)]);
    }
    assert!(matches!(table.reload(&old), Err(Error::Conflict)));
    assert!(matches!(stale.reload(&update), Err(Error::Conflict)));
    assert_eq!(stale.generate()?.version, 1);
    assert!(Local.open(&old).is_err());
    assert_eq!(table.generate()?.version, 2);
    assert_eq!(table.generate()?.toml, update.toml);
    assert!(table.append(midnight()).is_err());
    assert!(!dir.path().join("1969").exists());
    let writer = table.open_partition(EPOCH)?;
    assert!(matches!(
        writer.accept(Batch::durable(vec![trade(2, 1), trade(3, 2)])),
        Err(Error::Backpressure)
    ));
    assert!(matches!(
        writer.insert_columns(
            Batch::durable(vec![columns(&[2, 3], &[1, 2])]),
            &InsertOptions::default()
        ),
        Err(Error::Backpressure)
    ));
    drop(writer);
    drop(table);
    let saved = DailyTable::load(dir.path())?.generate()?;
    assert_eq!(saved.version, 2);
    assert_eq!(saved.toml, update.toml);
    let reopened = Local.open(&saved)?;
    assert_eq!(
        reopened.file(reopened.partition(&key(0))?)?,
        "1970/01/01.mpart"
    );
    assert_eq!(read(&reopened.open_partition(EPOCH)?)?, [trade(1, 0)]);
    Ok(())
}

#[test]
fn inaccessible_or_malformed_tables_never_initialize_a_partition() -> Result<()> {
    let dir = tempdir()?;
    let missing = dir.path().join("missing");
    let config = settings(&missing)?;
    assert!(Local.create(&config).is_err());
    assert!(Local.open(&config).is_err());
    assert!(!missing.exists());
    let config = settings(dir.path())?;
    assert!(Local.open(&config).is_err());
    fs::write(dir.path().join(CONFIG), "generation = -2")?;
    assert!(matches!(Local.open(&config), Err(Error::InvalidSchema)));
    assert!(Local.create(&config).is_err());
    assert_eq!(
        fs::read_to_string(dir.path().join(CONFIG))?,
        "generation = -2"
    );
    let (_temp, table) = create()?;
    assert!(table.create_partition(&vec![0]).is_err());
    for id in [16_770_920, 22_620_412] {
        assert!(matches!(
            table.open_partition(id),
            Err(Error::ContractMismatch)
        ));
    }
    Ok(())
}
