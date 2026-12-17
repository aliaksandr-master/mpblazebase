use crate::{common::options, read};
use mpblaze_base::{
    Error, Result,
    concurrency::{Snapshot, Snapshots},
    config::Settings,
    engine::{Cell, CompactionOptions, EvolvingDay, Row, ViewCatalog},
    migration::{ConfigurationMigrator, Migrator},
    mutation::Version,
    query::Reader,
    schema::Record,
    write::{Batch, Writer},
};
use std::{fs, path::Path};

const DAY: u64 = 19_700_101;
const TABLE: [u8; 16] = [42; 16];

fn schema(version: u64, versioned: bool) -> Record {
    let mut schema = options().schema;
    schema.version = version;
    let mut clock = schema.fields[1].clone();
    clock.name = "ts".into();
    clock.id = 7;
    clock.data_type.name = "timestamp".into();
    clock.data_type.parameters = vec!["ns".into()];
    schema.fields.push(clock);
    schema.key_fields.push(7);
    if versioned {
        let mut rev = schema.fields[0].clone();
        rev.id = 4;
        rev.name = "revision".into();
        schema.fields.push(rev);
        schema.revision_field = Some(4);
    }
    if version > 1 {
        let mut fee = schema.fields[1].clone();
        fee.id = 8;
        fee.name = "fee_ticks".into();
        fee.nullable = true;
        schema.fields.push(fee);
    }
    schema
}

fn proposed(root: &Path, record: Record, id: [u8; 16]) -> Result<String> {
    let next = if record.revision_field.is_some() {
        Settings::daily_versioned(root, id, record, 7)?
    } else {
        Settings::daily(root, id, record, 7)?
    };
    Ok(next.toml.replacen("generation = 1", "generation = 2", 1))
}

fn trade(id: u64, price: i64) -> Row {
    vec![Cell::U64(id), Cell::I64(price), Cell::I64(0)]
}

#[test]
fn old_queries_keep_their_contract_while_new_writes_preserve_fees() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let config = Settings::daily(root, TABLE, schema(1, false), 7)?;
    let owner = EvolvingDay::create(config.clone(), DAY)?;
    assert!(matches!(EvolvingDay::open(root), Err(Error::Conflict)));
    let (_, a) = owner.current()?;
    a.accept(Batch::durable(vec![trade(42, 1), trade(43, 2)]))?;
    a.accept(Batch::durable(vec![trade(44, 3)]))?;
    a.rewrite(&CompactionOptions::default(), false)?;
    let snapshot = a.snapshot()?;
    let views = ViewCatalog::from_toml(&a, "generation=1\n[views.prices]\nselect=['price_ticks']")?;
    let pinned = views.bind("prices", &a, &snapshot)?;
    let next = proposed(root, schema(2, false), TABLE)?;
    fs::write(root.join("next.toml"), &next)?;
    let plan = owner.proposed(Path::new("next.toml"), false)?;
    let before = fs::read(root.join("mpblaze-day.toml"))?;
    let preview = owner.preview(&plan)?;
    assert_eq!(fs::read(root.join("mpblaze-day.toml"))?, before);
    assert_eq!((preview.through, preview.rows, preview.visible), (2, 3, 3));
    let actual = owner.execute(&plan)?;
    assert_eq!(actual, preview);
    let (active, d) = owner.current()?;
    assert_eq!(active.version, 2);
    assert!(matches!(
        a.accept(Batch::durable(vec![trade(50, 5)])),
        Err(Error::StaleOwner)
    ));
    assert!(matches!(owner.preview(&plan), Err(Error::Conflict)));
    let mut new = trade(45, 4);
    new.push(Cell::I64(7));
    assert_eq!(d.accept(Batch::durable(vec![new.clone()]))?, 3);
    new[2] = Cell::I64(-1);
    assert!(d.accept(Batch::durable(vec![new])).is_err());
    let bound = views.projected(&d)?;
    let guard = d.snapshot()?;
    let result = bound.bind("prices", &guard)?.read(&[])?;
    assert_eq!(result.len(), 4);
    assert_eq!(pinned.read(&[])?, result[..3]);
    let key = d.encode_key(&[Cell::U64(43), Cell::I64(0)])?;
    let record = d.get(&guard, &key)?.ok_or(Error::Corrupt)?;
    assert_eq!(record.row[3], Cell::Null);
    assert_eq!(record.version.op_index, 1);
    d.rewrite(&CompactionOptions::default(), false)?;
    assert_eq!(
        d.get(&d.snapshot()?, &key)?.ok_or(Error::Corrupt)?.version,
        record.version
    );
    drop(guard);
    drop(d);
    drop(owner);
    let reopened = EvolvingDay::open(root)?;
    let (_, file) = reopened.current()?;
    let rows = read(&file)?;
    assert_eq!(rows[3][3], Cell::I64(7));
    assert_eq!(file.snapshot()?.visible_through(), 3);
    assert_eq!(snapshot.visible_through(), 2);
    drop(file);
    drop(reopened);
    assert!(matches!(
        EvolvingDay::create(config, DAY),
        Err(Error::Conflict)
    ));
    Ok(())
}

#[test]
fn replacement_keeps_the_winning_token_and_every_superseded_row() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let spec = Settings::daily_versioned(root, TABLE, schema(1, true), 7)?;
    let owner = EvolvingDay::create(spec, DAY)?;
    let (_, file) = owner.current()?;
    let row = |price, rev| {
        let mut r = trade(42, price);
        r.push(Cell::U64(rev));
        r
    };
    file.accept(Batch::durable(vec![row(10, 4), row(11, 4)]))?;
    file.accept(Batch::durable(vec![row(9, 3)]))?;
    let next = proposed(root, schema(2, true), TABLE)?;
    let plan = owner.candidate(&next, false)?;
    let report = owner.preview(&plan)?;
    assert_eq!((report.rows, report.visible), (3, 1));
    owner.migrate(&plan)?;
    let (_, new) = owner.current()?;
    let key = new.encode_key(&[Cell::U64(42), Cell::I64(0)])?;
    let current = new.get(&new.snapshot()?, &key)?.ok_or(Error::Corrupt)?;
    assert_eq!(
        current.version,
        Version {
            revision: 4,
            commit_seq: 1,
            op_index: 1
        }
    );
    assert_eq!(current.row[1], Cell::I64(11));
    assert_eq!(current.row[4], Cell::Null);
    let mut update = row(12, 5);
    update.push(Cell::I64(3));
    assert_eq!(new.accept(Batch::durable(vec![update]))?, 3);
    assert_eq!(read(&new)?[0][4], Cell::I64(3));
    Ok(())
}

#[test]
fn fresh_ids_are_mandatory_and_a_new_key_requires_a_separate_dataset() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let owner = EvolvingDay::create(Settings::daily(root, TABLE, schema(1, false), 7)?, DAY)?;
    let (_, file) = owner.current()?;
    file.accept(Batch::durable(vec![trade(1, 2), trade(1, 3)]))?;
    let mut incompatible = schema(2, false);
    incompatible.fields[1].data_type.name = "i32".into();
    assert!(
        owner
            .candidate(&proposed(root, incompatible, TABLE)?, false)
            .is_err()
    );
    let mut new = schema(2, false);
    new.fields[3].nullable = false;
    assert!(
        owner
            .candidate(&proposed(root, new, TABLE)?, false)
            .is_err()
    );
    let mut fresh = schema(2, false);
    fresh.fields[3].id = 1;
    assert!(proposed(root, fresh, TABLE).is_err());
    let text = proposed(root, schema(2, false), TABLE)?;
    assert!(
        owner
            .candidate(&text.replace("raw", "unknown"), false)
            .is_err()
    );
    let mut rebuilt = schema(2, false);
    rebuilt.key_fields.reverse();
    let key_change = proposed(root, rebuilt.clone(), TABLE)?;
    assert!(owner.candidate(&key_change, false).is_err());
    assert!(owner.candidate(&key_change, true).is_err());
    let new_id = proposed(root, rebuilt, [71; 16])?;
    assert!(owner.candidate(&new_id, false).is_err());
    let plan = owner.candidate(&new_id, true)?;
    assert!(owner.migrate(&plan).is_err());
    owner.migration(&plan).rebuild(&plan.schema)?;
    let (_, target) = owner.current()?;
    assert_eq!(target.schema().key_fields, [7, 1]);
    assert_eq!(read(&target)?.len(), 2);
    assert_eq!(read(&file)?.len(), 2);
    Ok(())
}

#[test]
fn an_unreadable_source_and_a_closed_source_cannot_be_published() -> Result<()> {
    use std::io::{Seek, SeekFrom, Write};
    let temp = tempfile::tempdir()?;
    let root = temp.path();
    let owner = EvolvingDay::create(Settings::daily(root, TABLE, schema(1, false), 7)?, DAY)?;
    let (_, source) = owner.current()?;
    source.accept(Batch::durable(vec![trade(42, 40)]))?;
    let plan = owner.candidate(&proposed(root, schema(2, false), TABLE)?, false)?;
    let head = root.join("mpblaze-day.toml");
    let before = fs::read_to_string(&head)?;
    let nonce = before.split_whitespace().nth(3).ok_or(Error::Corrupt)?;
    let path = root.join(format!("day-{DAY}-{nonce}.mpart"));
    let mut data = fs::OpenOptions::new().write(true).open(path)?;
    data.seek(SeekFrom::End(-32))?;
    data.write_all(&[0; 32])?;
    data.sync_all()?;
    assert!(matches!(owner.preview(&plan), Err(Error::Corrupt)));
    assert!(matches!(owner.execute(&plan), Err(Error::Corrupt)));
    source.shutdown()?;
    assert!(matches!(owner.preview(&plan), Err(Error::StaleOwner)));
    assert!(matches!(owner.execute(&plan), Err(Error::StaleOwner)));
    assert_eq!(fs::read_to_string(&head)?, before);
    Ok(())
}

#[test]
fn malformed_heads_and_unsupported_generations_are_rejected_on_disk() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let config = Settings::daily(root, TABLE, schema(1, false), 7)?;
    assert!(EvolvingDay::open(root).is_err());
    assert!(EvolvingDay::create(config.clone(), 19_700_230).is_err());
    let owner = EvolvingDay::create(config.clone(), DAY)?;
    assert!(EvolvingDay::create(config.clone(), DAY).is_err());
    assert!(owner.proposed(Path::new("other.toml"), false).is_err());
    assert!(owner.proposed(Path::new("../next.toml"), false).is_err());
    let text = proposed(root, schema(2, false), TABLE)?;
    let mut plan = owner.candidate(&text, false)?;
    plan.to.enable_sealing()?;
    assert!(owner.preview(&plan).is_err());
    assert!(owner.execute(&plan).is_err());
    let (_, file) = owner.current()?;
    drop(owner);
    assert!(EvolvingDay::open(root).is_err());
    drop(file);
    fs::write(root.join("mpblaze-day.toml"), "bad")?;
    assert!(matches!(EvolvingDay::open(root), Err(Error::Corrupt)));
    assert!(matches!(
        EvolvingDay::create(config, DAY),
        Err(Error::Corrupt)
    ));
    Ok(())
}

#[test]
fn stale_roots_are_refused_even_on_a_live_writer() -> Result<()> {
    use std::io::{Seek, SeekFrom, Write};
    let temp = tempfile::tempdir()?;
    let root = temp.path();
    let owner = EvolvingDay::create(Settings::daily(root, TABLE, schema(1, false), 7)?, DAY)?;
    let (_, source) = owner.current()?;
    let plan = owner.candidate(&proposed(root, schema(2, false), TABLE)?, false)?;
    let before = fs::read_to_string(root.join("mpblaze-day.toml"))?;
    let nonce = before.split_whitespace().nth(3).ok_or(Error::Corrupt)?;
    let path = root.join(format!("day-{DAY}-{nonce}.mpart"));
    let mut raw = fs::OpenOptions::new().write(true).open(path)?;
    for size in [1, 8] {
        raw.seek(SeekFrom::End(0))?;
        raw.write_all(&vec![1; size])?;
        raw.sync_all()?;
        assert!(owner.preview(&plan).is_err());
        assert!(owner.execute(&plan).is_err());
    }
    drop(raw);
    assert_eq!(source.snapshot()?.visible_through(), 0);
    assert_eq!(fs::read_to_string(root.join("mpblaze-day.toml"))?, before);
    Ok(())
}

#[test]
fn failed_settings_and_lost_document_do_not_authorize_an_existing_owner() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let config = Settings::daily(root, TABLE, schema(1, false), 7)?;
    let owner = EvolvingDay::create(config, DAY)?;
    let mut plan = owner.candidate(&proposed(root, schema(2, false), TABLE)?, false)?;
    plan.to.enable_sealing()?;
    assert!(owner.explain(&plan).is_err());
    let mut plan = owner.candidate(&proposed(root, schema(2, false), TABLE)?, false)?;
    plan.from.version += 1;
    assert!(owner.explain(&plan).is_err());
    assert!(owner.migration(&plan).rebuild(&plan.schema).is_err());
    assert!(owner.migration(&plan).migrate(&plan.schema).is_err());
    plan.from.version -= 1;
    let path = root.join("mpblaze-day.toml");
    fs::rename(&path, root.join("missing.toml"))?;
    assert!(owner.execute(&plan).is_err());
    assert!(!path.exists());
    assert_eq!(owner.current()?.0.version, 1);
    Ok(())
}

#[test]
fn migration_preserves_all_cell_widths_and_float_bits_after_reopen() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let mut record = schema(1, false);
    let mut expected = trade(42, -42);
    for (name, value) in [
        ("bool", Cell::Bool(true)),
        ("i8", Cell::I8(-1)),
        ("i16", Cell::I16(-2)),
        ("i32", Cell::I32(-3)),
        ("i128", Cell::I128(-4)),
        ("u8", Cell::U8(1)),
        ("u16", Cell::U16(2)),
        ("u32", Cell::U32(3)),
        ("u128", Cell::U128(u128::MAX)),
        ("f32", Cell::F32(-0.0)),
        ("f64", Cell::F64(1.5)),
        ("binary", Cell::Binary(vec![0, 255])),
        ("utf8", Cell::Utf8("café".into())),
    ] {
        let mut field = record.fields[0].clone();
        field.id = record.fields.last().ok_or(Error::Corrupt)?.id + 1;
        field.name = format!("value_{name}");
        field.data_type.name = name.into();
        record.fields.push(field);
        expected.push(value);
    }
    let owner = EvolvingDay::create(Settings::daily(root, TABLE, record.clone(), 7)?, DAY)?;
    owner
        .current()?
        .1
        .accept(Batch::durable(vec![expected.clone()]))?;
    record.version += 1;
    let mut fee = record.fields[1].clone();
    fee.id = 30;
    fee.name = "fee_ticks".into();
    fee.nullable = true;
    record.fields.push(fee);
    let plan = owner.candidate(&proposed(root, record, TABLE)?, false)?;
    let preview = owner.preview(&plan)?;
    assert_eq!(
        preview.control,
        3 + (1 << 31) + i128::from(1.5_f64.to_bits())
    );
    assert_eq!(owner.execute(&plan)?, preview);
    drop(owner);
    let active = EvolvingDay::open(root)?;
    let (_, file) = active.current()?;
    let rows = read(&file)?;
    expected.push(Cell::Null);
    assert_eq!(rows, [expected]);
    assert!(matches!(rows[0][12], Cell::F32(v) if v.to_bits() == 1 << 31));
    Ok(())
}

#[test]
fn failed_reduction_does_not_prevent_a_lossless_day_migration() -> Result<()> {
    use mpblaze_base::materialization::{Materializer, Policy};
    let temp = tempfile::tempdir()?;
    let root = temp.path();
    let decimal = |version| {
        let mut record = schema(version, false);
        record.fields[1].data_type.name = "decimal".into();
        record.fields[1].data_type.parameters = vec!["2".into()];
        record
    };
    let owner = EvolvingDay::create(Settings::daily(root, TABLE, decimal(1), 7)?, DAY)?;
    let (_, source) = owner.current()?;
    let views = ViewCatalog::from_toml(
        &source,
        "generation=1\n[views.total]\nselect=['sum(price_ticks)']\ngroup_by=['trade_id']",
    )?;
    let totals = views.materialized("total", &source, Policy::OnCompaction, &[])?;
    for amount in [i128::MAX, 1] {
        source.accept(Batch::durable(vec![vec![
            Cell::U64(7),
            Cell::I128(amount),
            Cell::I64(0),
        ]]))?;
        if amount == i128::MAX {
            totals.refresh("total", 1)?;
        }
    }
    let guard = source.snapshot()?;
    assert!(totals.read(&guard).is_err());
    assert!(totals.refresh("total", 2).is_err());
    assert_eq!(totals.progress("total")?, 1);
    let plan = owner.candidate(&proposed(root, decimal(2), TABLE)?, false)?;
    let report = owner.execute(&plan)?;
    assert_eq!((report.rows, report.control), (2, i128::MIN + 14));
    let (_, file) = owner.current()?;
    assert!(
        views
            .projected(&file)?
            .bind("total", &file.snapshot()?)?
            .read(&[])
            .is_err()
    );
    assert_eq!(read(&file)?.len(), 2);
    Ok(())
}
