use super::*;
use crate::{
    engine::{Cell, CompactionOptions, tests::trades},
    write::Batch,
};
const ID: u64 = 19_700_101;

fn config(root: &Path, version: u64) -> Result<Settings> {
    let opts = trades::options();
    let mut schema = opts.schema;
    schema.version = version;
    let mut time = schema.fields[1].clone();
    time.id = 3;
    time.name = "event_time".into();
    time.data_type.name = "timestamp".into();
    time.data_type.parameters = vec!["ns".into()];
    schema.fields.push(time);
    schema.key_fields.push(3);
    if version > 1 {
        let mut fee = schema.fields[1].clone();
        fee.id = 8;
        fee.name = "fee".into();
        fee.nullable = true;
        schema.fields.push(fee);
    }
    let mut result = Settings::daily(root, opts.table_id, schema, 3)?;
    result.version = version;
    result.toml = result
        .toml
        .replacen("generation = 1", &format!("generation = {version}"), 1);
    Ok(result)
}

#[test]
fn old_or_new_generation_remains_after_interrupted_publication() -> Result<()> {
    for switched in [false, true] {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let owner = EvolvingDay::create(config(root, 1)?, ID)?;
        let plan = owner.candidate(&config(root, 2)?.toml, false)?;
        let (_, old) = owner.current()?;
        let result = owner.install(&plan, |root, day, next| {
            if switched {
                root.switch_day(Some(day.head()), next.head())?;
                Err(Error::UnknownOutcome)
            } else {
                Err(Error::OutOfSpace)
            }
        });
        if switched {
            assert!(matches!(result, Err(Error::UnknownOutcome)));
            assert!(matches!(owner.current(), Err(Error::UnknownOutcome)));
            assert!(owner.candidate(&plan.to.toml, false).is_err());
            assert!(owner.validate(&plan).is_err());
            assert!(owner.explain(&plan).is_err());
            assert!(owner.execute(&plan).is_err());
            assert!(owner.preview(&plan).is_err());
            assert!(matches!(old.flush(), Err(Error::UnknownOutcome)));
        } else {
            assert!(matches!(result, Err(Error::OutOfSpace)));
            let row = vec![Cell::U64(42), Cell::I64(4), Cell::I64(0)];
            old.accept(Batch::durable(vec![row]))?;
        }
        drop(old);
        drop(owner);
        let reopened = EvolvingDay::open(root)?;
        let (settings, file) = reopened.current()?;
        assert_eq!(settings.version, if switched { 2 } else { 1 });
        assert_eq!(file.snapshot()?.visible_through(), u64::from(!switched));
        if !switched {
            reopened.migration(&plan).migrate(&plan.schema)?;
            assert_eq!(reopened.current()?.0.version, 2);
        }
    }
    Ok(())
}

#[test]
fn refuse_a_busy_bank_or_a_stale_contract_before_copy() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let owner = EvolvingDay::create(config(root, 1)?, ID)?;
    let mut plan = owner.candidate(&config(root, 2)?.toml, false)?;
    let (_, old) = owner.current()?;
    {
        let _busy = old.rewrite.lock().map_err(|_| Error::Conflict)?;
        assert!(matches!(owner.preview(&plan), Err(Error::Conflict)));
        assert!(matches!(owner.execute(&plan), Err(Error::Conflict)));
    }
    assert!(matches!(
        owner.migration(&plan).rebuild(&plan.schema),
        Err(Error::Unsupported)
    ));
    plan.schema.to.name.push('x');
    assert!(matches!(
        owner.validate(&plan),
        Err(Error::ContractMismatch)
    ));
    let real = owner.candidate(&config(root, 2)?.toml, false)?;
    assert!(matches!(
        owner.migration(&real).validate(&plan.schema),
        Err(Error::ContractMismatch)
    ));
    plan.from.version = 0;
    assert!(matches!(owner.execute(&plan), Err(Error::Conflict)));
    let mut settings = config(root, 1)?;
    settings.enable_sealing()?;
    assert!(matches!(
        EvolvingDay::create(settings, ID),
        Err(Error::Unsupported)
    ));
    assert!(matches!(
        owner.proposed(Path::new("../next.toml"), false),
        Err(Error::Unsupported)
    ));
    old.rewrite(&CompactionOptions::default(), false)?;
    assert_eq!(owner.execute(&real)?.rows, 0);
    assert!(matches!(owner.execute(&real), Err(Error::Conflict)));
    Ok(())
}

#[test]
fn an_append_after_the_copy_snapshot_prevents_cutover() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let owner = EvolvingDay::create(config(dir.path(), 1)?, ID)?;
    let (settings, file) = owner.current()?;
    let old = file.snapshot()?;
    let next = Day {
        settings,
        nonce: 17,
        file: Arc::clone(&file),
    };
    std::thread::scope(|scope| {
        let file = Arc::clone(&file);
        scope
            .spawn(move || {
                file.accept(Batch::durable(vec![vec![
                    Cell::U64(42),
                    Cell::I64(4),
                    Cell::I64(0),
                ]]))
            })
            .join()
            .map_err(|_| Error::Conflict)?
    })?;
    assert!(matches!(
        owner.cutover(&file, &old, next, |_, _, _| panic!(
            "stale candidate published"
        )),
        Err(Error::Conflict)
    ));
    assert_eq!(owner.current()?.1.snapshot()?.visible_through(), 1);
    Ok(())
}

#[test]
fn missing_documents_bad_dates_and_closed_sources_reject_migration() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let absent = root.join("missing");
    assert!(EvolvingDay::open(&absent).is_err());
    assert!(EvolvingDay::open(root).is_err());
    assert!(EvolvingDay::create(config(&absent, 1)?, ID).is_err());
    assert!(EvolvingDay::create(config(root, 1)?, 19_700_132).is_err());
    let mut invalid = config(root, 1)?;
    invalid.version = 9;
    assert!(EvolvingDay::create(invalid, ID).is_err());
    let mut oversized = config(root, 1)?;
    oversized
        .toml
        .push_str(&" ".repeat(TableRoot::DAY_TEXT_LIMIT + 1 - oversized.toml.len()));
    assert!(matches!(
        EvolvingDay::create(oversized, ID),
        Err(Error::Unsupported)
    ));
    let owner = EvolvingDay::create(config(root, 1)?, ID)?;
    assert!(EvolvingDay::create(config(root, 1)?, ID).is_err());
    assert!(owner.proposed(Path::new("absent"), false).is_err());
    let mut plan = owner.candidate(&config(root, 2)?.toml, false)?;
    plan.to.version = 5;
    assert!(owner.validate(&plan).is_err());
    plan.to.version = 2;
    let (_, source) = owner.current()?;
    source.shutdown()?;
    assert!(matches!(owner.preview(&plan), Err(Error::StaleOwner)));
    assert!(matches!(owner.execute(&plan), Err(Error::StaleOwner)));
    drop(owner);
    assert!(matches!(EvolvingDay::open(root), Err(Error::Conflict)));
    drop(source);
    std::fs::write(root.join("mpblaze-day.toml"), "bad")?;
    assert!(matches!(
        EvolvingDay::create(config(root, 1)?, ID),
        Err(Error::Corrupt)
    ));
    Ok(())
}

#[test]
fn invalid_pointer_target_or_unreadable_source_cannot_replace_the_head() -> Result<()> {
    use std::{
        fs,
        io::{Seek, SeekFrom, Write},
    };
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let owner = EvolvingDay::create(config(root, 1)?, ID)?;
    let plan = owner.candidate(&config(root, 2)?.toml, false)?;
    let (_, old) = owner.current()?;
    old.accept(Batch::durable(vec![vec![
        Cell::U64(42),
        Cell::I64(4),
        Cell::I64(0),
    ]]))?;
    let (_, nonce, _) = owner.root.day_head()?;
    let path = root.join(format!("day-{ID}-{nonce}.mpart"));
    let mut data = fs::OpenOptions::new().write(true).open(&path)?;
    data.seek(SeekFrom::End(-32))?;
    data.write_all(&[0; 32])?;
    data.sync_all()?;
    drop(data);
    assert!(matches!(owner.preview(&plan), Err(Error::Corrupt)));
    assert!(matches!(owner.execute(&plan), Err(Error::Corrupt)));
    assert_eq!(owner.current()?.0.version, 1);
    drop(old);
    drop(owner);
    let pinned = TableRoot::open(root)?;
    let lease = pinned.lock_day()?;
    let (_, _, text) = pinned.day_head()?;
    pinned.switch_day(Some((ID, nonce, &text)), (ID, nonce, "invalid"))?;
    drop(lease);
    assert!(EvolvingDay::open(root).is_err());
    let lease = pinned.lock_day()?;
    pinned.switch_day(Some((ID, nonce, "invalid")), (0, nonce, &text))?;
    drop(lease);
    assert!(EvolvingDay::open(root).is_err());
    Ok(())
}

#[test]
fn rejected_plan_and_closed_owner_cannot_reach_the_switch() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let owner = EvolvingDay::create(config(root, 1)?, ID)?;
    let plan = owner.candidate(&config(root, 2)?.toml, false)?;
    let mut invalid = owner.candidate(&plan.to.toml, false)?;
    invalid.schema.to.fields.pop();
    let bound = owner.migration(&plan);
    assert!(bound.migrate(&invalid.schema).is_err());
    assert!(bound.rebuild(&invalid.schema).is_err());
    let (mut current, file) = owner.current()?;
    current.version = 99;
    assert!(validate(&current, &plan).is_err());
    let guard = file.snapshot()?;
    let candidate = || Day {
        settings: plan.to.clone(),
        nonce: 88,
        file: Arc::clone(&file),
    };
    file.shutdown()?;
    assert!(
        owner
            .cutover(&file, &guard, candidate(), |_, _, _| Ok(()))
            .is_err()
    );
    std::thread::scope(|scope| {
        assert!(
            scope
                .spawn(|| {
                    let _guard = file.state.lock().unwrap();
                    panic!("simulated failure holding the writer lock")
                })
                .join()
                .is_err()
        );
    });
    assert!(owner.current().is_err());
    assert!(owner.explain(&plan).is_err());
    assert!(
        owner
            .cutover(&file, &guard, candidate(), |_, _, _| Ok(()))
            .is_err()
    );
    Ok(())
}

#[test]
fn poisoned_switch_fails_closed_even_when_the_file_is_healthy() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let owner = EvolvingDay::create(config(root, 1)?, ID)?;
    let plan = owner.candidate(&config(root, 2)?.toml, false)?;
    let (settings, file) = owner.current()?;
    let guard = file.snapshot()?;
    std::thread::scope(|scope| {
        assert!(
            scope
                .spawn(|| {
                    let _guard = owner.active.write().unwrap();
                    panic!("simulated failure holding the owner lock")
                })
                .join()
                .is_err()
        );
    });
    assert!(owner.validate(&plan).is_err());
    let next = Day {
        settings,
        nonce: 11,
        file: Arc::clone(&file),
    };
    assert!(
        owner
            .cutover(&file, &guard, next, |_, _, _| Ok(()))
            .is_err()
    );
    Ok(())
}

#[test]
fn unsupported_target_settings_never_create_a_generation() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let owner = EvolvingDay::create(config(root, 1)?, ID)?;
    let mut plan = owner.candidate(&config(root, 2)?.toml, false)?;
    plan.to.enable_sealing()?;
    assert!(matches!(owner.explain(&plan), Err(Error::Unsupported)));
    assert!(owner.validate(&plan).is_err());
    assert!(owner.preview(&plan).is_err());
    assert!(owner.execute(&plan).is_err());
    let wrong = owner.root.day_head()?;
    owner
        .root
        .switch_day(Some((ID, wrong.1, &wrong.2)), (ID, 89, &wrong.2))?;
    let plan = owner.candidate(&config(root, 2)?.toml, false)?;
    assert!(matches!(owner.execute(&plan), Err(Error::Conflict)));
    owner.current()?.1.flush()?;
    Ok(())
}

#[test]
fn a_closed_or_stale_handle_cannot_refresh_an_earlier_plan() -> Result<()> {
    use crate::{
        engine::ViewCatalog,
        materialization::{Materializer, Policy},
    };
    let dir = tempfile::tempdir()?;
    let owner = EvolvingDay::create(config(dir.path(), 1)?, ID)?;
    let (_, source) = owner.current()?;
    source.accept(Batch::durable(vec![vec![
        Cell::U64(42),
        Cell::I64(4),
        Cell::I64(0),
    ]]))?;
    let views = ViewCatalog::from_toml(
        &source,
        "generation=1\n[views.g]\nselect=['sum(price_ticks)']\ngroup_by=['trade_id']\n[views.r]\nselect=['price_ticks']",
    )?;
    let saved = views.materialized("g", &source, Policy::OnCompaction, &[])?;
    assert!(
        views
            .materialized("unknown", &source, Policy::Disabled, &[])
            .is_err()
    );
    assert!(
        views
            .materialized("g", &source, Policy::Disabled, &[vec![1]])
            .is_err()
    );
    assert!(
        views
            .materialized("r", &source, Policy::Disabled, &[])
            .is_err()
    );
    {
        let _busy = source.rewrite.lock().map_err(|_| Error::Conflict)?;
        assert!(saved.refresh("g", 1).is_err());
    }
    saved.refresh("g", 1)?;
    let guard = source.snapshot()?;
    let plan = owner.candidate(&config(dir.path(), 2)?.toml, false)?;
    owner.execute(&plan)?;
    assert!(matches!(saved.refresh("g", 1), Err(Error::StaleOwner)));
    assert_eq!(saved.read(&guard)?.rows[0][1], Cell::I128(4));
    let (_, target) = owner.current()?;
    assert_eq!(
        views
            .materialized("g", &source, Policy::Disabled, &[])?
            .read(&guard)?
            .rows,
        views
            .projected(&target)?
            .bind("g", &target.snapshot()?)?
            .read(&[])?
    );
    let differing = owner.candidate(&plan.to.toml, false);
    assert!(differing.is_err());
    let bound = owner.migration(&plan);
    assert!(bound.migrate(&plan.schema).is_err());
    assert!(bound.rebuild(&plan.schema).is_err());
    Ok(())
}

#[test]
fn a_writer_paused_during_encoding_loses_admission_on_switch() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let owner = EvolvingDay::create(config(dir.path(), 1)?, ID)?;
    let (_, source) = owner.current()?;
    let plan = owner.candidate(&config(dir.path(), 2)?.toml, false)?;
    let payload = crate::engine::data::encode(
        source.schema(),
        &[vec![Cell::U64(42), Cell::I64(4), Cell::I64(0)]],
    )?;
    let result = source.publish(1, payload.len(), || {
        owner.execute(&plan)?;
        Ok(payload)
    });
    assert!(matches!(result, Err(Error::StaleOwner)));
    assert_eq!(owner.current()?.1.snapshot()?.visible_through(), 0);
    assert_eq!(source.snapshot()?.visible_through(), 0);
    assert!(owner.explain(&plan).is_err());
    Ok(())
}

#[test]
fn descriptor_budget_includes_compaction_features() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let mut def = settings::parse(&config(temp.path(), 1)?)?;
    let len = crate::engine::Header::requested(&def.options(ID)?)?
        .encode()?
        .len();
    def.schema.schema_hash.clear();
    def.schema.contract_hash.clear();
    def.schema.fields[1]
        .name
        .push_str(&"x".repeat(1024 * 1024 - len));
    assert_eq!(
        crate::engine::Header::requested(&def.options(ID)?)?
            .encode()?
            .len(),
        1024 * 1024
    );
    assert!(options(&def, ID).is_err());
    Ok(())
}

#[test]
fn failed_source_or_target_check_stops_the_switch() -> Result<()> {
    for old in [false, true] {
        let temp = tempfile::tempdir()?;
        let owner = EvolvingDay::create(config(temp.path(), 1)?, ID)?;
        let (settings, file) = owner.current()?;
        let def = settings::parse(&settings)?;
        let (nonce, target) = create(&owner.root, &options(&def, ID)?.0)?;
        let next = Day {
            settings,
            nonce,
            file: Arc::new(target),
        };
        let guard = file.snapshot()?;
        let corrupted = if old { owner.root.day_head()?.1 } else { nonce };
        let path = temp.path().join(format!("day-{ID}-{corrupted}.mpart"));
        std::fs::OpenOptions::new()
            .write(true)
            .open(path)?
            .set_len(0)?;
        assert!(matches!(
            owner.cutover(&file, &guard, next, |_, _, _| panic!(
                "corrupt day accepted"
            )),
            Err(Error::Corrupt)
        ));
        assert_eq!(owner.root.day_head()?.2, config(temp.path(), 1)?.toml);
    }
    Ok(())
}
