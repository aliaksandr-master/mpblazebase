use super::*;
use crate::engine::tests::trades;

pub(super) fn daily_settings(path: &Path) -> Result<Settings> {
    let mut spec = trades::options();
    let clock = &mut spec.schema.fields[1];
    clock.data_type.name = "timestamp".into();
    clock.data_type.parameters = vec!["ns".into()];
    spec.schema.key_fields.push(clock.id);
    Settings::daily(path, spec.table_id, spec.schema, 2)
}

#[test]
fn interrupted_reload_fences_all_operations_that_need_a_binding() -> Result<()> {
    let root = tempfile::tempdir()?;
    let settings = daily_settings(root.path())?;
    let table = Local.create(&settings)?;
    std::thread::scope(|scope| {
        let owner = scope.spawn(|| {
            let _guard = table.active.write().unwrap();
            panic!("simulated reload failure");
        });
        assert!(owner.join().is_err());
    });
    let key = 0_i64.to_le_bytes().to_vec();
    for result in [
        table.generate().map(drop),
        table.run_ttl(19_700_101).map(drop),
        table.inspect_route(0).map(drop),
        table.reload(&settings),
        table.open_partition(19_700_101).map(drop),
        table.create_partition(&key).map(drop),
        table
            .append(Batch::durable(vec![trades::trade(1, 0)]))
            .map(drop),
    ] {
        assert!(matches!(result, Err(Error::UnknownOutcome)));
    }
    assert_eq!(Local.open(&settings)?.generate()?.version, 1);
    Ok(())
}

#[test]
fn sweep_reports_an_unreadable_directory_before_visiting_any_days() -> Result<()> {
    use std::time::{Duration, Instant};

    let root = tempfile::tempdir()?;
    let mut table = Local.create(&daily_settings(root.path())?)?;
    table.root = Arc::new(TableRoot::invalid_directory_for_test()?);
    table.maintenance = Some(ttl::Maintenance::start(&table)?);
    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        let status = table.ttl_maintenance_status()?.ok_or(Error::Unsupported)?;
        if status.completed_sweeps > 0 {
            assert_eq!(status.visited_partitions, 0);
            assert_eq!(status.busy_partitions, 0);
            assert!(status.last_error.is_some(), "{status:?}");
            return Ok(());
        }
        assert!(Instant::now() < deadline, "TTL sweep timed out: {status:?}");
        std::thread::sleep(Duration::from_millis(25));
    }
}

#[test]
fn versioned_daily_ttl_survives_reopen_and_rejects_sealing() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut spec = trades::options();
    let clock = &mut spec.schema.fields[1];
    clock.data_type.name = "timestamp".into();
    clock.data_type.parameters = vec!["ns".into()];
    spec.schema.key_fields.push(clock.id);
    spec.schema.fields.push(crate::schema::Field {
        id: 3,
        name: "revision".into(),
        ..spec.schema.fields[0].clone()
    });
    spec.schema.revision_field = Some(3);
    let mut settings = Settings::daily_versioned(root.path(), spec.table_id, spec.schema, 2)?;
    settings.toml.insert_str(0, "ttl = []\n");
    assert!(matches!(settings.enable_sealing(), Err(Error::Unsupported)));
    let table = Local.create(&settings)?;
    let writer = table.create_partition(&0_i64.to_le_bytes().to_vec())?;
    assert!(writer.header.mutations());
    assert!(writer.header.table_ttl());
    drop(writer);
    drop(table);
    let reopened = DailyTable::load(root.path())?;
    reopened.run_ttl(19_700_101)?;
    Ok(())
}

#[test]
fn load_fails_closed_for_invalid_table_documents_and_routes() -> Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("mpblaze.toml");
    std::fs::write(&path, "ttl = [")?;
    assert!(matches!(
        DailyTable::load(root.path()),
        Err(Error::InvalidSchema)
    ));
    assert!(matches!(DailyTable::load(&path), Err(Error::Io(_))));
    assert!(matches!(route(19_709_901), Err(Error::ContractMismatch)));
    assert!(matches!(route(19_700_199), Err(Error::ContractMismatch)));
    let binding = Binding {
        index: 1,
        day: 0,
        max_rows: 1,
    };
    assert!(matches!(
        binding.check_rows(&[vec![]]),
        Err(Error::ContractMismatch)
    ));
    Ok(())
}
