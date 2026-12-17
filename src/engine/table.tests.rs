use super::*;
use crate::engine::tests::trades;

#[test]
fn interrupted_reload_fences_all_operations_that_need_a_binding() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut spec = trades::options();
    let clock = &mut spec.schema.fields[1];
    clock.data_type.name = "timestamp".into();
    clock.data_type.parameters = vec!["ns".into()];
    spec.schema.key_fields.push(clock.id);
    let settings = Settings::daily(root.path(), spec.table_id, spec.schema, 2)?;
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
