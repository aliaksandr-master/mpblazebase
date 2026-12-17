use super::*;
use crate::{
    accelerators::{FileFactory, FileOptions},
    codegen::Mode,
    concurrency::Snapshots,
    engine::{Cell, Local, ViewArtifact, ViewValue, named::typed, tests::trades},
    schema::Field,
    views::Executor,
    write::{Batch, Writer},
};

const SOURCE: &str = r"
generation = 1
[views.prices]
select = ['trade_id', 'price_ticks']
parameters = { cutoff = 'i64' }
filter = 'price_ticks > :cutoff'
[views.total]
select = ['sum(price_ticks)']
";

fn extended() -> FileOptions {
    let mut options = trades::options();
    options.schema.version += 1;
    options.schema.fields.push(Field {
        id: 8,
        name: "fee".into(),
        nullable: true,
        ..options.schema.fields[1].clone()
    });
    options
}

fn fixture() -> Result<(tempfile::TempDir, Partition, Partition, ViewCatalog)> {
    let dir = tempfile::tempdir()?;
    let old = Local.create_file(&dir.path().join("original"), &trades::options())?;
    let new = Local.create_file(&dir.path().join("extended"), &extended())?;
    old.accept(Batch::durable(vec![trades::trade(42, 120)]))?;
    new.accept(Batch::durable(vec![
        vec![Cell::U64(42), Cell::I64(120), Cell::Null],
        vec![Cell::U64(43), Cell::I64(90), Cell::I64(7)],
    ]))?;
    let catalog = ViewCatalog::from_toml(&old, SOURCE)?;
    Ok((dir, old, new, catalog))
}

fn artifact(binding: &ViewBinding<'_>) -> Result<ViewArtifact> {
    let schema = binding.file.schema();
    Ok(ViewArtifact::new(
        schema.schema_hash.clone(),
        typed::signature(schema, binding.plan())?,
        binding.plan().clone(),
    ))
}

#[test]
fn original_rows_and_aggregates_remain_typed_on_an_extended_file() -> Result<()> {
    let (_dir, old, new, catalog) = fixture()?;
    let before = old.snapshot()?;
    let after = new.snapshot()?;
    let args = [ViewValue::signed(80)];
    let original = catalog.projected(&old)?.bind("prices", &before)?;
    let generated = artifact(&original)?;
    let projection = catalog.projected(&new)?;
    let prices = projection.bind("prices", &after)?;
    let expected = [trades::trade(42, 120), trades::trade(43, 90)];
    assert_eq!(original.read(&args)?, expected[..1]);
    assert_eq!(prices.query(&args)?.projection, [1, 2]);
    assert_eq!(prices.read(&args)?, expected);
    assert_eq!(
        prices.execute(&after, &original.plan().clone(), &args)?,
        expected
    );
    let total = projection.bind("total", &after)?;
    let sum = artifact(&catalog.bind("total", &old, &before)?)?;
    for mode in [Mode::Dynamic, Mode::Compiled, Mode::Hybrid] {
        assert_eq!(generated.execute(&prices, mode, &after, &args)?, expected);
        assert_eq!(sum.read(&total, mode, &[])?, [vec![Cell::I128(210)]]);
    }

    let fresh = ViewCatalog::from_toml(&new, SOURCE)?;
    let full = fresh.bind("prices", &new, &after)?;
    assert_ne!(prices.plan().view_hash, full.plan().view_hash);
    assert!(matches!(
        generated.read(&full, Mode::Compiled, &args),
        Err(Error::ContractMismatch)
    ));
    assert!(matches!(
        generated.validate(new.schema(), prices.plan()),
        Err(Error::ContractMismatch)
    ));
    assert!(matches!(
        prices.execute(&after, full.plan(), &args),
        Err(Error::ContractMismatch)
    ));
    assert!(matches!(
        catalog.bind("prices", &new, &after),
        Err(Error::ContractMismatch)
    ));
    assert!(matches!(
        fresh.projected(&old),
        Err(Error::ContractMismatch)
    ));
    assert!(matches!(
        projection.bind("prices", &before),
        Err(Error::InvalidSnapshot)
    ));
    assert!(matches!(
        projection.bind("missing", &after),
        Err(Error::Unsupported)
    ));
    Ok(())
}

#[test]
fn reload_preserves_pinned_plans_and_rejects_stale_code_and_unknown_columns() -> Result<()> {
    let (_dir, old, new, catalog) = fixture()?;
    let before = old.snapshot()?;
    let after = new.snapshot()?;
    let generated = artifact(&catalog.bind("prices", &old, &before)?)?;
    let projection = catalog.projected(&new)?;
    let pinned = projection.bind("prices", &after)?;
    let fees = "generation=2\n[views.fees]\nselect=['fee']";
    assert!(catalog.reload(fees).is_err());
    let fresh = ViewCatalog::from_toml(&new, fees)?;
    assert_eq!(
        fresh.bind("fees", &new, &after)?.read(&[])?,
        [vec![Cell::Null], vec![Cell::I64(7)]]
    );
    catalog.reload(
        &SOURCE
            .replace("generation = 1", "generation = 2")
            .replace('>', "<"),
    )?;
    let current = projection.bind("prices", &after)?;
    assert_eq!((pinned.generation(), current.generation()), (1, 2));
    let args = [ViewValue::signed(100)];
    assert_eq!(
        generated.read(&pinned, Mode::Compiled, &args)?,
        [trades::trade(42, 120)]
    );
    assert!(matches!(
        generated.read(&current, Mode::Compiled, &args),
        Err(Error::ContractMismatch)
    ));
    for mode in [Mode::Dynamic, Mode::Hybrid] {
        assert_eq!(
            generated.read(&current, mode, &args)?,
            [trades::trade(43, 90)]
        );
    }
    Ok(())
}

#[test]
fn reject_every_change_except_an_exact_match_or_nullable_extension() {
    let original = trades::options().schema;
    let next = extended().schema;
    assert!(compatible(&original, &next));
    let reject = |edit: fn(&mut Record)| {
        let mut candidate = next.clone();
        edit(&mut candidate);
        assert!(!compatible(&original, &candidate));
    };
    reject(|s| s.version = 1);
    reject(|s| s.name.push('x'));
    reject(|s| s.contract_hash.push(1));
    reject(|s| s.key_fields.clear());
    reject(|s| s.sort_key.clear());
    reject(|s| s.revision_field = Some(2));
    reject(|s| s.fields.swap(0, 1));
    reject(|s| s.fields[1].id = 5);
    reject(|s| s.fields[1].data_type.name = "u64".into());
    reject(|s| s.fields[1].nullable = true);
    reject(|s| s.fields.truncate(2));
    reject(|s| s.fields[2].nullable = false);
    reject(|s| s.fields[2].historical_default = Some(vec![1]));

    let mut later = next.clone();
    later.version = 3;
    later.fields.push(Field {
        id: 9,
        name: "cost".into(),
        ..next.fields[2].clone()
    });
    assert!(compatible(&original, &later));
    assert!(compatible(&next, &later));
    later.fields[3].nullable = false;
    assert!(!compatible(&original, &later));
}

#[test]
fn broken_optional_state_cannot_change_exact_or_projected_aggregates() -> Result<()> {
    use crate::materialization::Policy;
    let temp = tempfile::tempdir()?;
    let mut profile = trades::options();
    profile.enable_compaction()?;
    let file = Local.create_file(&temp.path().join("old"), &profile)?;
    file.accept(Batch::durable(vec![trades::trade(42, 1)]))?;
    let catalog = ViewCatalog::from_toml(
        &file,
        "generation=1\n[views.total]\nselect=['sum(price_ticks)']\ngroup_by=['trade_id']",
    )?;
    let saved = catalog.materialized("total", &file, Policy::OnCompaction, &[])?;
    saved.refresh_report(1)?;
    let original = file.state()?.disk.saved()?.ok_or(Error::Corrupt)?;
    let snapshot = file.snapshot()?;
    let projected = catalog.projected(&file)?;
    let expected = projected.bind("total", &snapshot)?.read(&[])?;
    for bad in [vec![0], b"MPL1\0\0\0\0\x01\0\0\0x".to_vec()] {
        let digest = file
            .state()?
            .disk
            .write_saved(original.key, 1, false, &bad)?
            .digest;
        let fallback = saved.read(&snapshot)?;
        assert_eq!(fallback.reason, "unverified_state");
        assert_eq!(fallback.rows, expected);
        // Model a decoder error even on the fast path after a cache hit.
        file.state()?.saved_digest = Some(digest);
        assert!(saved.read(&snapshot).is_err());
        assert_eq!(projected.bind("total", &snapshot)?.read(&[])?, expected);
    }
    file.accept(Batch::durable(vec![trades::trade(42, 2)]))?;
    let after = file.snapshot()?;
    assert!(saved.read(&after).is_err());
    let bad = file
        .state()?
        .disk
        .write_saved(original.key, 2, false, &[0])?;
    file.state()?.saved_digest = Some(bad.digest);
    file.accept(Batch::durable(vec![trades::trade(42, 3)]))?;
    assert!(saved.read(&file.snapshot()?).is_err());
    assert_eq!(
        projected.bind("total", &file.snapshot()?)?.read(&[])?[0][1],
        Cell::I128(6)
    );
    Ok(())
}
