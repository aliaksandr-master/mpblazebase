use super::*;
use crate::{
    accelerators::FileFactory,
    concurrency::Snapshots,
    engine::{Local, Partition, ViewCatalog, ViewValue, tests::trades},
    schema::{DataType, Direction},
    write::{Batch, Writer},
};

const SOURCE: &str = r"
generation = 1
[views.prices]
parameters = { cutoff = 'i64' }
select = ['trade_id', 'price_ticks']
filter = 'price_ticks > :cutoff'
";

const MODES: [Mode; 3] = [Mode::Dynamic, Mode::Compiled, Mode::Hybrid];

fn fixture() -> Result<(tempfile::TempDir, Partition, ViewCatalog)> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &trades::options())?;
    file.accept(Batch::durable(vec![
        trades::trade(1, 120),
        trades::trade(2, 90),
    ]))?;
    let catalog = ViewCatalog::from_toml(&file, SOURCE)?;
    Ok((dir, file, catalog))
}

fn artifact(binding: &ViewBinding<'_>, plan: Plan) -> Result<ViewArtifact> {
    let schema = binding.file.schema();
    Ok(ViewArtifact::new(
        schema.schema_hash.clone(),
        typed::signature(schema, binding.plan())?,
        plan,
    ))
}

#[test]
fn matching_modes_pin_the_selected_plan_and_exact_guard() -> Result<()> {
    let (_dir, file, catalog) = fixture()?;
    let guard = file.snapshot()?;
    let other = file.snapshot()?;
    let binding = catalog.bind("prices", &file, &guard)?;
    let generated = artifact(&binding, binding.plan().clone())?;
    generated.validate(file.schema(), binding.plan())?;
    let args = [ViewValue::signed(100)];
    for mode in MODES {
        let selected = generated.select(&binding, mode)?;
        assert_eq!(
            Arc::ptr_eq(&selected.plan, &generated.plan),
            mode != Mode::Dynamic
        );
        assert_eq!(
            generated.execute(&binding, mode, &guard, &args)?,
            [trades::trade(1, 120)]
        );
        assert!(matches!(
            generated.execute(&binding, mode, &other, &args),
            Err(Error::InvalidSnapshot)
        ));
        assert_eq!(
            generated.read(&binding, mode, &[ViewValue::signed(130)])?,
            Vec::<Row>::new()
        );
        assert!(matches!(
            generated.read(&binding, mode, &[]),
            Err(Error::ContractMismatch)
        ));
    }
    Ok(())
}

fn assert_fallback(
    generated: &ViewArtifact,
    binding: &ViewBinding<'_>,
    cutoff: i64,
    expected: &[Row],
) -> Result<()> {
    let args = [ViewValue::signed(cutoff)];
    assert!(matches!(
        generated.validate(binding.file.schema(), binding.plan()),
        Err(Error::ContractMismatch)
    ));
    assert!(matches!(
        generated.read(binding, Mode::Compiled, &args),
        Err(Error::ContractMismatch)
    ));
    for mode in [Mode::Hybrid, Mode::Dynamic] {
        let selected = generated.select(binding, mode)?;
        assert!(Arc::ptr_eq(&selected.plan, &binding.plan));
        assert_eq!(generated.read(binding, mode, &args)?, expected);
    }
    Ok(())
}

#[test]
fn changed_filter_order_or_function_registry_uses_current_definition() -> Result<()> {
    let (_dir, file, catalog) = fixture()?;
    let guard = file.snapshot()?;
    let original = catalog.bind("prices", &file, &guard)?;
    let generated = artifact(&original, original.plan().clone())?;
    let ordered = SOURCE.replace("generation = 1", "generation = 2") + "order = ['price_ticks']";
    catalog.reload(&ordered)?;
    let sorted = catalog.bind("prices", &file, &guard)?;
    assert_fallback(
        &generated,
        &sorted,
        0,
        &[trades::trade(2, 90), trades::trade(1, 120)],
    )?;
    let filtered = SOURCE
        .replace("generation = 1", "generation = 3")
        .replace('>', "<");
    catalog.reload(&filtered)?;
    let current = catalog.bind("prices", &file, &guard)?;
    assert_fallback(&generated, &current, 100, &[trades::trade(2, 90)])?;
    assert_eq!(
        generated.read(&original, Mode::Compiled, &[ViewValue::signed(100)])?,
        [trades::trade(1, 120)]
    );
    // Simulate an older lt function while keeping even the advertised view
    // digest current. The registry check must independently reject it.
    let mut stale = current.plan().clone();
    stale.functions_hash =
        blake3::hash(b"MPBlazeBase/view-functions/v1/and@1,eq@1,ge@1,gt@1,le@1,lt@0,ne@1")
            .as_bytes()
            .to_vec();
    let old_registry = artifact(&current, stale)?;
    assert_fallback(&old_registry, &current, 100, &[trades::trade(2, 90)])
}

#[test]
fn verify_both_trees_even_with_matching_advertised_hashes() -> Result<()> {
    let (_dir, file, catalog) = fixture()?;
    let guard = file.snapshot()?;
    let binding = catalog.bind("prices", &file, &guard)?;
    let generated = artifact(&binding, binding.plan().clone())?;
    let mut forged = binding.plan().clone();
    forged.filter = None;
    assert!(generated.validate(file.schema(), &forged).is_err());
    let changed = artifact(&binding, forged)?;
    assert_fallback(&changed, &binding, 100, &[trades::trade(1, 120)])?;
    let mut plan = binding.plan().clone();
    plan.functions_hash[0] ^= 1;
    assert!(generated.validate(file.schema(), &plan).is_err());
    // Correct hashes alone cannot make an unused argument valid.
    let mut invalid = binding.plan().clone();
    invalid.filter = None;
    fingerprint::seal(file.schema(), &mut invalid)?;
    let sealed = artifact(&binding, invalid.clone())?;
    assert!(sealed.validate(file.schema(), &invalid).is_err());
    let mut deep = binding.plan().clone();
    let mut expr = Expr::Parameter("cutoff".into());
    for _ in 0..10_000 {
        expr = Expr::Call {
            function: "and".into(),
            args: vec![expr],
            data_type: DataType {
                name: "bool".into(),
                parameters: vec![],
            },
        };
    }
    deep.filter = Some(expr);
    let oversized = artifact(&binding, deep)?;
    assert!(generated.validate(file.schema(), &oversized.plan).is_err());
    assert_fallback(&oversized, &binding, 100, &[trades::trade(1, 120)])
}

#[test]
fn reject_forged_schema_and_unverifiable_interface() -> Result<()> {
    let (_dir, file, catalog) = fixture()?;
    let guard = file.snapshot()?;
    let binding = catalog.bind("prices", &file, &guard)?;
    let mut generated = artifact(&binding, binding.plan().clone())?;
    for mutate in [
        (|s: &mut Record| s.version = 0) as fn(&mut Record),
        |s| s.schema_hash[0] ^= 1,
        |s| s.contract_hash[0] ^= 1,
        |s| s.name.push('x'),
        |s| s.key_fields.clear(),
        |s| s.sort_key[0].direction = Direction::Descending,
        |s| s.fields[0].historical_default = Some(vec![1]),
    ] {
        let mut schema = file.schema().clone();
        mutate(&mut schema);
        assert!(generated.validate(&schema, binding.plan()).is_err());
    }
    generated.schema_hash[0] ^= 1;
    assert_fallback(&generated, &binding, 100, &[trades::trade(1, 120)])?;
    let mut generated = artifact(&binding, binding.plan().clone())?;
    generated.signature[0] ^= 1;
    assert!(generated.validate(file.schema(), binding.plan()).is_err());
    let mut plan = binding.plan().clone();
    plan.definition.name.push('x');
    let renamed = artifact(&binding, plan)?;
    for mode in MODES {
        for invalid in [&generated, &renamed] {
            assert!(matches!(
                invalid.read(&binding, mode, &[ViewValue::signed(100)]),
                Err(Error::ContractMismatch)
            ));
        }
    }
    Ok(())
}

#[test]
fn new_schema_requires_exact_compiled_match_and_compatible_dynamic_outputs() -> Result<()> {
    let (dir, file, catalog) = fixture()?;
    let guard = file.snapshot()?;
    let binding = catalog.bind("prices", &file, &guard)?;
    let generated = artifact(&binding, binding.plan().clone())?;
    let mut options = trades::options();
    options.schema.version += 1;
    let other = Local.create_file(&dir.path().join("v2"), &options)?;
    other.accept(Batch::durable(vec![trades::trade(42, 105)]))?;
    let guard = other.snapshot()?;
    let current = ViewCatalog::from_toml(&other, SOURCE)?;
    let binding = current.bind("prices", &other, &guard)?;
    assert_fallback(&generated, &binding, 100, &[trades::trade(42, 105)])?;

    options.schema.fields[1].nullable = true;
    let nullable = Local.create_file(&dir.path().join("nullable"), &options)?;
    let guard = nullable.snapshot()?;
    let current = ViewCatalog::from_toml(&nullable, SOURCE)?;
    let binding = current.bind("prices", &nullable, &guard)?;
    for mode in MODES {
        assert!(matches!(
            generated.read(&binding, mode, &[ViewValue::signed(100)]),
            Err(Error::ContractMismatch)
        ));
    }
    Ok(())
}

#[test]
fn stale_signature_fails_before_reading_a_corrupt_page() -> Result<()> {
    let (_dir, file, catalog) = fixture()?;
    file.state()?.disk.append(b"invalid page", 1)?;
    let guard = file.snapshot()?;
    let original = catalog.bind("prices", &file, &guard)?;
    let generated = artifact(&original, original.plan().clone())?;
    let args = [ViewValue::signed(100)];
    assert!(matches!(original.read(&args), Err(Error::Corrupt)));
    let mut forged = original.plan().clone();
    forged.functions_hash[0] ^= 1;
    let invalid = artifact(&original, forged)?;
    assert!(matches!(
        invalid.read(&original, Mode::Compiled, &args),
        Err(Error::ContractMismatch)
    ));
    assert!(matches!(
        invalid.read(&original, Mode::Hybrid, &args),
        Err(Error::Corrupt)
    ));
    let changed = SOURCE
        .replace("generation = 1", "generation = 2")
        .replace("i64", "u64")
        .replace("price_ticks >", "trade_id >");
    catalog.reload(&changed)?;
    let current = catalog.bind("prices", &file, &guard)?;
    let args = [ViewValue::unsigned(1)];
    assert!(matches!(current.read(&args), Err(Error::Corrupt)));
    for mode in MODES {
        assert!(matches!(
            generated.read(&current, mode, &args),
            Err(Error::ContractMismatch)
        ));
    }
    Ok(())
}
