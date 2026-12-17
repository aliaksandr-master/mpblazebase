use crate::common::{options, trade};
use mpblaze_base::{
    Error, Result,
    accelerators::{FileFactory, FileOptions},
    concurrency::Snapshots,
    engine::{Cell, Inspector, Local, Partition, ViewCatalog, ViewValue},
    query::{Query, Reader},
    schema::DataType,
    views::{Executor, Expr},
    write::{Batch, Writer},
};
use std::{fs, os::unix::fs::symlink, path::Path, sync::Barrier, thread};

const SOURCE: &str = r#"
generation = 1
[views.above_price]
parameters = { minimum = "decimal(20,8)" }
select = ["trade_id", "price"]
filter = "price > :minimum"
order = ["trade_id"]
"#;

fn descriptor() -> FileOptions {
    let mut config = options();
    let price = &mut config.schema.fields[1];
    price.name = "price".into();
    price.data_type = DataType {
        name: "decimal".into(),
        parameters: vec!["8".into()],
    };
    price.nullable = true;
    config
}

fn file(path: &Path) -> Result<Partition> {
    let file = Local.create_file(path, &descriptor())?;
    file.accept(Batch::durable(vec![
        vec![Cell::U64(44), Cell::Null],
        vec![Cell::U64(43), Cell::I128(10_150_000_000)],
        vec![Cell::U64(42), Cell::I128(10_000_000_000)],
    ]))?;
    Ok(file)
}

#[test]
fn shared_plan_keeps_parameters_local_and_matches_an_explicit_query() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = file(&dir.path().join("day"))?;
    let guard = file.snapshot()?;
    let catalog = ViewCatalog::from_toml(&file, SOURCE)?;
    let bound = catalog.bind("above_price", &file, &guard)?;
    let low = [ViewValue::decimal(10_000_000_000, 8)];
    let high = [ViewValue::decimal(10_200_000_000, 8)];
    let expected = vec![vec![Cell::U64(43), Cell::I128(10_150_000_000)]];
    let price = descriptor().schema.fields[1].data_type.clone();
    let query = Query {
        filter: Some(Expr::Call {
            function: "gt".into(),
            data_type: DataType {
                name: "bool".into(),
                parameters: vec![],
            },
            args: vec![
                Expr::Field {
                    id: 2,
                    data_type: price.clone(),
                },
                Expr::Literal {
                    data_type: price,
                    value: 10_000_000_000i128.to_le_bytes().to_vec(),
                },
            ],
        }),
        index: Some("full".into()),
        ..Query::all(file.schema())
    };
    assert_eq!(
        file.read(&guard, &query)?.collect::<Result<Vec<_>>>()?,
        expected
    );
    let start = Barrier::new(2);
    thread::scope(|scope| {
        let below = scope.spawn(|| -> Result<()> {
            start.wait();
            for _ in 0..32 {
                assert_eq!(bound.execute(&guard, bound.plan(), &low)?, expected);
            }
            Ok(())
        });
        start.wait();
        for _ in 0..32 {
            assert_eq!(bound.read(&high)?, [] as [Vec<Cell>; 0]);
        }
        below.join().unwrap()
    })?;
    file.accept(Batch::durable(vec![vec![
        Cell::U64(45),
        Cell::I128(11_000_000_000),
    ]]))?;
    let fresh = file.snapshot()?;
    assert_eq!(bound.read(&low)?, expected);
    assert_eq!(
        catalog
            .bind("above_price", &file, &fresh)?
            .read(&low)?
            .len(),
        2
    );
    assert!(matches!(
        bound.execute(&fresh, bound.plan(), &low),
        Err(Error::InvalidSnapshot)
    ));
    assert_eq!(
        bound.execute(&guard, &bound.plan().clone(), &low)?,
        expected
    );
    Ok(())
}

#[test]
fn reload_is_atomic_and_a_previous_binding_retains_its_definition() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = file(&dir.path().join("day"))?;
    let guard = file.snapshot()?;
    let catalog = ViewCatalog::from_toml(&file, SOURCE)?;
    let old = catalog.bind("above_price", &file, &guard)?;
    let args = [ViewValue::decimal(10_000_000_000, 8)];
    let next = SOURCE
        .replace("generation = 1", "generation = 2")
        .replace(" > ", " >= ");
    let later = next
        .replace("generation = 2", "generation = 3")
        .replace(" >= ", " <= ");
    for bad in [
        next.replace(">=", "unknown"),
        format!("{next}\n[views.invalid]\nselect = [\"ghost\"]"),
        "[".into(),
    ] {
        assert!(catalog.reload(&bad).is_err());
        assert_eq!(catalog.bind("above_price", &file, &guard)?.generation(), 1);
    }
    let start = Barrier::new(2);
    thread::scope(|scope| -> Result<()> {
        let slow = scope.spawn(|| {
            start.wait();
            catalog.reload(&next)
        });
        start.wait();
        catalog.reload(&later)?;
        assert!(matches!(
            slow.join().unwrap(),
            Ok(()) | Err(Error::Conflict)
        ));
        Ok(())
    })?;
    assert!(matches!(catalog.reload(&later), Err(Error::Conflict)));
    let new = catalog.bind("above_price", &file, &guard)?;
    assert_eq!(new.generation(), 3);
    assert_eq!(old.generation(), 1);
    assert_eq!(old.read(&args)?[0][0], Cell::U64(43));
    assert_eq!(new.read(&args)?[0][0], Cell::U64(42));
    assert_ne!(old.plan().view_hash, new.plan().view_hash);
    assert!(new.execute(&guard, old.plan(), &args).is_err());
    let mut stale = new.plan().clone();
    stale.filter = None;
    assert!(new.execute(&guard, &stale, &args).is_err());
    Ok(())
}

#[test]
fn validate_before_reading_any_data_and_never_drop_a_rejected_filter() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("day");
    let file = file(&path)?;
    let guard = file.snapshot()?;
    let other = Local.create_file(&dir.path().join("other"), &options())?;
    let catalog = ViewCatalog::from_toml(&file, SOURCE)?;
    assert!(
        catalog
            .bind("above_price", &other, &other.snapshot()?)
            .is_err()
    );
    assert!(
        catalog
            .bind("above_price", &file, &other.snapshot()?)
            .is_err()
    );
    assert!(catalog.bind("missing", &file, &guard).is_err());
    let bound = catalog.bind("above_price", &file, &guard)?;
    let len = path.metadata()?.len();
    fs::OpenOptions::new()
        .write(true)
        .open(&path)?
        .set_len(len - 1)?;
    for invalid in [
        vec![],
        vec![vec![]],
        vec![ViewValue::signed(100)],
        vec![ViewValue::decimal(100, 0)],
        vec![ViewValue::decimal(i128::MIN, 8)],
        vec![ViewValue::decimal(0, 8); 2],
    ] {
        assert!(matches!(bound.read(&invalid), Err(Error::ContractMismatch)));
    }
    let mut stale = bound.plan().clone();
    stale.view_hash[0] ^= 1;
    let valid = [ViewValue::decimal(0, 8)];
    assert!(matches!(
        bound.execute(&guard, &stale, &valid),
        Err(Error::ContractMismatch)
    ));
    assert!(bound.read(&valid).is_err());
    Ok(())
}

#[test]
fn documents_use_the_local_file_checks_and_inspector_only_needs_metadata() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("day");
    let config = dir.path().join("views.toml");
    let file = file(&path)?;
    for bytes in [vec![0xff], vec![0; 4 * 1024 * 1024 + 1]] {
        fs::write(&config, bytes)?;
        assert!(ViewCatalog::load(&file, &config).is_err());
    }
    fs::write(&config, SOURCE)?;
    let catalog = ViewCatalog::load(&file, &config)?;
    let info = catalog.explain("above_price")?;
    for marker in [
        "generation=1",
        "view=above_price",
        "required=1,2",
        "gt@1",
        "view_hash=",
    ] {
        assert!(info.contains(marker), "{info}");
    }
    assert!(catalog.explain("unknown").is_err());
    let alias = dir.path().join("link");
    symlink(&config, &alias)?;
    assert!(ViewCatalog::load(&file, &alias).is_err());
    fs::hard_link(&config, dir.path().join("hard"))?;
    assert!(ViewCatalog::load(&file, &config).is_err());
    let copy = dir.path().join("valid");
    fs::write(&copy, SOURCE)?;
    drop(file);
    let inspector = Inspector::open(&path)?;
    assert_eq!(inspector.explain_view(&copy, "above_price")?, info);
    Ok(())
}

#[test]
fn multiple_comparisons_and_a_parameterless_projection() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &options())?;
    file.accept(Batch::durable(vec![
        trade(3, 170),
        trade(2, 120),
        trade(1, 80),
    ]))?;
    let guard = file.snapshot()?;
    let catalog = ViewCatalog::from_toml(
        &file,
        r#"
generation=5
[views.window]
parameters={ price="i64", last="u64" }
filter="price_ticks > :price AND trade_id <= :last AND trade_id != 1"
select=["trade_id"]
[views.all_prices]
select=["price_ticks"]
[views.complete]
select=["trade_id","price_ticks"]
"#,
    )?;
    assert_eq!(
        catalog.bind("complete", &file, &guard)?.read(&[])?,
        vec![trade(1, 80), trade(2, 120), trade(3, 170)]
    );
    let bound = catalog.bind("window", &file, &guard)?;
    let rows = bound.read(&[ViewValue::signed(50), ViewValue::unsigned(2)])?;
    assert_eq!(rows, vec![vec![Cell::U64(2)]]);
    assert_eq!(
        catalog.bind("all_prices", &file, &guard)?.read(&[])?.len(),
        3
    );
    Ok(())
}

#[test]
fn plans_report_sort_identity_and_revision_dependencies() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let source = "generation=1\n[views.prices]\nselect=['price_ticks']\norder=['price_ticks']";
    for (name, opts, required) in [
        ("raw", options(), "required=1,2\n"),
        ("versioned", crate::replacement::spec(), "required=1,2,3\n"),
    ] {
        let file = Local.create_file(&dir.path().join(name), &opts)?;
        let catalog = ViewCatalog::from_toml(&file, source)?;
        assert!(catalog.explain("prices")?.contains(required));
    }
    Ok(())
}
