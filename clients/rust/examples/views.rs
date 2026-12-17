//! Bind the same decimal argument against two catalog generations.
use mpblaze_base::{
    Error, Result,
    accelerators::{FileFactory, FileOptions},
    concurrency::Snapshots,
    engine::{Cell, Local, Partition, ViewCatalog, ViewValue},
    query::Reader,
    schema::{DataType, Direction, Field, Record, SortKey},
    views::Executor,
    write::{Batch, Writer},
};
use std::{fs::File, hint::black_box, io::Write, path::Path, time::Instant};

const SOURCE: &str = r#"generation = 1

[views.above_price]
parameters = { minimum = "decimal(20,8)" }
select = ["trade_id", "price"]
filter = "price > :minimum"
"#;
const NAME: &str = "above_price";
const UNIT: i128 = 100_000_000;

fn profile() -> FileOptions {
    let field = |id, name: &str, ty: &str, parameters, nullable| Field {
        id,
        name: name.into(),
        data_type: DataType {
            name: ty.into(),
            parameters,
        },
        nullable,
        historical_default: None,
        codecs: vec![],
    };
    FileOptions::append_only(
        [42; 16],
        7,
        Record {
            name: "Quote".into(),
            version: 1,
            fields: vec![
                field(1, "trade_id", "u64", vec![], false),
                field(2, "price", "decimal", vec!["8".into()], true),
            ],
            key_fields: vec![1],
            sort_key: vec![SortKey {
                field: 1,
                direction: Direction::Ascending,
            }],
            revision_field: None,
            schema_hash: vec![],
            contract_hash: vec![],
        },
    )
}

fn create(path: &Path, definitions: &Path) -> Result<()> {
    let mut source = File::create_new(definitions)?;
    source.write_all(SOURCE.as_bytes())?;
    source.sync_all()?;
    drop(source);
    let file = Local.create_file(path, &profile())?;
    file.accept(Batch::durable(vec![
        vec![Cell::U64(42), Cell::I128(100 * UNIT)],
        vec![Cell::U64(43), Cell::I128(101 * UNIT + UNIT / 2)],
        vec![Cell::U64(44), Cell::Null],
    ]))?;
    drop(file);
    let file = Local.open_file(path, &profile())?;
    let views = ViewCatalog::load(&file, definitions)?;
    let snapshot = file.snapshot()?;
    let first = views.bind(NAME, &file, &snapshot)?;
    let args = [ViewValue::decimal(100 * UNIT, 8)];
    let selected = first.execute(&snapshot, first.plan(), &args)?;
    assert_eq!(
        selected,
        vec![vec![Cell::U64(43), Cell::I128(101 * UNIT + UNIT / 2)]]
    );
    assert_eq!(
        first.read(&[ViewValue::decimal(102 * UNIT, 8)])?,
        [] as [Vec<Cell>; 0]
    );
    assert!(first.read(&[ViewValue::decimal(100, 0)]).is_err());
    println!("{}", views.explain(NAME)?);
    let changed = SOURCE
        .replace("generation = 1", "generation = 2")
        .replace(" > ", " >= ");
    views.reload(&changed)?;
    let second = views.bind(NAME, &file, &snapshot)?;
    assert!(views.reload("invalid").is_err());
    assert_eq!(first.read(&args)?, selected);
    let inclusive = second.read(&args)?;
    assert_eq!(inclusive.len(), 2);
    assert_eq!(inclusive[0][0], Cell::U64(42));
    assert_eq!(inclusive[1], selected[0]);
    println!("generation=1 ids=[43] generation=2 ids=[42,43]");
    Ok(())
}

fn bench() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &profile())?;
    for group in 0..64 {
        file.accept(Batch::durable(
            (group * 1024..group * 1024 + 1024)
                .map(|id| {
                    let price = if id % 7 == 0 {
                        Cell::Null
                    } else {
                        Cell::I128(i128::from(id % 200) * UNIT)
                    };
                    vec![Cell::U64(id), price]
                })
                .collect(),
        ))?;
    }
    measure(&file)
}

fn measure(file: &Partition) -> Result<()> {
    let snapshot = file.snapshot()?;
    let args = [ViewValue::decimal(100 * UNIT, 8)];
    let start = Instant::now();
    for _ in 0..1000 {
        black_box(ViewCatalog::from_toml(file, black_box(SOURCE))?);
    }
    let parse_ns = start.elapsed().as_nanos() / 1000;
    let catalog = ViewCatalog::from_toml(file, SOURCE)?;
    let start = Instant::now();
    for _ in 0..10_000 {
        black_box(catalog.bind(black_box(NAME), file, &snapshot)?);
    }
    let bind_ns = start.elapsed().as_nanos() / 10_000;
    let bound = catalog.bind(NAME, file, &snapshot)?;
    let start = Instant::now();
    for _ in 0..10_000 {
        black_box(bound.query(black_box(&args))?);
    }
    let args_ns = start.elapsed().as_nanos() / 10_000;
    let query = bound.query(&args)?;
    let start = Instant::now();
    let expected = file.read(&snapshot, &query)?.collect::<Result<Vec<_>>>()?;
    let cold_us = start.elapsed().as_micros();
    assert_eq!(expected.len(), 27_778);
    let mut warm = [Vec::with_capacity(10), Vec::with_capacity(10)];
    for pair in 0..10 {
        for index in [pair % 2, 1 - pair % 2] {
            let start = Instant::now();
            let rows = if index == 0 {
                file.read(&snapshot, &query)?.collect::<Result<Vec<_>>>()?
            } else {
                bound.execute(&snapshot, bound.plan(), &args)?
            };
            warm[index].push(start.elapsed().as_micros());
            assert_eq!(expected, rows);
        }
    }
    let [direct_us, named_us] = warm.map(|mut times| {
        times.sort_unstable();
        times[4].midpoint(times[5])
    });
    println!(
        "rows=65536 matches={} parse_ns={parse_ns} bind_ns={bind_ns} args_ns={args_ns} cold_us={cold_us} direct_us={direct_us} named_us={named_us}",
        expected.len()
    );
    Ok(())
}

fn main() -> Result<()> {
    let mut args = std::env::args_os().skip(1);
    match args.next().as_deref().and_then(std::ffi::OsStr::to_str) {
        Some("create") => create(
            Path::new(&args.next().ok_or(Error::ContractMismatch)?),
            Path::new(&args.next().ok_or(Error::ContractMismatch)?),
        ),
        Some("bench") => bench(),
        _ => Err(Error::Unsupported),
    }
}
