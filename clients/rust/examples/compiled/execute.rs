//! Compile the exact source emitted by the build script or command line.
mod fixture;
include!(concat!(env!("OUT_DIR"), "/selected.rs"));

use fixture::{SOURCE, UNIT, options, quote};
use mpblaze_base::{
    Error, Result,
    accelerators::FileFactory,
    codegen::{CompiledView, Mode},
    concurrency::Snapshots,
    engine::{Cell, Local, Partition, ViewCatalog, ViewValue},
    query::Reader,
    write::{Batch, Writer},
};
use std::{hint::black_box, path::Path, time::Instant};

fn compare(file: &Partition, catalog: &ViewCatalog) -> Result<()> {
    let guard = file.snapshot()?;
    let row = catalog.bind("above_price", file, &guard)?;
    let total = catalog.bind("totals", file, &guard)?;
    let minimum = 100 * UNIT;
    let args = view_above_price::Parameters { p_minimum: minimum };
    let expected = vec![view_above_price::Output {
        c_trade_id: 2,
        c_price: Some(120 * UNIT),
    }];
    let mut full = row.query(&[ViewValue::decimal(minimum, 4)])?;
    full.index = Some("full".into());
    assert_eq!(
        file.read(&guard, &full)?.collect::<Result<Vec<_>>>()?,
        vec![vec![Cell::U64(2), Cell::I128(120 * UNIT)]]
    );
    let measures = view_totals::Parameters {};
    let totals = vec![view_totals::Output {
        c_group_0: 7,
        c_value_0: Some(210 * UNIT),
        c_value_1: Some(90 * UNIT),
        c_value_2: Some(120 * UNIT),
        c_value_3: 3,
        c_value_4: Some(120 * UNIT),
        c_value_5: Some(90 * UNIT),
    }];
    assert_eq!(
        total.aggregate_reference(&[])?.rows,
        vec![vec![
            Cell::U64(7),
            Cell::I128(210 * UNIT),
            Cell::I128(90 * UNIT),
            Cell::I128(120 * UNIT),
            Cell::U64(3),
            Cell::I128(120 * UNIT),
            Cell::I128(90 * UNIT)
        ]]
    );
    for mode in [Mode::Dynamic, Mode::Compiled, Mode::Hybrid] {
        assert_eq!(view_above_price::run(&row, mode, &args)?, expected);
    }
    for mode in [Mode::Dynamic, Mode::Compiled, Mode::Hybrid] {
        assert_eq!(view_totals::run(&total, mode, &measures)?, totals);
    }
    let compiled = view_above_price::Bound(&row);
    compiled.validate(file.schema(), row.plan())?;
    assert_eq!(compiled.execute(&guard, &args)?, expected);
    assert_eq!(
        view_totals::Bound(&total).execute(&guard, &measures)?,
        totals
    );
    assert!(compiled.execute(&file.snapshot()?, &args).is_err());
    let changed = SOURCE
        .replace("generation = 1", "generation = 2")
        .replace("price >", "price <");
    catalog.reload(&changed)?;
    let current = catalog.bind("above_price", file, &guard)?;
    assert!(view_above_price::run(&current, Mode::Compiled, &args).is_err());
    assert_eq!(
        view_above_price::run(&current, Mode::Hybrid, &args)?[0].c_trade_id,
        1
    );
    assert_eq!(compiled.execute(&guard, &args)?, expected);
    catalog.reload(
        &SOURCE
            .replace("generation = 1", "generation = 3")
            .replace("20,4", "21,4"),
    )?;
    let stale = catalog.bind("above_price", file, &guard)?;
    for mode in [Mode::Dynamic, Mode::Compiled, Mode::Hybrid] {
        assert!(view_above_price::run(&stale, mode, &args).is_err());
    }
    Ok(())
}

fn all_null(file: &Partition) -> Result<()> {
    let catalog = ViewCatalog::from_toml(file, SOURCE)?;
    let mut missing = quote(5, None);
    missing[2] = Cell::U64(8);
    file.accept(Batch::durable(vec![missing]))?;
    let guard = file.snapshot()?;
    let total = catalog.bind("totals", file, &guard)?;
    let reference = total.aggregate_reference(&[])?.rows;
    assert_eq!(reference.len(), 2);
    assert_eq!(
        reference[1],
        vec![
            Cell::U64(8),
            Cell::Null,
            Cell::Null,
            Cell::Null,
            Cell::U64(1),
            Cell::Null,
            Cell::Null
        ]
    );
    for mode in [Mode::Dynamic, Mode::Compiled, Mode::Hybrid] {
        let actual = view_totals::run(&total, mode, &view_totals::Parameters {})?;
        let rows = actual
            .into_iter()
            .map(|out| {
                vec![
                    Cell::U64(out.c_group_0),
                    out.c_value_0.map_or(Cell::Null, Cell::I128),
                    out.c_value_1.map_or(Cell::Null, Cell::I128),
                    out.c_value_2.map_or(Cell::Null, Cell::I128),
                    Cell::U64(out.c_value_3),
                    out.c_value_4.map_or(Cell::Null, Cell::I128),
                    out.c_value_5.map_or(Cell::Null, Cell::I128),
                ]
            })
            .collect::<Vec<_>>();
        assert_eq!(rows, reference);
    }
    Ok(())
}

fn overflow(file: &Partition) -> Result<()> {
    let catalog = ViewCatalog::from_toml(file, SOURCE)?;
    file.accept(Batch::durable(vec![quote(4, Some(i128::MAX))]))?;
    let guard = file.snapshot()?;
    let total = catalog.bind("totals", file, &guard)?;
    assert!(matches!(
        total.aggregate_reference(&[]),
        Err(Error::OutOfSpace)
    ));
    for mode in [Mode::Dynamic, Mode::Compiled, Mode::Hybrid] {
        assert!(matches!(
            view_totals::run(&total, mode, &view_totals::Parameters {}),
            Err(Error::OutOfSpace)
        ));
    }
    Ok(())
}

fn bench(file: &Partition) -> Result<()> {
    let catalog = ViewCatalog::from_toml(file, SOURCE)?;
    for begin in (4..65_540_u64).step_by(1024) {
        file.accept(Batch::durable(
            (begin..begin + 1024)
                .map(|id| quote(id, Some(i128::from(id % 128) * UNIT)))
                .collect(),
        ))?;
    }
    let guard = file.snapshot()?;
    let start = Instant::now();
    for _ in 0..10_000 {
        black_box(catalog.bind("above_price", file, &guard)?);
    }
    let bind = start.elapsed().as_nanos() / 10_000;
    let row = catalog.bind("above_price", file, &guard)?;
    let start = Instant::now();
    for _ in 0..10_000 {
        view_above_price::Bound(&row).validate(file.schema(), row.plan())?;
    }
    let validate = start.elapsed().as_nanos() / 10_000;
    let args = view_above_price::Parameters {
        p_minimum: 100 * UNIT,
    };
    let total = catalog.bind("totals", file, &guard)?;
    let measures = view_totals::Parameters {};
    let reference = view_above_price::run(&row, Mode::Dynamic, &args)?;
    let totals = view_totals::run(&total, Mode::Dynamic, &measures)?;
    let mut measurements = [([0; 6], [0; 6]); 2];
    let modes = [("dynamic", Mode::Dynamic), ("compiled", Mode::Compiled)];
    for round in 0..6 {
        for index in [round % 2, 1 - round % 2] {
            let mode = modes[index].1;
            let start = Instant::now();
            let result = view_above_price::run(&row, mode, &args)?;
            measurements[index].0[round] = start.elapsed().as_micros();
            assert_eq!(result, reference);
            let start = Instant::now();
            let aggregate = view_totals::run(&total, mode, &measures)?;
            measurements[index].1[round] = start.elapsed().as_micros();
            assert_eq!(aggregate, totals);
        }
    }
    for ((name, _), (mut scans, mut reductions)) in modes.into_iter().zip(measurements) {
        scans.sort_unstable();
        reductions.sort_unstable();
        let scan = (scans[2] + scans[3]) / 2;
        let reduce = (reductions[2] + reductions[3]) / 2;
        println!(
            "rows=65539 path={name} bind_ns={bind} validate_ns={validate} scan_us={scan} aggregate_us={reduce}"
        );
    }
    Ok(())
}

fn main() -> Result<()> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    let [path, views, mode] = args.as_slice() else {
        return Err(Error::InvalidSchema);
    };
    let file = Local.open_file(Path::new(path), &options())?;
    let catalog = ViewCatalog::load(&file, Path::new(views))?;
    compare(&file, &catalog)?;
    if mode == "bench" {
        bench(&file)?;
    } else if mode == "smoke" {
        all_null(&file)?;
        overflow(&file)?;
    }
    println!("compiled and dynamic results agree");
    Ok(())
}
