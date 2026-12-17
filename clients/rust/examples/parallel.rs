//! Compare full, indexed, encoded and parallel scans of the same snapshot.
mod trades;
use mpblaze_base::{
    Error, Result,
    accelerators::{
        BatchCursor, Column, ColumnarWriter, FileFactory, FileOptions, InsertOptions, ScanHint,
        Values,
    },
    concurrency::Snapshots,
    engine::{Cell, Guard, Local, Partition, PriceFilter},
    kernels::{Kernel, Mode},
    mutation::Range,
    query::Query,
    schema::DataType,
    views::Expr,
    write::Batch,
};
use std::{hint::black_box, num::NonZeroUsize, path::Path, time::Instant};

const ROWS: u64 = 65_536;

fn profile() -> Result<FileOptions> {
    let mut opts = trades::options();
    let mut field = opts.schema.fields[0].clone();
    field.id = 3;
    field.name = "venue".into();
    field.codecs = vec!["dictionary".into()];
    opts.schema.fields.push(field);
    opts.schema.fields[1].nullable = true;
    opts.enable_page_codecs()?;
    Ok(opts)
}

fn create(path: &Path) -> Result<()> {
    let file = Local.create_file(path, &profile()?)?;
    for start in (0..ROWS).step_by(1024) {
        let ids: Vec<_> = (start..start + 1024).collect();
        let prices: Vec<_> = ids
            .iter()
            .map(|id| i64::try_from(id % 200).unwrap_or_default())
            .collect();
        let venues: Vec<_> = ids.iter().map(|id| (id + start / 1024) % 4).collect();
        let mut valid = [0; 128];
        for (i, id) in ids.iter().enumerate() {
            if id % 7 != 0 {
                valid[i / 8] |= 1 << (i % 8);
            }
        }
        let mut batch = trades::columns(&ids, &prices);
        batch.columns[1].validity = Some(&valid);
        batch.columns.push(Column {
            field: 3,
            values: Values::U64(&venues),
            validity: None,
        });
        file.insert_columns(Batch::durable(vec![batch]), &InsertOptions::default())?;
    }
    drop(file);
    scan(&Local.open_file(path, &profile()?)?)
}

fn query(file: &Partition, price: bool) -> Query {
    let ty = |name: &str| DataType {
        name: name.into(),
        parameters: vec![],
    };
    let (function, id, kind, value) = if price {
        ("gt", 2, "i64", 100_i64.to_le_bytes())
    } else {
        ("eq", 3, "u64", 1u64.to_le_bytes())
    };
    Query {
        projection: vec![1, 2],
        range: Some(Range {
            start: 0u64.to_le_bytes().to_vec(),
            end: ROWS.to_le_bytes().to_vec(),
        }),
        filter: Some(Expr::Call {
            function: function.into(),
            data_type: ty("bool"),
            args: vec![
                Expr::Field {
                    id,
                    data_type: ty(kind),
                },
                Expr::Literal {
                    data_type: ty(kind),
                    value: value.to_vec(),
                },
            ],
        }),
        ..Query::all(file.schema())
    }
}

fn measure(
    file: &Partition,
    guard: &Guard<'_>,
    q: &Query,
    hints: &[ScanHint],
    name: &str,
) -> Result<Vec<(u64, Option<i64>)>> {
    let start = Instant::now();
    let mut cursor = file.cursor(guard, q, hints)?;
    let mut result = Vec::new();
    while let Some(batch) = cursor.next_batch()? {
        let Values::U64(ids) = batch.data.columns[0].values else {
            return Err(Error::Corrupt);
        };
        let price = &batch.data.columns[1];
        let Values::I64(prices) = price.values else {
            return Err(Error::Corrupt);
        };
        for (i, &id) in ids.iter().enumerate() {
            let valid = price
                .validity
                .is_none_or(|bits| bits[i / 8] & (1 << (i % 8)) != 0);
            result.push((id, valid.then_some(prices[i])));
        }
    }
    println!(
        "path={name} us={} matches={} {}",
        start.elapsed().as_micros(),
        result.len(),
        cursor.diagnostics()[0].message
    );
    Ok(result)
}

fn parallel(n: usize) -> Result<ScanHint> {
    Ok(ScanHint::Parallel {
        max_workers: NonZeroUsize::new(n).ok_or(Error::Corrupt)?,
    })
}

fn scan(file: &Partition) -> Result<()> {
    let guard = file.snapshot()?;
    for price in [false, true] {
        let mut q = query(file, price);
        let kind = if price { "price" } else { "venue" };
        println!("rows={ROWS} predicate={kind}");
        q.index = Some("full".into());
        let expected = measure(file, &guard, &q, &[], "full")?;
        assert_eq!(expected.len(), if price { 27_778 } else { 16_384 });
        if !price {
            assert!(expected.iter().any(|&(_, v)| v.is_none()));
            let (id, price) = expected[0];
            assert_eq!(
                trades::trade(id, price.ok_or(Error::Corrupt)?),
                [Cell::U64(1), Cell::I64(1)]
            );
        }
        q.index = None;
        assert_eq!(measure(file, &guard, &q, &[], "indexed")?, expected);
        for (name, n) in [("one", 1), ("four", 4)] {
            let hints = [parallel(n)?, ScanHint::CompressedExecution];
            assert_eq!(measure(file, &guard, &q, &hints, name)?, expected);
        }
    }
    let mut cursor = file.cursor(
        &guard,
        &query(file, false),
        &[parallel(4)?, ScanHint::CompressedExecution],
    )?;
    assert!(cursor.next_batch()?.is_some());
    let start = Instant::now();
    cursor.cancel();
    println!(
        "path=cancel us={} {}",
        start.elapsed().as_micros(),
        cursor.diagnostics()[0].message
    );
    assert!(cursor.next_batch()?.is_none());
    Ok(())
}

fn kernels() -> Result<()> {
    let bytes: Vec<_> = (0..65_536i64).flat_map(i64::to_le_bytes).collect();
    let kernel = PriceFilter::new(32_768);
    let mut reference = Vec::new();
    for (name, mode) in [("scalar", false), ("simd", true)] {
        let mut mask = Vec::with_capacity(65_536);
        let start = Instant::now();
        for _ in 0..256 {
            mask.clear();
            let result = kernel.execute(
                if mode { Mode::Simd } else { Mode::Scalar },
                black_box(&bytes),
                &mut mask,
            );
            if mode && matches!(result, Err(Error::Unsupported)) {
                println!("path=simd unsupported");
                return Ok(());
            }
            result?;
            black_box(&mask);
        }
        println!(
            "path={name} us={} comparisons=16777216",
            start.elapsed().as_micros()
        );
        if mode {
            assert_eq!(mask, reference);
        } else {
            reference = mask;
        }
    }
    Ok(())
}

fn main() -> Result<()> {
    let mut args = std::env::args_os().skip(1);
    match args.next().as_deref().and_then(std::ffi::OsStr::to_str) {
        Some("create") => create(Path::new(&args.next().ok_or(Error::ContractMismatch)?)),
        Some("bench") => {
            let dir = tempfile::tempdir()?;
            create(&dir.path().join("parallel.mpart"))?;
            kernels()
        }
        _ => Err(Error::Unsupported),
    }
}
