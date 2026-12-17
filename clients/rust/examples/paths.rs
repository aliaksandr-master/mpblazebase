//! Read an alternate order, invalidate it and compare with the full scan.
mod trades;
use mpblaze_base::{
    Error, Result,
    accelerators::{
        BatchCursor, Column, ColumnarWriter, FileFactory, FileOptions, InsertOptions, ScanHint,
        Values,
    },
    concurrency::Snapshots,
    engine::{Cell, Guard, Local, Partition},
    query::{Order, Query, Reader},
    schema::{DataType, Direction, SortKey},
    views::Expr,
    write::{Batch, Operation, Patch, Writer},
};
use std::{num::NonZeroUsize, os::unix::fs::MetadataExt, path::Path, time::Instant};

fn profile() -> Result<FileOptions> {
    let source = trades::options();
    let mut schema = source.schema;
    for (id, name) in [(3, "venue"), (4, "revision")] {
        let mut field = schema.fields[0].clone();
        field.id = id;
        field.name = name.into();
        schema.fields.push(field);
    }
    schema.revision_field = Some(4);
    let mut options = FileOptions::mutable(source.table_id, source.partition, schema);
    options.enable_compaction()?;
    Ok(options)
}

fn order() -> Vec<SortKey> {
    vec![
        SortKey {
            field: 2,
            direction: Direction::Descending,
        },
        SortKey {
            field: 1,
            direction: Direction::Ascending,
        },
    ]
}

fn query(file: &Partition) -> Query {
    let ty = |name: &str| DataType {
        name: name.into(),
        parameters: vec![],
    };
    Query {
        index: Some("price".into()),
        projection: vec![1],
        order: Order::By(order()),
        limit: Some(2),
        filter: Some(Expr::Call {
            function: "eq".into(),
            data_type: ty("bool"),
            args: vec![
                Expr::Field {
                    id: 3,
                    data_type: ty("u64"),
                },
                Expr::Literal {
                    data_type: ty("u64"),
                    value: 1u64.to_le_bytes().to_vec(),
                },
            ],
        }),
        ..Query::all(file.schema())
    }
}

fn check(file: &Partition, expected: [u64; 2]) -> Result<()> {
    let guard = file.snapshot()?;
    let mut query = query(file);
    let ids = measure(file, &guard, &query, &[ScanHint::TopN], "query")?;
    assert_eq!(ids, expected);
    println!("ids={ids:?}");
    for mode in ["price", "pages", "full"] {
        query.index = Some(mode.into());
        let rows = file.read(&guard, &query)?.collect::<Result<Vec<_>>>()?;
        assert_eq!(rows, expected.map(|id| vec![Cell::U64(id)]));
    }
    Ok(())
}

fn create(path: &Path) -> Result<()> {
    let file = Local.create_file(path, &profile()?)?;
    let rows = [(1, 105, 1), (2, 110, 1), (3, 90, 1), (4, 200, 2)].map(|(id, price, venue)| {
        let mut row = trades::trade(id, price);
        row.extend([Cell::U64(venue), Cell::U64(1)]);
        row
    });
    file.accept(Batch::durable(Vec::from(rows)))?;
    file.build_projection(&file.snapshot()?, "price", &order())?;
    check(&file, [2, 1])?;
    let key = 3u64.to_le_bytes().to_vec();
    let base = file
        .get(&file.snapshot()?, &key)?
        .ok_or(Error::Corrupt)?
        .version;
    let correction = Patch {
        base,
        field_mask: vec![2],
        value: file.encode_patch(&[2], &[Cell::I64(115)])?,
    };
    file.mutate(Batch::durable(vec![Operation::Patch {
        key,
        revision: 2,
        patch: correction,
    }]))?;
    check(&file, [3, 2])?;
    file.build_projection(&file.snapshot()?, "price", &order())?;
    drop(file);
    check(&Local.open_file(path, &profile()?)?, [3, 2])
}

fn measure(
    file: &Partition,
    guard: &Guard<'_>,
    q: &Query,
    hints: &[ScanHint],
    label: &str,
) -> Result<Vec<u64>> {
    let start = Instant::now();
    let mut cursor = file.cursor(guard, q, hints)?;
    let mut ids = Vec::new();
    while let Some(batch) = cursor.next_batch()? {
        let Values::U64(values) = batch.data.columns[0].values else {
            return Err(Error::Corrupt);
        };
        ids.extend_from_slice(values);
    }
    println!(
        "path={label} elapsed_us={} {}",
        start.elapsed().as_micros(),
        cursor.diagnostics()[0].message
    );
    Ok(ids)
}

fn bench() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("day");
    let file = Local.create_file(&path, &profile()?)?;
    let revisions = vec![1; 4096];
    for group in 0..16u64 {
        let ids: Vec<_> = (group * 4096..(group + 1) * 4096).collect();
        let prices: Vec<_> = ids
            .iter()
            .map(|&id| i64::try_from((id * 71) % 1009).unwrap_or_default())
            .collect();
        let venues: Vec<_> = ids.iter().map(|id| id % 4).collect();
        let mut batch = trades::columns(&ids, &prices);
        batch.columns.extend([
            Column {
                field: 3,
                values: Values::U64(&venues),
                validity: None,
            },
            Column {
                field: 4,
                values: Values::U64(&revisions),
                validity: None,
            },
        ]);
        file.insert_columns(Batch::durable(vec![batch]), &InsertOptions::default())?;
    }
    let blocks = path.metadata()?.blocks();
    let start = Instant::now();
    let projection = file.build_projection(&file.snapshot()?, "price", &order())?;
    println!(
        "rows=65536 build_us={} projection_bytes={} extra_blocks={}",
        start.elapsed().as_micros(),
        projection.row_references.length,
        path.metadata()?.blocks() - blocks
    );
    drop(file);
    let file = Local.open_file(&path, &profile()?)?;
    let guard = file.snapshot()?;
    let mut q = query(&file);
    let top = [ScanHint::TopN];
    let expected = measure(&file, &guard, &q, &top, "cold")?;
    assert_eq!(expected.len(), 2);
    assert_eq!(measure(&file, &guard, &q, &top, "warm")?, expected);
    let cache = [ScanHint::ConditionCache {
        max_bytes: NonZeroUsize::new(131_072).ok_or(Error::Corrupt)?,
    }];
    for label in ["fill", "hit"] {
        assert_eq!(measure(&file, &guard, &q, &cache, label)?, expected);
    }
    q.index = Some("pages".into());
    assert_eq!(measure(&file, &guard, &q, &top, "pages")?, expected);
    q.index = Some("full".into());
    assert_eq!(measure(&file, &guard, &q, &[], "full")?, expected);
    Ok(())
}

fn main() -> Result<()> {
    let mut args = std::env::args_os().skip(1);
    match args.next().as_deref().and_then(std::ffi::OsStr::to_str) {
        Some("create") => create(Path::new(&args.next().ok_or(Error::ContractMismatch)?)),
        Some("bench") => bench(),
        _ => Err(Error::Unsupported),
    }
}
