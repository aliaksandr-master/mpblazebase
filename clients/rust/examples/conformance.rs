//! Native reference for the two Trade profiles and the host scan benchmark.
use mpblaze_base::{
    Error, Result,
    accelerators::FileFactory,
    concurrency::Snapshots,
    engine::{Cell, Local, Partition, Row, TradeBridge, ViewCatalog},
    mutation::Version,
    query::{Query, Reader},
    write::{Batch, Operation, Patch, Writer},
};
use std::{path::Path, time::Instant};

const ID: u64 = 9_007_199_254_740_993;
const NS: i64 = 1_700_000_000_000_000_001;

fn fixture(mutable: bool, patched: bool) -> Vec<Row> {
    let ids = [ID, ID + 1, if mutable { ID + 2 } else { ID + 1 }];
    let price = if patched { 123_500 } else { 123_400 };
    let mut rows = vec![
        vec![Cell::U64(ids[0]), Cell::I128(price), Cell::I64(NS)],
        vec![Cell::U64(ids[1]), Cell::Null, Cell::I64(-1)],
        vec![Cell::U64(ids[2]), Cell::I128(0), Cell::I64(0)],
    ];
    if mutable {
        for row in &mut rows {
            row.push(Cell::U64(4));
        }
        if patched {
            rows[0][3] = Cell::U64(5);
        }
    }
    rows
}

fn read(file: &Partition) -> Result<Vec<Row>> {
    let guard = file.snapshot()?;
    file.read(&guard, &Query::all(file.schema()))?.collect()
}

fn verify(file: &Partition, mutable: bool, patched: bool) -> Result<()> {
    let expected = fixture(mutable, patched);
    assert_eq!(read(file)?, expected);
    let guard = file.snapshot()?;
    let found = file
        .get(&guard, &ID.to_le_bytes().to_vec())?
        .ok_or(Error::Corrupt)?;
    assert_eq!(found.row, expected[0]);
    if mutable {
        assert_eq!(
            found.version,
            Version {
                revision: if patched { 5 } else { 4 },
                commit_seq: if patched { 2 } else { 1 },
                op_index: 0
            }
        );
    }
    let views = ViewCatalog::from_toml(
        file,
        "generation = 1\n[views.total]\nselect = ['count(*)','sum(price)']",
    )?;
    let rows = views.bind("total", file, &guard)?.read(&[])?;
    assert_eq!(rows, [vec![Cell::U64(3), expected[0][1].clone()]]);
    Ok(())
}

fn patch(file: &Partition) -> Result<()> {
    let op = || -> Result<Operation> {
        Ok(Operation::Patch {
            key: ID.to_le_bytes().to_vec(),
            revision: 5,
            patch: Patch {
                base: Version {
                    revision: 4,
                    commit_seq: 1,
                    op_index: 0,
                },
                field_mask: vec![2],
                value: file.encode_patch(&[2], &[Cell::I128(123_500)])?,
            },
        })
    };
    assert_eq!(file.mutate(Batch::durable(vec![op()?]))?, 2);
    assert!(matches!(
        file.mutate(Batch::durable(vec![op()?])),
        Err(Error::Conflict)
    ));
    verify(file, true, true)
}

fn bench(file: &Partition) -> Result<()> {
    let rows = (0..8192)
        .map(|id| vec![Cell::U64(id), Cell::I128(123_400), Cell::I64(NS)])
        .collect();
    let start = Instant::now();
    file.accept(Batch::durable(rows))?;
    let write = start.elapsed().as_micros();
    assert_eq!(read(file)?.len(), 8192);
    let mut samples = [0; 11];
    for us in &mut samples {
        let start = Instant::now();
        let data = read(file)?;
        *us = start.elapsed().as_micros();
        assert_eq!(data.len(), 8192);
    }
    samples.sort_unstable();
    println!("native_rows=8192 write_us={write} scan_us={}", samples[5]);
    Ok(())
}

fn main() -> Result<()> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    let [action, profile, path] = args.as_slice() else {
        return Err(Error::Unsupported);
    };
    let mutable = match profile.to_str() {
        Some("mutable") => true,
        Some("append") => false,
        _ => return Err(Error::Unsupported),
    };
    let options = TradeBridge::options(mutable);
    let path = Path::new(path);
    match action.to_str() {
        Some("bench") if !mutable => bench(&Local.create_file(path, &options)?),
        Some("create") => {
            let file = Local.create_file(path, &options)?;
            assert_eq!(file.accept(Batch::durable(fixture(mutable, false)))?, 1);
            verify(&file, mutable, false)
        }
        Some("patch") if mutable => patch(&Local.open_file(path, &options)?),
        Some("verify") => verify(&Local.open_file(path, &options)?, mutable, false),
        Some("patched") if mutable => verify(&Local.open_file(path, &options)?, true, true),
        _ => Err(Error::Unsupported),
    }
}
