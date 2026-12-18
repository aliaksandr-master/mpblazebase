use super::*;
use crate::{
    engine::{Local, ShardLayout, tests::trades},
    query::{Table, TableFactory},
    schema::Record,
    write::{Batch, Writer},
};
use std::fs;

fn schema() -> Record {
    let mut schema = trades::options().schema;
    let clock = &mut schema.fields[1];
    clock.name = "event_time".into();
    clock.data_type.name = "timestamp".into();
    clock.data_type.parameters = vec!["ns".into()];
    for (id, name, ty) in [
        (3, "venue", "u64"),
        (4, "price", "i64"),
        (5, "volume", "decimal"),
    ] {
        let mut field = schema.fields[0].clone();
        field.id = id;
        field.name = name.into();
        field.data_type.name = ty.into();
        field.nullable = id != 3;
        if id == 5 {
            field.data_type.parameters = vec!["4".into()];
        }
        schema.fields.push(field);
    }
    schema.key_fields = vec![1, 2, 3];
    schema
}

pub(super) fn fixture() -> Result<(tempfile::TempDir, ShardedTable)> {
    let dir = tempfile::tempdir()?;
    let paths = [0, 1, 2].map(|i| dir.path().join(i.to_string()));
    let layout = ShardLayout::new(&paths, [42; 16], &schema(), 2, &[3, 1])?;
    for settings in layout.settings() {
        fs::create_dir(&settings.root)?;
        Local.create(settings)?;
    }
    Ok((dir, layout.open()?))
}

pub(super) fn row(id: u64, ns: i64, price: Option<i64>, volume: Option<i128>) -> Row {
    vec![
        Cell::U64(id),
        Cell::I64(ns),
        Cell::U64(7),
        price.map_or(Cell::Null, Cell::I64),
        volume.map_or(Cell::Null, Cell::I128),
    ]
}

fn seed(table: &mut ShardedTable) -> Result<()> {
    for outcome in table.append(
        Batch::durable((0..8).map(|id| row(id, 0, Some(3), None)).collect()),
        NonZeroUsize::MAX,
    )? {
        outcome.result?;
    }
    Ok(())
}

#[test]
fn complete_tuple_prunes_before_io_and_still_filters_hash_collisions() -> Result<()> {
    let (dir, mut table) = fixture()?;
    seed(&mut table)?;
    let mut q = ShardQuery::new(vec![19_700_101], NonZeroUsize::MAX);
    q.equals = vec![(1, 0), (3, 7)];
    q.max_files = 1;
    let selected = table.read(&q)?;
    assert_eq!(selected.rows, [row(0, 0, Some(3), None)]);
    assert_eq!(
        selected.stats,
        ShardReadStats {
            candidates: 1,
            opened: 1,
            scanned: 4,
            workers: 1,
            merge_rows: 1
        }
    );
    q.equals.reverse();
    let wrong = dir.path().join("0/1970/01/01.mpart");
    fs::write(&wrong, b"not a partition")?;
    assert_eq!(table.read(&q)?.rows, selected.rows);
    q.equals.pop();
    assert!(matches!(table.read(&q), Err(Error::Backpressure)));
    q.max_files = 3;
    q.limit = Some(0);
    assert!(table.read(&q).is_err());
    assert!(table.ohlcv(&q, 4, 5).is_err());
    Ok(())
}

#[test]
fn rejects_bad_requests_and_bounds_before_dispatch() -> Result<()> {
    let (dir, mut table) = fixture()?;
    let request = || ShardQuery::new(vec![19_700_101], NonZeroUsize::MAX);
    for days in [vec![], vec![19_700_101; 2], vec![19_700_230]] {
        assert!(matches!(
            table.read(&ShardQuery { days, ..request() }),
            Err(Error::ContractMismatch)
        ));
    }
    for equals in [
        vec![(2, 0)],
        vec![(9, 1)],
        vec![(3, 7), (3, 7)],
        vec![(1, 0), (3, 7), (3, 8)],
    ] {
        assert!(matches!(
            table.read(&ShardQuery {
                equals,
                ..request()
            }),
            Err(Error::ContractMismatch)
        ));
    }
    let missing = table.read(&request())?;
    assert_eq!(
        missing.stats,
        ShardReadStats {
            candidates: 3,
            ..Default::default()
        }
    );
    assert!(!dir.path().join("0/1970").exists());
    seed(&mut table)?;
    for q in [
        ShardQuery {
            max_files: 2,
            ..request()
        },
        ShardQuery {
            max_cells: 39,
            ..request()
        },
        ShardQuery {
            max_work_bytes: 1,
            ..request()
        },
        ShardQuery {
            max_bytes: 1,
            ..request()
        },
    ] {
        assert!(matches!(table.read(&q), Err(Error::Backpressure)));
    }
    let full = table.read(&ShardQuery {
        max_cells: 40,
        ..request()
    })?;
    assert_eq!(full.stats.scanned, 8);
    assert_eq!(full.stats.workers, 3);
    seed(&mut table)?;
    Ok(())
}

#[test]
fn cancellation_during_scan_drops_all_read_locks() -> Result<()> {
    let (_dir, mut table) = fixture()?;
    seed(&mut table)?;
    let q = ShardQuery::new(vec![19_700_101], NonZeroUsize::MIN);
    let signal = q.clone();
    let result = table.map_files(&q, |source| {
        source.visit(&q, |_, _| {
            signal.cancelled.store(true, Ordering::Relaxed);
            Ok(())
        })
    });
    assert!(matches!(result,Err(Error::Io(e)) if e.kind()==io::ErrorKind::Interrupted));
    assert!(matches!(table.read(&q),Err(Error::Io(e)) if e.kind()==io::ErrorKind::Interrupted));
    seed(&mut table)?;
    Ok(())
}

#[test]
fn direct_misplaced_rows_fail_even_if_filtered_out() -> Result<()> {
    for misplaced in [row(0, 0, None, None), row(1, -1, None, None)] {
        let (dir, mut table) = fixture()?;
        seed(&mut table)?;
        let options = table.slots[0].1.definition.options(19_700_101)?;
        let file = Local.open_file(&dir.path().join("0/1970/01/01.mpart"), &options)?;
        file.accept(Batch::durable(vec![misplaced]))?;
        drop(file);
        let mut q = ShardQuery::new(vec![19_700_101], NonZeroUsize::MAX);
        q.equals = vec![(3, 999)];
        assert!(matches!(table.read(&q), Err(Error::Corrupt)));
        assert!(matches!(table.ohlcv(&q, 4, 5), Err(Error::Corrupt)));
    }
    Ok(())
}

#[test]
fn selected_writer_conflicts_but_unused_slot_need_not_open() -> Result<()> {
    let (_dir, mut table) = fixture()?;
    seed(&mut table)?;
    let held = table.slots[2].0.open_partition(19_700_101)?;
    let mut q = ShardQuery::new(vec![19_700_101], NonZeroUsize::MAX);
    assert!(matches!(table.read(&q), Err(Error::Conflict)));
    q.equals = vec![(3, 7), (1, 1)];
    assert_eq!(table.read(&q)?.rows, [row(1, 0, Some(3), None)]);
    drop(held);
    seed(&mut table)?;
    Ok(())
}

#[test]
fn rejects_versioned_and_buffered_files_before_scan() -> Result<()> {
    use crate::{
        accelerators::FileOptions,
        engine::{Buffered, QueueOptions},
    };
    for versioned in [true, false] {
        let (dir, table) = fixture()?;
        let path = dir.path().join("0/1970/01/01.mpart");
        fs::create_dir_all(path.parent().unwrap())?;
        let mut options = table.slots[0].1.definition.options(19_700_101)?;
        if versioned {
            options.schema = schema();
            let mut revision = options.schema.fields[0].clone();
            revision.id = 6;
            revision.name = "revision".into();
            options.schema.fields.push(revision);
            options.schema.revision_field = Some(6);
            let other = FileOptions::versioned(options.table_id, options.partition, options.schema);
            drop(Local.create_file(&path, &other)?);
        } else {
            drop(Buffered::create(&path, &options, QueueOptions::default())?);
        }
        let mut q = ShardQuery::new(vec![19_700_101], NonZeroUsize::MAX);
        for limit in [None, Some(0)] {
            q.limit = limit;
            for result in [table.read(&q).map(drop), table.ohlcv(&q, 4, 5).map(drop)] {
                if versioned {
                    assert!(matches!(result, Err(Error::ContractMismatch)));
                } else {
                    assert!(matches!(result, Err(Error::Unsupported)));
                }
            }
        }
    }
    Ok(())
}

#[test]
fn first_scan_error_follows_route_order_across_lanes() -> Result<()> {
    let (dir, mut table) = fixture()?;
    seed(&mut table)?;
    let negative = row(0, 0, None, Some(i128::MIN));
    assert_eq!(table.route(&negative)?.shard, 2);
    for outcome in table.append(Batch::durable(vec![negative; 2]), NonZeroUsize::MIN)? {
        outcome.result?;
    }
    let mut q = ShardQuery::new(vec![19_700_101], NonZeroUsize::MIN);
    assert!(matches!(table.ohlcv(&q, 4, 5), Err(Error::OutOfSpace)));
    let path = dir.path().join("1/1970/01/01.mpart");
    let mut bytes = fs::read(&path)?;
    *bytes.last_mut().unwrap() ^= 1;
    fs::write(path, bytes)?;
    for workers in [1, 2, 4] {
        q.workers = NonZeroUsize::new(workers).unwrap();
        assert!(matches!(table.ohlcv(&q, 4, 5), Err(Error::Corrupt)));
    }
    Ok(())
}
