use crate::{
    common::{options, trade},
    replacement::{row, spec},
};
use mpblaze_base::{
    Error, Result,
    accelerators::{FileFactory, FileOptions},
    concurrency::Snapshots,
    engine::{Cell, Guard, Local, Partition, Row, ViewCatalog, ViewValue},
    schema::DataType,
    views::Executor,
    write::{Batch, Operation, Writer},
};
use std::num::NonZeroUsize;

const SUMS: &str = r#"
generation=1
[views.totals]
select=["count(*)","count(price_ticks)","sum(price_ticks)","mean(price_ticks)","min(price_ticks)","max(price_ticks)"]
[views.visible]
select=["count(*)"]
[views.filtered]
parameters={limit="i64"}
select=["count(*)"]
filter="price_ticks > :limit"
[views.rows]
select=["trade_id"]
"#;

fn compare(file: &Partition, guard: &Guard<'_>, expected: Row) -> Result<()> {
    let catalog = ViewCatalog::from_toml(file, SUMS)?;
    let total = catalog.bind("totals", file, guard)?;
    assert!(matches!(total.query(&[]), Err(Error::Unsupported)));
    assert!(
        catalog
            .bind("rows", file, guard)?
            .aggregate_reference(&[])
            .is_err()
    );
    let reference = total.aggregate_reference(&[])?;
    assert_eq!(reference.rows, vec![expected]);
    assert_eq!(reference.rows[0][0], Cell::U64(reference.stats.input_rows));
    assert_eq!(
        reference.stats.batches,
        usize::from(reference.stats.input_rows > 0)
    );
    assert_eq!(total.execute(guard, total.plan(), &[])?, reference.rows);
    let count = catalog.bind("visible", file, guard)?;
    let report = count.aggregate(&[], NonZeroUsize::MIN)?;
    assert!(report.stats.exact_count);
    assert_eq!(report.stats.batches, 0);
    assert_eq!(report.rows, vec![vec![reference.rows[0][0].clone()]]);
    assert_eq!(count.aggregate_reference(&[])?.rows, report.rows);
    let filtered = catalog.bind("filtered", file, guard)?;
    let values = [ViewValue::signed(10)];
    let actual = filtered.aggregate(&values, NonZeroUsize::MIN)?;
    assert!(!actual.stats.exact_count);
    assert_eq!(actual.rows, filtered.aggregate_reference(&values)?.rows);
    Ok(())
}

#[test]
fn aggregate_only_visible_versions_and_keep_the_old_snapshot() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("day");
    let base = spec();
    let opts = FileOptions::mutable(base.table_id, base.partition, base.schema);
    let file = Local.create_file(&path, &opts)?;
    let before = vec![
        Cell::U64(3),
        Cell::U64(3),
        Cell::I128(42),
        Cell::I128(14_000_000),
        Cell::I128(10),
        Cell::I128(20),
    ];
    let after = vec![
        Cell::U64(2),
        Cell::U64(2),
        Cell::I128(25),
        Cell::I128(12_500_000),
        Cell::I128(10),
        Cell::I128(15),
    ];
    file.accept(Batch::durable(vec![
        row(1, 10, 1),
        row(2, 12, 1),
        row(3, 20, 1),
    ]))?;
    let guard = file.snapshot()?;
    compare(&file, &guard, before.clone())?;
    file.accept(Batch::durable(vec![row(2, 15, 2)]))?;
    file.mutate(Batch::durable(vec![Operation::Delete {
        key: 3u64.to_le_bytes().to_vec(),
        revision: 2,
        expected: None,
    }]))?;
    compare(&file, &file.snapshot()?, after.clone())?;
    compare(&file, &guard, before)?;
    drop(guard);
    drop(file);
    let file = Local.open_file(&path, &opts)?;
    compare(&file, &file.snapshot()?, after)
}

#[test]
fn empty_and_all_null_groups_keep_distinct_count_semantics() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut opts = options();
    opts.schema.fields[1].nullable = true;
    let file = Local.create_file(&dir.path().join("day"), &opts)?;
    for n in 0..=1 {
        if n > 0 {
            file.accept(Batch::durable(vec![vec![Cell::U64(1), Cell::Null]]))?;
        }
        compare(
            &file,
            &file.snapshot()?,
            vec![
                Cell::U64(n),
                Cell::U64(0),
                Cell::Null,
                Cell::Null,
                Cell::Null,
                Cell::Null,
            ],
        )?;
    }
    Ok(())
}

const CANDLES: &str = r#"
generation=1
[views.candles]
parameters={interval="duration_ns",minimum="i64"}
filter="price_ticks > :minimum"
group_by=["venue","time_bucket(timestamp, :interval)"]
order=["timestamp","trade_id"]
select=["open(price_ticks, timestamp)","high(price_ticks)","low(price_ticks)","close(price_ticks, timestamp)","sum(volume)","count(*)"]
"#;

fn market() -> FileOptions {
    let mut opts = options();
    for (id, name) in [(3, "venue"), (4, "timestamp"), (5, "volume")] {
        let mut f = opts.schema.fields[0].clone();
        f.name = name.into();
        f.id = id;
        if id == 4 {
            f.data_type = DataType {
                name: "timestamp".into(),
                parameters: vec!["ns".into()],
            };
        }
        opts.schema.fields.push(f);
    }
    opts
}

fn quote(id: u64, time: i64, price: i64, volume: u64) -> Row {
    let mut r = trade(id, price);
    r.extend([Cell::U64(7), Cell::I64(time), Cell::U64(volume)]);
    r
}

#[test]
fn tied_ticks_cross_batch_boundaries_and_negative_times_floor_to_the_minute() -> Result<()> {
    const MINUTE: i64 = 60_000_000_000;
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("market"), &market())?;
    let catalog = ViewCatalog::from_toml(&file, CANDLES)?;
    let args = [ViewValue::duration_ns(60_000_000_000), ViewValue::signed(0)];
    let empty = file.snapshot()?;
    assert_eq!(
        catalog.bind("candles", &file, &empty)?.read(&args)?,
        Vec::<Row>::new()
    );
    file.accept(Batch::durable(vec![
        quote(1, -1, 100, 2),
        quote(2, -1, 103, 1),
        quote(3, -1, 99, 4),
    ]))?;
    // Identical timestamps and identity keys require original operation order.
    for i in 0..4 {
        file.accept(Batch::durable(vec![quote(4, 0, 120 + i, 1); 1024]))?;
    }
    file.accept(Batch::durable(vec![
        quote(5, MINUTE, 125, 1),
        quote(6, MINUTE, -1, 99),
    ]))?;
    let snapshot = file.snapshot()?;
    let bound = catalog.bind("candles", &file, &snapshot)?;
    let expected = vec![
        vec![
            Cell::U64(7),
            Cell::I64(-MINUTE),
            Cell::I128(100),
            Cell::I128(103),
            Cell::I128(99),
            Cell::I128(99),
            Cell::I128(7),
            Cell::U64(3),
        ],
        vec![
            Cell::U64(7),
            Cell::I64(0),
            Cell::I128(120),
            Cell::I128(123),
            Cell::I128(120),
            Cell::I128(123),
            Cell::I128(4096),
            Cell::U64(4096),
        ],
        vec![
            Cell::U64(7),
            Cell::I64(MINUTE),
            Cell::I128(125),
            Cell::I128(125),
            Cell::I128(125),
            Cell::I128(125),
            Cell::I128(1),
            Cell::U64(1),
        ],
    ];
    assert_eq!(bound.aggregate_reference(&args)?.rows, expected);
    let budget = mpblaze_base::engine::MemoryBudget::new(32 << 20);
    let pin = file.managed_snapshot(&budget, 4096)?;
    assert!(matches!(
        pin.aggregate(&catalog, "candles", &args, NonZeroUsize::MIN, 1),
        Err(Error::Backpressure)
    ));
    let bar = pin.aggregate(&catalog, "candles", &args, NonZeroUsize::MIN, 8192)?;
    assert_eq!(bar.rows, expected);
    drop(pin);
    assert_eq!(budget.used(), 0);
    for workers in [1, 2, 4] {
        let result = bound.aggregate(&args, NonZeroUsize::new(workers).unwrap())?;
        assert_eq!(result.rows, expected);
        assert_eq!(result.stats.workers, workers);
        assert_eq!(result.stats.input_rows, 4100);
        assert!(result.stats.merges >= 6);
        assert!(result.stats.peak_state_bytes > 0);
    }
    let mut changed = bound.plan().clone();
    changed.order.reverse();
    assert!(bound.execute(&snapshot, &changed, &args).is_err());
    for bad in [0, u64::MAX] {
        assert!(
            bound
                .read(&[ViewValue::duration_ns(bad), ViewValue::signed(0)])
                .is_err()
        );
    }
    assert!(catalog.explain("candles")?.contains("time_bucket@1"));
    Ok(())
}

#[test]
fn decimal_sum_is_checked_and_unknown_reducers_never_run() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut opts = options();
    opts.schema.fields[1].data_type = DataType {
        name: "decimal".into(),
        parameters: vec!["2".into()],
    };
    let file = Local.create_file(&dir.path().join("decimals"), &opts)?;
    let source = "generation=1\n[views.total]\nselect=['sum(price_ticks)']";
    assert!(ViewCatalog::from_toml(&file, &source.replace("sum", "median")).is_err());
    let catalog = ViewCatalog::from_toml(&file, source)?;
    file.accept(Batch::durable(vec![
        vec![Cell::U64(7), Cell::I128(i128::MAX)],
        vec![Cell::U64(8), Cell::I128(1)],
    ]))?;
    let snapshot = file.snapshot()?;
    let view = catalog.bind("total", &file, &snapshot)?;
    assert!(view.read(&[]).is_err());
    assert!(view.aggregate_reference(&[]).is_err());
    Ok(())
}

#[test]
fn filtered_count_explains_the_scan_column_without_keys() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut opts = options();
    opts.schema.key_fields.clear();
    opts.schema.sort_key.clear();
    let file = Local.create_file(&dir.path().join("day"), &opts)?;
    let catalog = ViewCatalog::from_toml(&file, SUMS)?;
    assert!(
        catalog
            .explain("filtered")?
            .lines()
            .any(|line| line == "required=1,2")
    );
    Ok(())
}
