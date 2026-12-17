use crate::common::options;
use mpblaze_base::{
    Error, Result,
    accelerators::{FileFactory, FileOptions},
    concurrency::{Snapshot, Snapshots},
    engine::{Cell, Guard, Local, Partition, Row, SavedReport, ViewCatalog, ViewValue},
    materialization::{Materializer, Policy},
    schema::DataType,
    write::{Batch, Operation, Writer},
};

const SOURCE: &str = r#"generation=1
[views.totals]
select=["sum(price_ticks)","min(price_ticks)","mean(price_ticks)", "count(*)"]
group_by=["venue"]
[views.buckets]
parameters={width="duration_ns"}
group_by=["time_bucket(ts, :width)"]
select=["sum(price_ticks)"]
[views.ordered]
order=["ts"]
select=["open(price_ticks, ts)"]
group_by=["venue"]
"#;

fn profile() -> Result<FileOptions> {
    let base = options();
    let mut schema = base.schema;
    for (id, name) in [(3, "venue"), (4, "revision"), (5, "ts")] {
        let mut field = schema.fields[0].clone();
        field.id = id;
        field.name = name.into();
        if id == 5 {
            field.data_type = DataType {
                name: "timestamp".into(),
                parameters: vec!["ns".into()],
            };
        }
        schema.fields.push(field);
    }
    schema.revision_field = Some(4);
    let mut opts = FileOptions::mutable(base.table_id, base.partition, schema);
    opts.enable_sealing()?;
    Ok(opts)
}

fn row(id: u64, venue: u64, price: i64, revision: u64) -> Row {
    vec![
        Cell::U64(id),
        Cell::I64(price),
        Cell::U64(venue),
        Cell::U64(revision),
        Cell::I64(if venue == 1 { 0 } else { 60 }),
    ]
}

fn verify(catalog: &ViewCatalog, file: &Partition, guard: &Guard<'_>) -> Result<SavedReport> {
    let expected = catalog
        .bind("totals", file, guard)?
        .aggregate_reference(&[])?
        .rows;
    let actual = catalog
        .materialized("totals", file, Policy::OnCompaction, &[])?
        .read(guard)?;
    assert_eq!(actual.rows, expected);
    assert_eq!(
        catalog
            .materialized("totals", file, Policy::Disabled, &[])?
            .read(guard)?
            .rows,
        expected
    );
    Ok(actual)
}

#[test]
fn reconcile_winners_and_discard_a_deleted_minimum() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("day");
    let opts = profile()?;
    let file = Local.create_file(&path, &opts)?;
    let catalog = ViewCatalog::from_toml(&file, SOURCE)?;
    file.accept(Batch::durable(vec![
        row(1, 1, 7, 1),
        row(2, 2, 1, 1),
        row(3, 2, 10, 1),
        row(4, 3, 50, 1),
    ]))?;
    let saved = catalog.materialized("totals", &file, Policy::OnCompaction, &[])?;
    assert_eq!(saved.progress("totals")?, 0);
    saved.refresh("totals", 1)?;
    let old = file.snapshot()?;
    let exact = verify(&catalog, &file, &old)?;
    assert_eq!((exact.reused, exact.source_rows), (3, 0));
    let first = exact.rows;
    file.accept(Batch::durable(vec![row(5, 1, 3, 1)]))?;
    let merged = verify(&catalog, &file, &file.snapshot()?)?;
    assert_eq!((merged.reused, merged.source_rows, merged.added), (3, 1, 1));
    assert_eq!(merged.rows[0][1], Cell::I128(10));
    file.mutate(Batch::durable(vec![Operation::Delete {
        key: 2u64.to_le_bytes().to_vec(),
        revision: 2,
        expected: None,
    }]))?;
    let deleted = verify(&catalog, &file, &file.snapshot()?)?;
    assert_eq!(
        (deleted.removed, deleted.invalidated, deleted.reused),
        (1, 1, 2)
    );
    assert_eq!(deleted.rows[1][2], Cell::I128(10));
    file.accept(Batch::durable(vec![row(1, 3, 8, 2)]))?;
    let moved = verify(&catalog, &file, &file.snapshot()?)?;
    assert_eq!((moved.removed, moved.added, moved.invalidated), (2, 2, 2));
    assert_eq!(moved.rows[2][1], Cell::I128(58));
    assert_eq!(verify(&catalog, &file, &old)?.rows, first);
    assert!(saved.refresh("totals", 3).is_err());
    assert_eq!(saved.progress("totals")?, 1);
    drop(old);
    drop(saved);
    drop(file);
    let file = Local.open_file(&path, &opts)?;
    let before = file.snapshot()?;
    assert_eq!(
        verify(&catalog, &file, &before)?.reason,
        "unverified_prefix"
    );
    drop(before);
    let saved = catalog.materialized("totals", &file, Policy::OnCompaction, &[])?;
    saved.refresh("totals", 4)?;
    assert_eq!(saved.progress("totals")?, 4);
    drop(saved);
    drop(file);
    let file = Local.open_file(&path, &opts)?;
    let guard = file.snapshot()?;
    assert_eq!(verify(&catalog, &file, &guard)?.reason, "verified");
    assert_eq!(verify(&catalog, &file, &guard)?.reason, "exact");
    Ok(())
}

#[test]
fn keep_sealed_results_read_only_and_check_parameters_and_foreign_guards() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("day");
    let opts = profile()?;
    let file = Local.create_file(&path, &opts)?;
    let other = Local.create_file(&dir.path().join("other"), &opts)?;
    let catalog = ViewCatalog::from_toml(&file, SOURCE)?;
    for (target, first) in [(&file, 7), (&other, 999)] {
        target.accept(Batch::durable(vec![row(1, 1, first, 1), row(2, 2, 11, 1)]))?;
    }
    let params = [ViewValue::duration_ns(60)];
    let saved = catalog.materialized("buckets", &file, Policy::OnSeal, &params)?;
    assert!(matches!(
        catalog.materialized("totals", &file, Policy::Incremental, &[]),
        Err(Error::Unsupported)
    ));
    assert!(matches!(
        catalog.materialized("ordered", &file, Policy::OnSeal, &[]),
        Err(Error::Unsupported)
    ));
    assert!(saved.refresh("unknown", 1).is_err());
    assert!(saved.progress("unknown").is_err());
    let disabled = catalog.materialized("buckets", &file, Policy::Disabled, &params)?;
    assert_eq!(disabled.progress("buckets")?, 0);
    assert!(disabled.refresh("buckets", 1).is_err());
    saved.refresh("buckets", 1)?;
    assert_eq!(saved.progress("buckets")?, 1);
    assert!(saved.refresh("buckets", 1).is_err());
    assert!(matches!(
        saved.read(&other.snapshot()?),
        Err(Error::InvalidSnapshot)
    ));
    let expected = vec![
        vec![Cell::I64(0), Cell::I128(7)],
        vec![Cell::I64(60), Cell::I128(11)],
    ];
    let actual = saved.read(&file.snapshot()?)?;
    assert_eq!(actual.rows, expected);
    assert_eq!(actual.source_rows, 0);
    drop(disabled);
    drop(saved);
    drop(file);
    {
        use mpblaze_base::maintenance::{Command, CommandControl, Mode};
        let inspector = mpblaze_base::engine::Inspector::open(&path)?;
        let diagnostics = inspector.execute(Command::Check, Mode::ReadOnly, false)?;
        assert!(diagnostics.iter().any(|d| d.component == "materialization"
            && d.message.contains("through=1")
            && d.message.contains("coverage=unchecked")));
    }
    let sealed = Partition::open_sealed(&path, &opts)?;
    let reopened = sealed.partition();
    let guard = sealed.snapshot()?;
    let reader = catalog.materialized("buckets", reopened, Policy::OnSeal, &params)?;
    assert_eq!(reader.read(&guard)?.rows, expected);
    assert_eq!(reader.read(&guard)?.reused, 2);
    let changed = catalog.materialized(
        "buckets",
        reopened,
        Policy::OnSeal,
        &[ViewValue::duration_ns(120)],
    )?;
    assert_eq!(changed.progress("buckets")?, 0);
    let result = changed.read(&guard)?;
    assert_eq!(result.reason, "dependencies");
    assert_eq!(result.rows, vec![vec![Cell::I64(0), Cell::I128(18)]]);
    assert!(reader.refresh("buckets", 1).is_err());
    Ok(())
}

#[test]
fn overlapping_buckets_and_old_snapshots_do_not_share_new_coverage() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &profile()?)?;
    let catalog = ViewCatalog::from_toml(&file, SOURCE)?;
    let params = [ViewValue::duration_ns(60)];
    let saved = catalog.materialized("buckets", &file, Policy::OnCompaction, &params)?;
    file.accept(Batch::durable(vec![row(1, 1, 7, 1), row(2, 2, 11, 1)]))?;
    let old = file.snapshot()?;
    assert_eq!(saved.read(&old)?.reason, "missing");
    file.accept(Batch::durable(vec![row(3, 1, 3, 1)]))?;
    saved.refresh("buckets", 2)?;
    let stale = saved.read(&old)?;
    assert_eq!(stale.reason, "older_snapshot");
    assert_eq!(stale.rows[0][1], Cell::I128(7));
    let now = file.snapshot()?;
    let current = saved.read(&now)?;
    assert_eq!(
        current.rows,
        vec![
            vec![Cell::I64(0), Cell::I128(10)],
            vec![Cell::I64(60), Cell::I128(11)]
        ]
    );
    assert_eq!(
        current.rows,
        catalog
            .bind("buckets", &file, &now)?
            .aggregate_reference(&params)?
            .rows
    );
    let unrelated = Local.create_file(&dir.path().join("raw"), &options())?;
    assert!(
        catalog
            .materialized("buckets", &unrelated, Policy::Disabled, &params)
            .is_err()
    );
    let raw = ViewCatalog::from_toml(
        &unrelated,
        "generation=1\n[views.g]\nselect=['sum(price_ticks)']\ngroup_by=['trade_id']",
    )?;
    assert!(
        raw.materialized("g", &unrelated, Policy::OnCompaction, &[])
            .is_err()
    );
    Ok(())
}

#[test]
fn corruption_is_optional_and_projection_ownership_is_exclusive() -> Result<()> {
    use std::{
        fs::OpenOptions,
        io::{Read, Seek, SeekFrom, Write},
    };
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("day");
    let opts = profile()?;
    let file = Local.create_file(&path, &opts)?;
    let catalog = ViewCatalog::from_toml(&file, SOURCE)?;
    file.accept(Batch::durable(vec![row(1, 1, 7, 1)]))?;
    catalog
        .materialized("totals", &file, Policy::OnCompaction, &[])?
        .refresh("totals", 1)?;
    let sort = &opts.schema.sort_key;
    assert!(
        file.build_projection(&file.snapshot()?, "price", sort)
            .is_err()
    );
    drop(file);
    let mut raw = OpenOptions::new().read(true).write(true).open(&path)?;
    let mut last = [0];
    raw.seek(SeekFrom::End(-1))?;
    raw.read_exact(&mut last)?;
    raw.seek(SeekFrom::End(-1))?;
    raw.write_all(&[last[0] ^ 1])?;
    raw.sync_all()?;
    drop(raw);
    let file = Local.open_file(&path, &opts)?;
    let actual = verify(&catalog, &file, &file.snapshot()?)?;
    assert_eq!(actual.reused, 0);
    assert_eq!(actual.rows[0][1], Cell::I128(7));
    let projected = Local.create_file(&dir.path().join("projected"), &opts)?;
    projected.accept(Batch::durable(vec![row(1, 1, 7, 1)]))?;
    projected.build_projection(&projected.snapshot()?, "price", sort)?;
    let before = projected.snapshot()?.generation();
    let saved = catalog.materialized("totals", &projected, Policy::OnCompaction, &[])?;
    assert!(saved.refresh("totals", 1).is_err());
    assert_eq!(projected.snapshot()?.generation(), before);
    Ok(())
}

#[test]
fn a_valid_cache_from_a_different_history_cannot_override_the_source() -> Result<()> {
    use std::{
        fs::OpenOptions,
        io::{Read, Seek, SeekFrom, Write},
    };
    let dir = tempfile::tempdir()?;
    let opts = profile()?;
    let mut previous = Vec::new();
    for (name, price) in [("other", 900), ("day", 7)] {
        let path = dir.path().join(name);
        let file = Local.create_file(&path, &opts)?;
        let catalog = ViewCatalog::from_toml(&file, SOURCE)?;
        file.accept(Batch::durable(vec![row(1, 1, price, 1)]))?;
        let refresh = catalog
            .materialized("totals", &file, Policy::OnCompaction, &[])?
            .refresh_report(1)?;
        drop(file);
        // The first slot stores a single header. Publication writes that header twice.
        let extent = refresh.written - 144;
        let mut raw = OpenOptions::new().read(true).write(true).open(&path)?;
        raw.seek(SeekFrom::End(-i64::try_from(extent).unwrap()))?;
        if previous.is_empty() {
            raw.read_to_end(&mut previous)?;
            assert_eq!(&previous[..4], b"MPA1");
        } else {
            assert_eq!(previous.len(), extent);
            raw.write_all(&previous)?;
            raw.sync_all()?;
            drop(raw);
            let restored = Local.open_file(&path, &opts)?;
            let report = verify(&catalog, &restored, &restored.snapshot()?)?;
            assert_eq!(report.reason, "unverified_state");
            assert_eq!(report.rows[0][1], Cell::I128(7));
        }
    }
    Ok(())
}

#[test]
fn empty_prefix_reloads_and_read_only_handles_preserve_progress() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("day");
    let mut opts = profile()?;
    let file = Local.create_file(&path, &opts)?;
    let catalog = ViewCatalog::from_toml(&file, SOURCE)?;
    let view = catalog.materialized("totals", &file, Policy::OnCompaction, &[])?;
    let empty = view.refresh_report(0)?;
    assert_eq!(empty.source_rows, 0);
    let initial = view.read(&file.snapshot()?)?;
    assert_eq!(initial.rows, Vec::<Row>::new());
    file.accept(Batch::durable(vec![row(1, 1, 7, 1), row(2, 1, 20, 1)]))?;
    assert_eq!(view.read(&file.snapshot()?)?.rows[0][2], Cell::I128(7));
    view.refresh("totals", 1)?;
    let new = SOURCE
        .replace("generation=1", "generation=2")
        .replace("min(", "max(");
    catalog.reload(&new)?;
    let guard = file.snapshot()?;
    let changed = catalog.materialized("totals", &file, Policy::OnCompaction, &[])?;
    let result = changed.read(&guard)?;
    assert_eq!(result.reason, "dependencies");
    assert_eq!(result.rows[0][2], Cell::I128(20));
    assert_eq!(view.read(&guard)?.rows[0][2], Cell::I128(7));
    drop(guard);
    drop(changed);
    drop(view);
    drop(file);
    opts.storage.read_only = true;
    let file = Local.open_file(&path, &opts)?;
    let initial = ViewCatalog::from_toml(&file, SOURCE)?;
    let reader = initial.materialized("totals", &file, Policy::OnCompaction, &[])?;
    assert!(matches!(
        reader.refresh("totals", 1),
        Err(Error::Unsupported)
    ));
    assert_eq!(reader.progress("totals")?, 1);
    assert_eq!(reader.read(&file.snapshot()?)?.rows[0][2], Cell::I128(7));
    Ok(())
}

#[test]
fn rejected_seal_leaves_the_tail_available_for_a_projection() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("busy");
    let opts = profile()?;
    let file = Local.create_file(&path, &opts)?;
    file.accept(Batch::durable(vec![row(1, 1, 7, 1)]))?;
    let pinned = file.snapshot()?;
    file.rewrite(&mpblaze_base::engine::CompactionOptions::default(), false)?;
    let before = path.metadata()?.len();
    let catalog = ViewCatalog::from_toml(&file, SOURCE)?;
    let saved = catalog.materialized("totals", &file, Policy::OnSeal, &[])?;
    assert!(matches!(
        saved.refresh("totals", 1),
        Err(Error::Backpressure)
    ));
    assert_eq!(path.metadata()?.len(), before);
    drop(pinned);
    file.build_projection(&file.snapshot()?, "price", &opts.schema.sort_key)?;
    Ok(())
}

#[test]
fn metadata_counts_and_saved_reads_report_reduction_work() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &profile()?)?;
    file.accept(Batch::durable(vec![row(1, 1, 7, 1)]))?;
    let catalog =
        ViewCatalog::from_toml(&file, &format!("{SOURCE}\n[views.n]\nselect=['count(*)']"))?;
    let count = catalog.materialized("n", &file, Policy::Disabled, &[])?;
    assert_eq!(count.read(&file.snapshot()?)?.source_rows, 0);
    assert!(matches!(
        catalog.materialized("buckets", &file, Policy::Incremental, &[]),
        Err(Error::Unsupported)
    ));
    let view = catalog.materialized("totals", &file, Policy::OnCompaction, &[])?;
    assert!(view.refresh_report(1)?.page_bytes > 0);
    let exact = view.read(&file.snapshot()?)?;
    assert!(exact.state_bytes > 0);
    file.accept(Batch::durable(vec![row(2, 1, 7, 1)]))?;
    assert_eq!(view.read(&file.snapshot()?)?.state_bytes, exact.state_bytes);
    Ok(())
}
