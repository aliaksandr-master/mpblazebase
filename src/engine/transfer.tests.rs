use super::*;
use crate::{
    accelerators::{FileFactory, FileOptions},
    engine::{CompactionOptions, Local, tests::trades},
    mutation::Version,
    query::{Query, Reader},
    schema::Field,
    write::{Batch, Writer},
};

fn profile() -> Result<FileOptions> {
    let mut profile = trades::options();
    profile.enable_compaction()?;
    Ok(profile)
}

fn extend(options: &mut FileOptions, types: &[&str]) {
    let schema = &mut options.schema;
    schema.version += 1;
    for ty in types {
        let id = schema.fields.last().unwrap().id + 1;
        let mut field = Field {
            id,
            name: format!("extra_{id}"),
            nullable: true,
            ..schema.fields[0].clone()
        };
        field.data_type.name = (*ty).into();
        schema.fields.push(field);
    }
}

fn versioned() -> FileOptions {
    let mut schema = trades::options().schema;
    schema.fields.push(Field {
        id: 8,
        name: "revision".into(),
        ..schema.fields[0].clone()
    });
    schema.revision_field = Some(8);
    FileOptions::versioned([42; 16], 7, schema)
}

fn read(file: &Partition) -> Result<Vec<Row>> {
    file.read(&file.snapshot()?, &Query::all(file.schema()))?
        .collect()
}

#[test]
fn checkpoint_and_tail_replay_preserves_batches_across_rebuild_and_rewrite() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let source = Local.create_file(&dir.path().join("source"), &profile()?)?;
    let mut options = profile()?;
    options.table_id = [43; 16];
    options.schema.key_fields = vec![2];
    options.schema.sort_key[0].field = 2;
    extend(&mut options, &["i64", "utf8"]);
    let path = dir.path().join("new");
    let target = Local.create_file(&path, &options)?;
    let first = trades::trade(2, 10);
    let second = trades::trade(1, 20);
    let third = trades::trade(3, 10);
    let tail = trades::trade(4, -5);
    source.accept(Batch::durable(vec![first.clone(), second.clone()]))?;
    source.accept(Batch::durable(vec![third.clone()]))?;
    let before = preview(&source, &source.snapshot()?, target.schema())?;
    assert!(
        source
            .rewrite(&CompactionOptions::default(), false)?
            .published
    );
    assert_eq!(
        before,
        preview(&source, &source.snapshot()?, target.schema())?
    );
    source.accept(Batch::durable(vec![tail.clone()]))?;
    let guard = source.snapshot()?;
    source.accept(Batch::durable(vec![trades::trade(5, 0)]))?;
    let report = preview(&source, &guard, target.schema())?;
    assert_eq!(target.snapshot()?.visible_through(), 0);
    assert_eq!(transfer(&source, &guard, &target)?, report);
    assert_eq!(
        (report.through, report.rows, report.visible, report.control),
        (3, 4, 4, 45)
    );
    assert_eq!(report.payload_bytes, target.snapshot()?.usage.bytes);
    assert_ne!(before.digest, report.digest);
    let projected = [tail, first, third, second].map(|mut row| {
        row.extend([Cell::Null, Cell::Null]);
        row
    });
    assert_eq!(read(&target)?, projected);
    assert!(
        target
            .rewrite(&CompactionOptions::default(), false)?
            .published
    );
    drop(target);
    let reopened = Local.open_file(&path, &options)?;
    assert_eq!(read(&reopened)?, projected);
    let after = reopened.snapshot()?;
    assert_eq!(preview(&reopened, &after, reopened.schema())?, report);
    for (row, (commit_seq, op_index)) in [(1, 0), (1, 1), (2, 0), (3, 0)].into_iter().enumerate() {
        assert_eq!(
            reopened.catalog(&after)?.version(row)?,
            Version {
                revision: 0,
                commit_seq,
                op_index
            }
        );
    }
    Ok(())
}

#[test]
fn versioned_history_retains_hidden_rows_and_tie_breaks() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let source = Local.create_file(&dir.path().join("old"), &versioned())?;
    let mut options = versioned();
    extend(&mut options, &["bool"]);
    let target = Local.create_file(&dir.path().join("new"), &options)?;
    let row = |price, revision| vec![Cell::U64(7), Cell::I64(price), Cell::U64(revision)];
    source.accept(Batch::durable(vec![row(10, 4), row(20, 2)]))?;
    source.accept(Batch::durable(vec![row(30, 4), row(40, 4), row(50, 1)]))?;
    let guard = source.snapshot()?;
    let report = transfer(&source, &guard, &target)?;
    assert_eq!((report.through, report.rows, report.visible), (2, 5, 1));
    assert_eq!(report.control, 200);
    assert_eq!(report, preview(&source, &guard, target.schema())?);
    let after = target.snapshot()?;
    assert_eq!(target.catalog(&after)?.by_sort, [3]);
    for position in 0..5 {
        assert_eq!(
            source.catalog(&guard)?.version(position)?,
            target.catalog(&after)?.version(position)?
        );
    }
    assert_eq!(
        read(&target)?,
        [vec![Cell::U64(7), Cell::I64(40), Cell::U64(4), Cell::Null]]
    );
    let impostor = Local.create_file(&dir.path().join("impostor"), &versioned())?;
    impostor.accept(Batch::durable(vec![row(10, 5), row(20, 2)]))?;
    impostor.accept(Batch::durable(vec![row(30, 4), row(40, 4), row(50, 1)]))?;
    assert!(matches!(
        verify(&source, &guard, &impostor),
        Err(Error::Corrupt)
    ));
    Ok(())
}

#[test]
fn audit_distinguishes_signed_zero_nan_payloads_and_equal_length_bytes() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut options = profile()?;
    extend(&mut options, &["f32", "f64", "binary", "utf8"]);
    let source = Local.create_file(&dir.path().join("old"), &options)?;
    let row = |zero, bits, byte| {
        vec![
            Cell::U64(1),
            Cell::I64(-1),
            Cell::F32(zero),
            Cell::F64(f64::from_bits(bits)),
            Cell::Binary(vec![0, byte]),
            Cell::Utf8("café".into()),
        ]
    };
    let nan = 0x7ff8_0000_0000_0123_u64;
    source.accept(Batch::durable(vec![row(-0.0, nan, 255)]))?;
    let guard = source.snapshot()?;
    extend(&mut options, &["bool"]);
    let target = Local.create_file(&dir.path().join("new"), &options)?;
    let report = transfer(&source, &guard, &target)?;
    assert_eq!(report.control, i128::from(nan) + (1 << 31) + 7);
    for (i, mut changed) in [
        row(0.0, nan, 255),
        row(-0.0, nan + 1, 255),
        row(-0.0, nan, 0),
    ]
    .into_iter()
    .enumerate()
    {
        let wrong = Local.create_file(&dir.path().join(i.to_string()), &options)?;
        changed.push(Cell::Null);
        wrong.accept(Batch::durable(vec![changed]))?;
        assert_ne!(
            report.digest,
            preview(&wrong, &wrong.snapshot()?, wrong.schema())?.digest
        );
        assert!(matches!(
            verify(&source, &guard, &wrong),
            Err(Error::Corrupt)
        ));
    }
    Ok(())
}

#[test]
fn empty_and_invalid_inputs_preserve_existing_data() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let source = Local.create_file(&dir.path().join("old"), &profile()?)?;
    let target = Local.create_file(&dir.path().join("new"), &profile()?)?;
    let empty = source.snapshot()?;
    assert_eq!(transfer(&source, &empty, &target)?.rows, 0);
    assert!(matches!(
        transfer(&source, &target.snapshot()?, &target),
        Err(Error::InvalidSnapshot)
    ));
    let plain = Local.create_file(&dir.path().join("plain"), &trades::options())?;
    assert!(matches!(
        transfer(&source, &empty, &plain),
        Err(Error::Unsupported)
    ));
    let mut narrow = source.schema().clone();
    narrow.fields.pop();
    assert!(matches!(
        preview(&source, &empty, &narrow),
        Err(Error::ContractMismatch)
    ));
    target.accept(Batch::durable(vec![trades::trade(1, 5)]))?;
    assert!(matches!(
        transfer(&source, &empty, &target),
        Err(Error::Conflict)
    ));
    assert!(matches!(
        verify(&source, &empty, &target),
        Err(Error::Corrupt)
    ));
    assert_eq!(read(&target)?, [trades::trade(1, 5)]);
    Ok(())
}

#[test]
fn malformed_origins_and_broken_usage_cannot_be_published() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let source = Local.create_file(&dir.path().join("old"), &profile()?)?;
    let target = Local.create_file(&dir.path().join("new"), &profile()?)?;
    let row = trades::trade(2, 10);
    source.accept(Batch::durable(vec![row.clone()]))?;
    let mut wrong = source.snapshot()?;
    wrong.usage.rows += 1;
    assert!(matches!(
        batches(&source, &wrong, target.schema(), |_, _, _| Ok(())),
        Err(Error::Corrupt)
    ));
    let guard = source.snapshot()?;
    let mut audit = Audit::new(&source, &guard)?;
    assert!(matches!(
        audit.record(2, std::slice::from_ref(&row), &[]),
        Err(Error::Corrupt)
    ));
    let pages = data::encode(source.schema(), &[row])?;
    let malformed = checkpoint::encode(&[(2, 1)], &pages)?;
    source.state()?.disk.append(&malformed, 1)?;
    assert!(matches!(
        transfer(&source, &source.snapshot()?, &target),
        Err(Error::Corrupt)
    ));
    assert_eq!(target.snapshot()?.visible_through(), 0);
    assert_eq!(read(&target)?, Vec::<Row>::new());
    assert!(matches!(target.flush(), Err(Error::UnknownOutcome)));
    Ok(())
}

#[test]
fn cached_catalog_does_not_hide_corruption_after_preview() -> Result<()> {
    use std::io::{Seek, SeekFrom, Write};

    let dir = tempfile::tempdir()?;
    let path = dir.path().join("old");
    let source = Local.create_file(&path, &profile()?)?;
    let target = Local.create_file(&dir.path().join("new"), &profile()?)?;
    source.accept(Batch::durable(vec![trades::trade(2, 10)]))?;
    let guard = source.snapshot()?;
    preview(&source, &guard, target.schema())?;
    let offset = source
        .frames(&guard)?
        .next_payload()?
        .ok_or(Error::Corrupt)?
        .0;
    let mut raw = std::fs::OpenOptions::new().write(true).open(path)?;
    raw.seek(SeekFrom::Start(offset))?;
    raw.write_all(b"X")?;
    assert!(matches!(
        preview(&source, &guard, target.schema()),
        Err(Error::Corrupt)
    ));
    assert!(matches!(
        transfer(&source, &guard, &target),
        Err(Error::Corrupt)
    ));
    assert_eq!(target.snapshot()?.visible_through(), 0);
    Ok(())
}

#[test]
fn width_limit_is_checked_before_padding() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let source = Local.create_file(&dir.path().join("old"), &profile()?)?;
    source.accept(Batch::durable(vec![trades::trade(1, 0); 1024]))?;
    let mut options = profile()?;
    extend(&mut options, &["bool"; data::MAX_CELLS / 1024]);
    assert!(matches!(
        preview(&source, &source.snapshot()?, &options.schema),
        Err(Error::ContractMismatch)
    ));
    options.schema.fields.truncate(data::MAX_CELLS / 2048 + 1);
    source.accept(Batch::durable(vec![trades::trade(2, 0); 1024]))?;
    assert!(matches!(
        preview(&source, &source.snapshot()?, &options.schema),
        Err(Error::Backpressure)
    ));
    Ok(())
}

#[test]
fn control_wraps_with_unsigned_and_signed_coefficients() {
    let row = [
        Cell::Null,
        Cell::Bool(true),
        Cell::I8(-1),
        Cell::I16(-2),
        Cell::I32(-3),
        Cell::I64(-4),
        Cell::I128(i128::MAX),
        Cell::U8(1),
        Cell::U16(2),
        Cell::U32(3),
        Cell::U64(4),
        Cell::U128(u128::MAX),
    ];
    assert_eq!(
        row.iter()
            .map(contribution)
            .fold(0_i128, i128::wrapping_add),
        i128::MAX
    );
}

#[test]
fn interrupted_and_foreign_handles_fail_closed() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let source = Local.create_file(&dir.path().join("source"), &profile()?)?;
    let target = Local.create_file(&dir.path().join("target"), &profile()?)?;
    let plain = Local.create_file(&dir.path().join("plain"), &trades::options())?;
    let old = source.snapshot()?;
    assert!(matches!(
        transfer(&source, &old, &source),
        Err(Error::Conflict)
    ));
    assert!(batches(&plain, &plain.snapshot()?, plain.schema(), |_, _, _| Ok(())).is_err());
    assert!(batches(&target, &old, target.schema(), |_, _, _| Ok(())).is_err());
    assert!(verify(&source, &target.snapshot()?, &target).is_err());
    target.shutdown()?;
    assert!(transfer(&source, &old, &target).is_err());
    std::thread::scope(|scope| {
        assert!(
            scope
                .spawn(|| {
                    let _lock = target.state.lock().unwrap();
                    panic!("lost target");
                })
                .join()
                .is_err()
        );
    });
    assert!(transfer(&source, &old, &target).is_err());
    assert!(verify(&source, &old, &target).is_err());
    Ok(())
}

#[test]
fn a_damaged_target_never_compares_equal() -> Result<()> {
    use std::{
        fs::OpenOptions,
        io::{Seek, SeekFrom, Write},
    };
    let dir = tempfile::tempdir()?;
    let source = Local.create_file(&dir.path().join("source"), &profile()?)?;
    let path = dir.path().join("target");
    let target = Local.create_file(&path, &profile()?)?;
    for file in [&source, &target] {
        file.accept(Batch::durable(vec![trades::trade(42, 1)]))?;
    }
    let guard = source.snapshot()?;
    let mut raw = OpenOptions::new().write(true).open(path)?;
    raw.seek(SeekFrom::End(-32))?;
    raw.write_all(&[0; 32])?;
    raw.sync_all()?;
    assert!(verify(&source, &guard, &target).is_err());
    assert!(preview(&target, &target.snapshot()?, target.schema()).is_err());
    let mut audit = Audit::new(&source, &guard)?;
    audit.usage.rows = 1;
    assert!(audit.record(2, &[trades::trade(1, 1)], &[]).is_err());
    Ok(())
}

#[test]
fn cold_verification_rejects_bad_source_pages_before_reuse() -> Result<()> {
    use crate::{
        engine::ViewCatalog,
        materialization::{Materializer, Policy},
    };
    use std::{
        fs::OpenOptions,
        io::{Seek, SeekFrom, Write},
    };
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("old");
    let file = Local.create_file(&path, &profile()?)?;
    let target = Local.create_file(&dir.path().join("new"), &profile()?)?;
    file.accept(Batch::durable(vec![trades::trade(42, 1)]))?;
    let views = ViewCatalog::from_toml(
        &file,
        "generation=1\n[views.g]\nselect=['sum(price_ticks)']\ngroup_by=['trade_id']",
    )?;
    let saved = views.materialized("g", &file, Policy::OnCompaction, &[])?;
    saved.refresh("g", 1)?;
    target.accept(Batch::durable(vec![trades::trade(42, 1)]))?;
    let guard = file.snapshot()?;
    let page = &file.catalog(&guard)?.pages[1].block;
    file.state()?.saved_digest = None;
    let mut raw = OpenOptions::new().write(true).open(&path)?;
    raw.seek(SeekFrom::Start(page.offset))?;
    raw.write_all(&[0xFF; 8])?;
    raw.sync_all()?;
    assert!(matches!(saved.read(&guard), Err(Error::Corrupt)));
    assert!(matches!(saved.read(&file.snapshot()?), Err(Error::Corrupt)));
    assert!(matches!(saved.refresh("g", 1), Err(Error::Corrupt)));
    assert!(matches!(
        verify(&file, &file.snapshot()?, &target),
        Err(Error::Corrupt)
    ));
    Ok(())
}

#[test]
fn a_migration_must_not_hide_an_unusable_source_lock() -> Result<()> {
    use crate::{
        engine::ViewCatalog,
        materialization::{Materializer, Policy},
    };
    let dir = tempfile::tempdir()?;
    let source = Local.create_file(&dir.path().join("old"), &profile()?)?;
    let guard = source.snapshot()?;
    let views = ViewCatalog::from_toml(
        &source,
        "generation=1\n[views.g]\nselect=['sum(price_ticks)']\ngroup_by=['trade_id']",
    )?;
    let saved = views.materialized("g", &source, Policy::OnCompaction, &[])?;
    let dynamic = views.materialized("g", &source, Policy::Disabled, &[])?;
    let row = trades::trade(42, 1);
    let bytes = data::encode(source.schema(), &[row])?;
    let result = source.publish(1, bytes.len(), || {
        std::thread::scope(|scope| {
            assert!(
                scope
                    .spawn(|| {
                        let _lock = source.state.lock().unwrap();
                        panic!("worker interrupted while encoding")
                    })
                    .join()
                    .is_err()
            );
        });
        Ok(bytes)
    });
    assert!(matches!(result, Err(Error::UnknownOutcome)));
    assert!(source.last_ingest_order().is_err());
    assert!(saved.read(&guard).is_err());
    assert!(saved.progress("g").is_err());
    assert!(saved.refresh("g", 0).is_err());
    assert!(dynamic.read(&guard).is_err());
    assert!(batches(&source, &guard, source.schema(), |_, _, _| Ok(())).is_err());
    assert!(preview(&source, &guard, source.schema()).is_err());
    Ok(())
}

#[test]
fn compacted_rows_cannot_supply_a_new_required_field() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let source = Local.create_file(&dir.path().join("old"), &profile()?)?;
    source.accept(Batch::durable(vec![trades::trade(42, 1)]))?;
    source.rewrite(&CompactionOptions::default(), false)?;
    let guard = source.snapshot()?;
    let mut next = profile()?;
    extend(&mut next, &["bool"]);
    next.schema.fields[2].nullable = false;
    let target = Local.create_file(&dir.path().join("new"), &next)?;
    assert!(matches!(
        preview(&source, &guard, target.schema()),
        Err(Error::ContractMismatch)
    ));
    assert!(transfer(&source, &guard, &target).is_err());
    assert_eq!(read(&source)?, [trades::trade(42, 1)]);
    Ok(())
}
