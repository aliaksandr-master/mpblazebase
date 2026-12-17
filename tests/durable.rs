mod aggregates;
mod common;
mod compaction;
mod compression;
mod evolution;
mod ingestion;
mod materialized;
mod mutations;
mod named;
mod parallel;
mod paths;
mod replacement;
mod routing;
mod sealing;
mod selective;

use common::{columns, options, trade};
use mpblaze_base::{
    Error, Result,
    accelerators::{
        BatchCursor, Capabilities, Capability, ColumnarReader, ColumnarWriter, Compression,
        FeatureRequirement, FileFactory, FileMode, IngestOrder, InsertOptions, LayoutHint,
        RetryPolicy, ScanHint, Values,
    },
    commit::SyncPolicy,
    concurrency::{Snapshot, Snapshots},
    engine::{Cell, Local, Partition, Row},
    mutation::Range,
    query::{Order, Query, Reader},
    storage::Access,
    views::Expr,
    write::{Batch, Durability, Ordering, Status, Writer},
};
use std::{fs, num::NonZeroUsize, time::Duration};

fn read(file: &Partition) -> Result<Vec<Row>> {
    let snap = file.snapshot()?;
    file.read(&snap, &Query::all(file.schema()))?.collect()
}

fn check_capabilities(file: &Partition) -> Result<()> {
    let supported = file.negotiate(&[
        Capability::ColumnarInsert,
        Capability::BatchScan,
        Capability::ForceSync,
    ])?;
    assert_eq!(
        supported,
        [
            Capability::AppendOnly,
            Capability::BatchScan,
            Capability::Uncompressed,
            Capability::PageOffsetIndex,
            Capability::SelectionVector,
            Capability::ConditionCache,
            Capability::TopN,
            Capability::ParallelScan,
            Capability::Prefetch,
            Capability::PointGet,
            Capability::MultiGet,
            Capability::ColumnarInsert,
            Capability::ForceSync,
            Capability::Presorted,
            Capability::OrderedAppend,
        ]
    );
    assert!(matches!(
        file.negotiate(&[Capability::ConditionalMutations]),
        Err(Error::Unsupported)
    ));
    Ok(())
}

#[test]
fn visibility_and_barriers() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("trades");
    let descriptor = options();
    let file = Local.create_file(&path, &descriptor)?;
    assert_eq!(file.schema().schema_hash.len(), 32);
    assert_eq!(file.schema().contract_hash.len(), 32);
    assert_eq!(file.file_profile()?.format_major, 2);
    check_capabilities(&file)?;
    assert_eq!(file.force_sync()?.durable_through, None);
    assert!(matches!(file.barrier(1), Err(Error::Conflict)));
    assert!(file.status(0).is_err());
    let empty = file.snapshot()?;
    let query = Query::all(file.schema());
    assert_eq!(empty.partition(), 7);
    assert_eq!(empty.generation(), 0);
    assert_eq!(empty.visible_through(), 0);
    assert!(
        file.scan_batches(&empty, &query, &[])?
            .next_batch()?
            .is_none()
    );
    let first = file.accept(Batch::durable(vec![trade(7, 100), trade(7, 105)]))?;
    assert_eq!(first, 1);
    let old = file.snapshot()?;
    assert_eq!(old.visible_through(), first);
    let mut ids = [9, 7];
    let last = file.insert_columns(
        Batch::durable(vec![columns(&ids, &[11, 0]), columns(&[3], &[-4])]),
        &InsertOptions::default(),
    )?;
    ids.fill(0);
    assert_eq!(last, 2);
    assert_eq!(file.snapshot()?.visible_through(), 2);
    assert!(matches!(file.status(first)?, Status::Durable(1)));
    assert!(!file.cancel(last)?);
    assert!(file.cancel(3).is_err());
    file.flush()?;
    file.sync_data()?;
    file.sync_all()?;
    let progress = file.barrier(first)?;
    assert_eq!(
        (
            progress.accepted,
            progress.durable_through,
            progress.committed,
            progress.durable
        ),
        (2, Some(2), 2, 2)
    );
    assert_eq!(file.force_sync()?.durable_through, Some(last));
    assert!(file.read(&empty, &query)?.next().is_none());
    assert_eq!(
        file.read(&old, &query)?.collect::<Result<Vec<_>>>()?,
        [trade(7, 100), trade(7, 105)]
    );
    let expected = vec![
        trade(3, -4),
        trade(7, 100),
        trade(7, 105),
        trade(7, 0),
        trade(9, 11),
    ];
    assert_eq!(read(&file)?, expected);
    file.shutdown()?;
    assert!(matches!(
        file.accept(Batch::durable(vec![trade(5, 2)])),
        Err(Error::StaleOwner)
    ));
    assert!(file.force_sync().is_err());
    drop(file);
    let reopened = Local.open_file(&path, &descriptor)?;
    assert_eq!(read(&reopened)?, expected);
    assert_eq!(reopened.accept(Batch::durable(vec![trade(9, 11)]))?, 3);
    assert_eq!(read(&reopened)?.len(), 6);
    assert_eq!(fs::read_dir(dir.path())?.count(), 1);
    Ok(())
}

#[test]
fn deterministic_history_and_lending_scan() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("seed-71"), &options())?;
    let mut seed = 71u64;
    let mut reference = std::collections::BTreeMap::<u64, Vec<i64>>::new();
    for batch in 0..5 {
        let input = (0..421)
            .map(|pos| {
                seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                let id = (seed >> 32) % 23;
                let price = batch * 421 + pos;
                reference.entry(id).or_default().push(price);
                trade(id, price)
            })
            .collect();
        file.accept(Batch::durable(input))?;
    }
    let guard = file.snapshot()?;
    let query = Query::all(file.schema());
    let mut cursor = file.cursor(
        &guard,
        &query,
        &[ScanHint::Prefetch {
            max_bytes: NonZeroUsize::MIN,
        }],
    )?;
    assert_eq!(cursor.diagnostics().len(), 1);
    assert!(cursor.diagnostics()[0].message.contains("ignored Prefetch"));
    std::thread::scope(|scope| {
        scope
            .spawn(|| file.accept(Batch::durable(vec![trade(1, 1111)])))
            .join()
            .unwrap()
    })?;
    let mut actual = Vec::new();
    for n in [1024, 1024, 57] {
        let chunk = cursor.next_batch()?.unwrap();
        assert_eq!(chunk.data.rows, n);
        assert!(chunk.selection.is_none());
        let (Values::U64(ids), Values::I64(prices)) =
            (&chunk.data.columns[0].values, &chunk.data.columns[1].values)
        else {
            panic!("wrong column types")
        };
        actual.extend(
            ids.iter()
                .zip(*prices)
                .map(|(&id, &price)| trade(id, price)),
        );
    }
    assert!(cursor.next_batch()?.is_none());
    let expected: Vec<_> = reference
        .into_iter()
        .flat_map(|(id, prices)| prices.into_iter().map(move |p| trade(id, p)))
        .collect();
    assert_eq!(actual, expected);
    assert_eq!(
        file.read(&guard, &query)?.collect::<Result<Vec<_>>>()?,
        expected
    );
    assert_eq!(read(&file)?.len(), 2106);
    Ok(())
}

#[test]
fn reject_before_side_effects() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("rejected");
    for i in 0..14 {
        let mut bad = options();
        match i {
            0 => bad.mode = FileMode::Versioned,
            1 => bad.compression = Compression::SchemaCodecs,
            2 => bad.sync = SyncPolicy::Explicit,
            3 => bad.storage.access = Access::Direct,
            4 => bad.storage.name = "network".into(),
            5 => bad.storage.read_only = true,
            6 => bad.profile.format_major = 1,
            7 => bad.profile.format_minor = 1,
            8 => bad
                .profile
                .required_readers
                .push(FeatureRequirement { id: 99, version: 1 }),
            9 => bad
                .profile
                .required_writers
                .push(FeatureRequirement { id: 99, version: 1 }),
            10 => bad.schema.version = 0,
            11 => bad.schema.fields[1].id = 1,
            12 => bad.schema.fields[0].nullable = true,
            _ => bad.schema.schema_hash = vec![42; 32],
        }
        let result = Local.create_file(&path, &bad);
        if i < 10 {
            assert!(matches!(result, Err(Error::Unsupported)));
        } else {
            assert!(result.is_err());
        }
        assert!(!path.exists());
    }
    Ok(())
}

#[test]
fn invalid_input_leaves_the_previous_root_unchanged() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("batch");
    let file = Local.create_file(&path, &options())?;
    file.accept(Batch::durable(vec![trade(7, 1)]))?;
    let before = fs::read(&path)?;
    assert!(Local.create_file(&path, &options()).is_err());
    assert!(matches!(
        Local.open_file(&path, &options()),
        Err(Error::Conflict)
    ));
    let invalid = vec![trade(7, 2), vec![Cell::U64(7), Cell::U64(5)]];
    assert!(matches!(
        file.accept(Batch::durable(invalid)),
        Err(Error::ContractMismatch)
    ));
    assert!(file.accept(Batch::durable(vec![])).is_err());
    let insert = InsertOptions::default();
    assert!(
        file.insert_columns(
            Batch::durable(vec![columns(&[7], &[1]), columns(&[2, 3], &[4])]),
            &insert
        )
        .is_err()
    );
    for i in 0..3 {
        let mut batch = Batch::durable(vec![trade(1, 1)]);
        match i {
            0 => batch.durability = Durability::Buffered,
            1 => batch.ordering = Ordering::Unordered,
            _ => batch.retry_id = Some([0; 16]),
        }
        assert!(matches!(file.accept(batch), Err(Error::Unsupported)));
    }
    for i in 0..4 {
        let mut settings = InsertOptions::default();
        match i {
            0 => {
                settings.order = IngestOrder::OrderedAppend;
                settings
                    .layout
                    .push(LayoutHint::SparseSerialization { field: 1 });
            }
            1 => settings.layout.push(LayoutHint::LightweightProjection {
                name: "alternate".into(),
                order: vec![],
            }),
            2 => {
                settings.retry = RetryPolicy::Deduplicate {
                    retention: Duration::ZERO,
                }
            }
            _ => {
                settings.reorder = Some(mpblaze_base::accelerators::ReorderWindow {
                    max_rows: NonZeroUsize::MIN,
                    max_bytes: NonZeroUsize::MIN,
                    delay_limit: Duration::ZERO,
                });
            }
        }
        assert!(matches!(
            file.insert_columns(Batch::durable(vec![columns(&[1], &[1])]), &settings),
            Err(Error::Unsupported)
        ));
    }
    assert_eq!(file.snapshot()?.generation(), 1);
    drop(file);
    for i in 0..6 {
        let mut other = options();
        match i {
            0 => other.table_id[0] = 1,
            1 => other.partition = 8,
            2 => other.schema.fields[1].data_type.name = "u64".into(),
            3 => other.schema.key_fields = vec![2],
            4 => other.schema.contract_hash = vec![0],
            _ => other.schema.sort_key.clear(),
        }
        assert!(matches!(
            Local.open_file(&path, &other),
            Err(Error::ContractMismatch)
        ));
    }
    assert_eq!(before, fs::read(&path)?);
    Ok(())
}

#[test]
fn foreign_guards_and_unavailable_queries() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let first = Local.create_file(&dir.path().join("a"), &options())?;
    let other = Local.create_file(&dir.path().join("b"), &options())?;
    let guard = first.snapshot()?;
    let query = Query::all(first.schema());
    assert!(matches!(
        other.read(&guard, &query),
        Err(Error::InvalidSnapshot)
    ));
    assert!(matches!(
        other.get(&guard, &vec![]),
        Err(Error::InvalidSnapshot)
    ));
    assert!(matches!(
        first.get(&guard, &vec![]),
        Err(Error::ContractMismatch)
    ));
    for i in 0..5 {
        let mut q = Query::all(first.schema());
        match i {
            0 => {
                q.range = Some(Range {
                    start: vec![],
                    end: vec![],
                });
            }
            1 => q.projection.clear(),
            2 => q.order = Order::By(vec![]),
            3 => q.filter = Some(Expr::Parameter("n".into())),
            _ => q.projection = vec![2, 2],
        }
        let error = first.read(&guard, &q).unwrap_err();
        if matches!(i, 2 | 3) {
            assert!(matches!(error, Error::Unsupported));
        } else {
            assert!(matches!(error, Error::ContractMismatch));
        }
    }
    Ok(())
}

#[test]
fn golden_append_reopen_and_corruption() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("golden");
    let fixture = include_bytes!("../clients/conformance/raw-v2.golden");
    fs::write(&path, fixture)?;
    let mut opts = options();
    opts.storage.access = Access::Auto;
    let file = Local.open_file(&path, &opts)?;
    assert!(mpblaze_base::engine::Inspector::open(&path).is_err());
    assert_eq!(
        read(&file)?,
        [trade(3, 92), trade(7, 100), trade(7, 105), trade(9, 111)]
    );
    let t = file.accept(Batch::durable(vec![trade(u64::MAX, i64::MIN)]))?;
    assert_eq!(file.barrier(t)?.durable, 3);
    drop(file);
    opts.storage.read_only = true;
    let file = Local.open_file(&path, &opts)?;
    assert_eq!(read(&file)?.last(), Some(&trade(u64::MAX, i64::MIN)));
    assert!(matches!(file.status(t), Err(Error::Unsupported)));
    assert!(matches!(file.cancel(t), Err(Error::Unsupported)));
    assert!(file.negotiate(&[Capability::ForceSync]).is_err());
    assert!(matches!(
        file.accept(Batch::durable(vec![trade(7, 1)])),
        Err(Error::Unsupported)
    ));
    assert!(file.sync_all().is_err());
    assert!(file.sync_data().is_err());
    drop(file);
    let mut corrupt = fs::read(&path)?;
    corrupt[fixture.len() - 33] ^= 1;
    fs::write(&path, corrupt)?;
    let damaged = Local.open_file(&path, &opts)?;
    assert!(matches!(read(&damaged), Err(Error::Corrupt)));
    Ok(())
}

#[test]
fn open_and_inspect_skip_the_body_but_check_and_scans_verify_it() -> Result<()> {
    use mpblaze_base::{
        engine::Inspector,
        maintenance::{Command, CommandControl, Mode},
    };
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("damaged");
    let mut opts = options();
    let file = Local.create_file(&path, &opts)?;
    file.accept(Batch::durable(vec![trade(7, 42)]))?;
    drop(file);
    let mut bytes = fs::read(&path)?;
    let position = bytes.len() - 33;
    bytes[position] ^= 0x80;
    fs::write(&path, &bytes)?;
    for read_only in [true, false] {
        opts.storage.read_only = read_only;
        let opened = Local.open_file(&path, &opts)?;
        assert_eq!(opened.snapshot()?.generation(), 1);
        assert!(matches!(read(&opened), Err(Error::Corrupt)));
        assert!(matches!(
            opened.scan_batches(&opened.snapshot()?, &Query::all(opened.schema()), &[]),
            Err(Error::Corrupt)
        ));
    }
    let tool = Inspector::open(&path)?;
    tool.execute(Command::Inspect, Mode::ReadOnly, false)?;
    assert!(matches!(
        tool.execute(Command::Check, Mode::ReadOnly, false),
        Err(Error::Corrupt)
    ));
    assert_eq!(fs::read(&path)?, bytes);
    Ok(())
}

#[test]
fn precision_and_nulls_survive_reopen() -> Result<()> {
    use mpblaze_base::accelerators::{Column, ColumnarBatch};
    use mpblaze_base::maintenance::{Command, CommandControl, Mode};
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("decimal");
    let mut opts = options();
    let price = &mut opts.schema.fields[1];
    price.nullable = true;
    price.data_type.name = "decimal".into();
    price.data_type.parameters = vec!["4".into()];
    opts.profile.optional.push(FeatureRequirement {
        id: 123,
        version: 4,
    });
    let file = Local.create_file(&path, &opts)?;
    let id = 9_007_199_254_740_993;
    let ids = [id, id, id];
    let batch = ColumnarBatch {
        rows: 3,
        columns: vec![
            Column {
                field: 2,
                validity: Some(&[5]),
                values: Values::I128(&[123_400, 777, 0]),
            },
            Column {
                field: 1,
                validity: None,
                values: Values::U64(&ids),
            },
        ],
    };
    file.insert_columns(Batch::durable(vec![batch]), &InsertOptions::default())?;
    drop(file);
    let info = mpblaze_base::engine::Inspector::open(&path)?.execute(
        Command::Check,
        Mode::ReadOnly,
        false,
    )?;
    assert!(info.iter().any(|d| d.message == "ignored id=123 version=4"));
    let file = Local.open_file(&path, &opts)?;
    let rows = read(&file)?;
    assert_eq!(
        rows,
        [Cell::I128(123_400), Cell::Null, Cell::I128(0)].map(|v| vec![Cell::U64(id), v])
    );
    let guard = file.snapshot()?;
    let mut cursor = file.scan_batches(&guard, &Query::all(file.schema()), &[])?;
    let chunk = cursor.next_batch()?.unwrap();
    assert_eq!(chunk.data.columns[1].validity, Some(&[5u8][..]));
    drop(cursor);
    drop(file);
    opts.schema.fields[1].data_type.parameters[0] = "5".into();
    assert!(matches!(
        Local.open_file(&path, &opts),
        Err(Error::ContractMismatch)
    ));
    Ok(())
}

#[test]
#[cfg(unix)]
fn aliases_and_missing_paths() -> Result<()> {
    use std::os::unix::fs::symlink;
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("partition");
    let alias = temp.path().join("link");
    let other = temp.path().join("other");
    let opts = options();
    assert!(
        matches!(Local.open_file(&path,&opts),Err(Error::Io(e)) if e.kind()==std::io::ErrorKind::NotFound)
    );
    assert!(Local.create_file(&path.join("missing"), &opts).is_err());
    let file = Local.create_file(&path, &opts)?;
    let bytes = fs::read(&path)?;
    fs::hard_link(&path, &other)?;
    symlink(&path, &alias)?;
    assert!(matches!(
        Local.open_file(&other, &opts),
        Err(Error::Conflict)
    ));
    drop(file);
    Local.open_file(&other, &opts)?;
    assert!(Local.open_file(&alias, &opts).is_err());
    assert!(Local.create_file(&alias, &opts).is_err());
    assert!(
        Local
            .open_file(&temp.path().join("partition/."), &opts)
            .is_err()
    );
    assert_eq!(fs::read(&path)?, bytes);
    Ok(())
}

#[test]
fn shared_handle_orders_concurrent_batches_as_atomic_pairs() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("concurrent");
    let file = Local.create_file(&path, &options())?;
    let mut tickets = std::thread::scope(|scope| {
        let file = &file;
        let jobs: Vec<_> = (0..8)
            .map(|p| {
                scope.spawn(move || {
                    let t = file.accept(Batch::durable(vec![trade(7, p), trade(7, -p)]))?;
                    assert!(file.force_sync()?.durable_through >= Some(t));
                    Ok((t, p))
                })
            })
            .collect();
        jobs.into_iter()
            .map(|job| job.join().unwrap())
            .collect::<Result<Vec<_>>>()
    })?;
    tickets.sort_unstable();
    assert_eq!(
        tickets.iter().map(|p| p.0).collect::<Vec<_>>(),
        (1..=8).collect::<Vec<_>>()
    );
    let expected = tickets
        .into_iter()
        .flat_map(|(_, p)| [trade(7, p), trade(7, -p)])
        .collect::<Vec<_>>();
    drop(file);
    assert_eq!(read(&Local.open_file(&path, &options())?)?, expected);
    Ok(())
}

#[test]
fn old_experimental_files_are_rejected_without_writes() -> Result<()> {
    use mpblaze_base::engine::Inspector;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("old");
    let bytes = include_bytes!("../clients/conformance/raw-v1.golden");
    fs::write(&path, bytes)?;
    let mut opts = options();
    for mode in [false, true] {
        opts.storage.read_only = mode;
        assert!(matches!(
            Local.open_file(&path, &opts),
            Err(Error::Unsupported)
        ));
    }
    assert!(matches!(Inspector::open(&path), Err(Error::Unsupported)));
    assert_eq!(fs::read(path)?, bytes);
    Ok(())
}

#[test]
fn compact_roots_cannot_hide_false_row_counts_from_check_or_scan() -> Result<()> {
    use mpblaze_base::{
        engine::Inspector,
        maintenance::{Command, CommandControl, Mode},
    };
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("inconsistent");
    let fixture = include_bytes!("../clients/conformance/raw-v2.golden");
    for count in [3_u64, 5, 1_000_001] {
        let mut bytes = fixture.to_vec();
        bytes[88..96].copy_from_slice(&count.to_le_bytes());
        let hash = blake3::hash(&bytes[..104]);
        bytes[104..136].copy_from_slice(hash.as_bytes());
        fs::write(&path, &bytes)?;
        let mut opts = options();
        opts.storage.read_only = true;
        let result = Local.open_file(&path, &opts);
        if count > 1_000_000 {
            assert!(matches!(result, Err(Error::Corrupt)));
        } else {
            assert!(matches!(read(&result?), Err(Error::Corrupt)));
        }
        let tool = Inspector::open(&path)?;
        assert!(matches!(
            tool.execute(Command::Check, Mode::ReadOnly, false),
            Err(Error::Corrupt)
        ));
        assert_eq!(fs::read(&path)?, bytes);
    }
    Ok(())
}

#[test]
fn null_budget_is_fragment_invariant() -> Result<()> {
    use mpblaze_base::accelerators::{Column, ColumnarBatch};
    let dir = tempfile::tempdir()?;
    let mut opt = options();
    opt.schema.key_fields.clear();
    opt.schema.sort_key.clear();
    opt.schema.fields.truncate(1);
    opt.schema.fields[0].nullable = true;
    opt.schema.fields[0].data_type.name = "binary".into();
    let data = vec![17; 1 << 26];
    let write = |name: &str, offsets: &[u64], fragments: usize| {
        let path = dir.path().join(name);
        let file = Local.create_file(&path, &opt)?;
        let parts = (0..fragments)
            .map(|_| ColumnarBatch {
                rows: 2 / fragments,
                columns: vec![Column {
                    field: 1,
                    values: Values::Binary {
                        offsets,
                        data: &data[..data.len() / fragments],
                    },
                    validity: Some(&[0]),
                }],
            })
            .collect();
        file.insert_columns(Batch::durable(parts), &InsertOptions::default())?;
        assert_eq!(read(&file)?, vec![vec![Cell::Null]; 2]);
        Ok::<_, Error>(fs::read(path)?)
    };
    assert_eq!(
        write("one", &[0, 1 << 25, 1 << 26], 1)?,
        write("two", &[0, 1 << 25], 2)?
    );
    Ok(())
}

#[test]
fn stream_proof_is_local_and_precedes_any_sort() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("ordered"), &options())?;
    let other = Local.create_file(&dir.path().join("other"), &options())?;
    let query = Query::all(file.schema());
    let empty = file.snapshot()?;
    let mut cursor = file.stream_batches(&empty, &query)?;
    assert!(cursor.next_batch()?.is_none());
    assert!(cursor.next_batch()?.is_none());
    assert!(matches!(
        other.prepare_ordered(&empty),
        Err(Error::InvalidSnapshot)
    ));
    assert!(matches!(
        other.stream_batches(&empty, &query),
        Err(Error::InvalidSnapshot)
    ));
    file.accept(Batch::durable(vec![trade(2, 10)]))?;
    let old = file.snapshot()?;
    assert!(matches!(
        file.stream_batches(&old, &query),
        Err(Error::Unsupported)
    ));
    file.prepare_ordered(&old)?;
    file.prepare_ordered(&old)?;
    let mut limited = Query::all(file.schema());
    limited.limit = Some(1);
    assert!(matches!(
        file.stream_batches(&old, &limited),
        Err(Error::Unsupported)
    ));
    file.accept(Batch::durable(vec![trade(1, 20)]))?;
    let current = file.snapshot()?;
    assert_eq!(file.read(&current, &query)?.next().unwrap()?, trade(1, 20));
    assert!(matches!(
        file.prepare_ordered(&current),
        Err(Error::ContractMismatch)
    ));
    assert!(matches!(
        file.stream_batches(&current, &query),
        Err(Error::Unsupported)
    ));
    let mut stream = file.stream_batches(&old, &query)?;
    assert!(matches!(
        stream.next_batch()?.unwrap().data.columns[0].values,
        Values::U64([2])
    ));
    assert!(stream.next_batch()?.is_none());
    Ok(())
}

#[test]
fn stream_reports_late_damage_and_never_resumes() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("late");
    let file = Local.create_file(&path, &options())?;
    for id in 1..=3 {
        file.accept(Batch::durable(vec![trade(id, 100)]))?;
    }
    let guard = file.snapshot()?;
    let query = Query::all(file.schema());
    assert_eq!(file.read(&guard, &query)?.len(), 3);
    let mut stream = file.stream_batches(&guard, &query)?;
    let mut bytes = fs::read(&path)?;
    *bytes.last_mut().unwrap() ^= 1;
    fs::write(&path, bytes)?;
    assert!(matches!(
        file.scan_batches(&guard, &query, &[]),
        Err(Error::Corrupt)
    ));
    for _ in 0..2 {
        assert_eq!(stream.next_batch()?.unwrap().data.rows, 1);
    }
    for _ in 0..2 {
        assert!(matches!(stream.next_batch(), Err(Error::Corrupt)));
    }
    Ok(())
}

#[test]
fn stream_rebases_variable_data_across_masks_and_ties() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut o = options();
    o.schema.key_fields.clear();
    o.schema.fields[0].nullable = true;
    o.schema.fields[0].data_type.name = "utf8".into();
    o.schema.fields[1].data_type.name = "binary".into();
    let mut key = o.schema.sort_key[0].clone();
    key.field = 2;
    o.schema.sort_key.push(key);
    let file = Local.create_file(&dir.path().join("variable"), &o)?;
    let row = |v| vec![Cell::Utf8("é".into()), Cell::Binary(vec![v])];
    let mut rows = vec![row(2); 1027];
    rows[0][0] = Cell::Null;
    file.accept(Batch::durable(rows))?;
    file.accept(Batch::durable(vec![row(2), row(3)]))?;
    let g = file.snapshot()?;
    file.prepare_ordered(&g)?;
    let mut stream = file.stream_batches(&g, &Query::all(file.schema()))?;
    let first = stream.next_batch()?.unwrap().data;
    assert_eq!(first.rows, 1024);
    assert_eq!(first.columns[0].validity.unwrap()[0], 254);
    let second = stream.next_batch()?.unwrap().data;
    assert_eq!(second.columns[0].validity, Some(&[7][..]));
    assert!(matches!(
        second.columns[0].values,
        Values::Utf8 {
            offsets: [0, 2, 4, 6],
            data: "ééé"
        }
    ));
    assert!(matches!(
        second.columns[1].values,
        Values::Binary {
            offsets: [0, 1, 2, 3],
            data: [2, 2, 2]
        }
    ));
    assert_eq!(stream.next_batch()?.unwrap().data.rows, 2);
    assert!(stream.next_batch()?.is_none());
    file.accept(Batch::durable(vec![row(4), row(1)]))?;
    assert!(matches!(
        file.prepare_ordered(&file.snapshot()?),
        Err(Error::ContractMismatch)
    ));
    Ok(())
}

#[test]
fn stream_lends_fixed_pages_and_checks_batch_edges() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut o = options();
    o.schema.fields[1].data_type.name = "bool".into();
    let file = Local.create_file(&dir.path().join("aligned"), &o)?;
    let mut rows: Vec<_> = (0..2048)
        .map(|id| vec![Cell::U64(id), Cell::Bool(id % 2 == 0)])
        .collect();
    file.accept(Batch::durable(rows.clone()))?;
    let g = file.snapshot()?;
    file.prepare_ordered(&g)?;
    let mut stream = file.stream_batches(&g, &Query::all(file.schema()))?;
    for start in [0, 1024] {
        let b = stream.next_batch()?.unwrap();
        let Values::U64(v) = &b.data.columns[0].values else {
            panic!()
        };
        assert_eq!((v[0], v[1023]), (start, start + 1023));
        assert!(matches!(
            b.data.columns[1].values,
            Values::Bool([true, false, ..])
        ));
    }
    for row in &mut rows {
        if let Cell::U64(id) = &mut row[0] {
            *id += 2048;
        }
    }
    rows.swap(1023, 1024);
    file.accept(Batch::durable(rows))?;
    assert!(matches!(
        file.prepare_ordered(&file.snapshot()?),
        Err(Error::ContractMismatch)
    ));
    Ok(())
}

#[test]
fn stream_rejects_impossible_remaining_rows_before_lending() -> Result<()> {
    let dir = tempfile::tempdir()?;
    for (n, false_rows) in [(3u64, 3u64), (2, 500_002)] {
        let path = dir.path().join(n.to_string());
        let mut opt = options();
        opt.schema.sort_key.clear();
        let file = Local.create_file(&path, &opt)?;
        for i in 0..n {
            let count = if n == 3 && i == 0 { 2 } else { 1 };
            file.accept(Batch::durable(vec![trade(i, 100); count]))?;
        }
        drop(file);
        let mut bytes = fs::read(&path)?;
        let slot = if n == 3 { 16384 } else { 0 };
        let root = &mut bytes[slot..slot + 136];
        root[88..96].copy_from_slice(&false_rows.to_le_bytes());
        let digest = blake3::hash(&root[..104]);
        root[104..].copy_from_slice(digest.as_bytes());
        fs::write(&path, bytes)?;
        opt.storage.read_only = true;
        let file = Local.open_file(&path, &opt)?;
        let guard = file.snapshot()?;
        let mut stream = file.stream_batches(&guard, &Query::all(file.schema()))?;
        assert!(matches!(stream.next_batch(), Err(Error::Corrupt)));
        assert!(matches!(stream.next_batch(), Err(Error::Corrupt)));
    }
    Ok(())
}
