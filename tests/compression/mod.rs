use super::{columns, options, read, trade};
use mpblaze_base::{
    Error, Result,
    accelerators::{
        BatchCursor, Capabilities, Capability, Column, ColumnarWriter, FileFactory, FileOptions,
        IndexedReader, IngestOrder, InsertOptions, LayoutHint, Values,
    },
    concurrency::{Snapshot, Snapshots},
    engine::{Cell, Inspector, Local},
    maintenance::{Command, CommandControl, Mode},
    mutation::Range,
    query::{Query, Reader},
    write::{Batch, Writer},
};
use std::{fs, os::unix::fs::FileExt, path::Path};

fn compressed() -> Result<FileOptions> {
    let mut opts = options();
    opts.schema.fields[0].codecs = vec!["lz4".into(), "delta-lz4".into()];
    opts.schema.fields[1].codecs = vec!["sparse".into()];
    opts.schema.fields[1].nullable = true;
    opts.enable_page_codecs()?;
    Ok(opts)
}

fn layout(rows: usize, bytes: usize) -> InsertOptions {
    InsertOptions {
        layout: vec![LayoutHint::AdaptiveGranularity {
            max_rows: rows.try_into().unwrap(),
            target_bytes: bytes.try_into().unwrap(),
        }],
        ..InsertOptions::default()
    }
}

fn write_groups(
    path: &Path,
    opts: &FileOptions,
) -> Result<(Vec<u64>, Vec<mpblaze_base::engine::Row>)> {
    let file = Local.create_file(path, opts)?;
    file.negotiate(&[
        Capability::AdaptiveCodec,
        Capability::SparseSerialization,
        Capability::AdaptiveGranularity,
    ])?;
    let mut ids: Vec<u64> = (0..135).collect();
    ids[67] = 66;
    let mut prices = [0; 135];
    prices[1] = 7;
    prices[67] = -1;
    let mut validity = [255; 17];
    validity[8] &= !2;
    let mut batch = columns(&ids, &prices);
    batch.columns[1].validity = Some(&validity);
    assert_eq!(
        file.insert_columns(Batch::durable(vec![batch]), &layout(67, 2048))?,
        1
    );
    let mut expected = ids
        .iter()
        .zip(prices)
        .map(|(&id, price)| trade(id, price))
        .collect::<Vec<_>>();
    expected[65][1] = Cell::Null;
    let guard = file.snapshot()?;
    assert_eq!(read(&file)?, expected);
    file.accept(Batch::durable(vec![trade(135, 17)]))?;
    assert_eq!(guard.generation(), 1);
    assert_eq!(file.indexes(&guard)?.pages.len(), 6);
    drop(guard);
    drop(file);
    let inspect = Inspector::open(path)?;
    let check = inspect.execute(Command::Check, Mode::ReadOnly, false)?;
    let stats = &check
        .iter()
        .find(|d| d.component == "pages")
        .unwrap()
        .message;
    for part in [
        "groups=4 ",
        "min_rows=1 max_rows=67",
        "delta-lz4=2",
        "sparse=3",
        "raw=3 ",
    ] {
        assert!(stats.contains(part), "{stats}");
    }
    Ok((ids, expected))
}

#[test]
fn guarded_groups_keep_frame_versions_across_append_reopen_and_media_damage() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("day");
    let opts = compressed()?;
    let (mut ids, mut expected) = write_groups(&path, &opts)?;
    let file = Local.open_file(&path, &opts)?;
    let mut ordered = layout(2, 512);
    ordered.order = IngestOrder::OrderedAppend;
    let submit = |id| file.insert_columns(Batch::durable(vec![columns(&[id], &[5])]), &ordered);
    assert!(matches!(submit(135), Err(Error::ContractMismatch)));
    assert_eq!(submit(136)?, 3);
    expected.extend([trade(135, 17), trade(136, 5)]);
    let guard = file.snapshot()?;
    let key = |id: u64| id.to_le_bytes().to_vec();
    let pages = file.indexes(&guard)?.pages;
    assert_eq!(pages.len(), 10);
    assert_eq!(
        pages
            .iter()
            .step_by(2)
            .map(|p| p.first_row)
            .collect::<Vec<_>>(),
        [0, 67, 134, 135, 136]
    );
    assert!(matches!(file.get(&guard, &key(66)), Err(Error::Conflict)));
    for id in [0, 1, 65, 68, 133, 134, 135, 136] {
        let v = file.get(&guard, &key(id))?.unwrap();
        assert_eq!(v.row, expected[usize::try_from(id).unwrap()]);
        assert_eq!(
            v.version.op_index,
            if id < 135 {
                u32::try_from(id).unwrap()
            } else {
                0
            }
        );
        assert_eq!(v.version.commit_seq, id.saturating_sub(134) + 1);
    }
    file.prepare_ordered(&guard)?;
    let mut stream = file.stream_batches(&guard, &Query::all(file.schema()))?;
    let mut seen = Vec::new();
    while let Some(part) = stream.next_batch()? {
        let Values::U64(values) = part.data.columns[0].values else {
            panic!()
        };
        seen.extend_from_slice(values);
    }
    ids.extend([135, 136]);
    assert_eq!(ids, seen);
    assert_eq!(read(&file)?, expected);
    let mut q = Query::all(file.schema());
    q.range = Some(Range {
        start: key(66),
        end: key(69),
    });
    let indexed = file.read(&guard, &q)?.collect::<Result<Vec<_>>>()?;
    assert_eq!(pages[0].block.checksum.len(), 70);
    assert!(
        file.cursor(&guard, &q, &[])?.diagnostics()[0]
            .message
            .contains("candidate_groups=2 ")
    );
    q.index = Some("full".into());
    assert_eq!(indexed, file.read(&guard, &q)?.collect::<Result<Vec<_>>>()?);
    assert_eq!(indexed, expected[66..69]);
    // Simulate post-validation damage without asking the owner to rewrite a page.
    let offset = pages[1].block.offset;
    let fd = fs::OpenOptions::new().read(true).write(true).open(&path)?;
    let mut b = [0];
    fd.read_exact_at(&mut b, offset)?;
    fd.write_all_at(&[b[0] ^ 1], offset)?;
    assert!(file.get(&guard, &key(68))?.is_some());
    assert!(matches!(file.get(&guard, &key(65)), Err(Error::Corrupt)));
    drop(stream);
    drop(guard);
    drop(file);
    let inspect = Inspector::open(&path)?;
    inspect.execute(Command::Inspect, Mode::ReadOnly, false)?;
    assert!(matches!(
        inspect.execute(Command::Check, Mode::ReadOnly, false),
        Err(Error::Corrupt)
    ));
    Ok(())
}

#[test]
fn variable_offsets_nulls_oversized_value_and_fragments() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("mixed");
    let mut opts = compressed()?;
    let mut text = opts.schema.fields[1].clone();
    text.id = 3;
    text.name = "label".into();
    text.data_type.name = "utf8".into();
    text.codecs.clear();
    opts.schema.fields.push(text);
    let file = Local.create_file(&path, &opts)?;
    let big = "x".repeat(8192);
    let mut a = columns(&[1, 2], &[10, 20]);
    a.columns.push(Column {
        field: 3,
        validity: Some(&[1]),
        values: Values::Utf8 {
            offsets: &[0, 2, 3],
            data: "éx",
        },
    });
    let mut b = columns(&[3, 4], &[30, 40]);
    b.columns.push(Column {
        field: 3,
        validity: None,
        values: Values::Utf8 {
            offsets: &[0, 8192, 8192],
            data: &big,
        },
    });
    file.insert_columns(Batch::durable(vec![a, b]), &layout(100, 100))?;
    drop(file);
    let file = Local.open_file(&path, &opts)?;
    let guard = file.snapshot()?;
    let pages = file.indexes(&guard)?.pages;
    assert_eq!(
        pages
            .iter()
            .step_by(3)
            .map(|p| p.rows.get())
            .collect::<Vec<_>>(),
        [2, 1, 1]
    );
    let rows = read(&file)?;
    let values = [
        Cell::Utf8("é".into()),
        Cell::Null,
        Cell::Utf8(big),
        Cell::Utf8(String::new()),
    ];
    for (i, value) in (1u64..).zip(values) {
        let row = file.get(&guard, &i.to_le_bytes().to_vec())?.unwrap().row;
        assert_eq!(row[2], value);
        assert_eq!(rows[usize::try_from(i - 1).unwrap()], row);
    }
    Ok(())
}

#[test]
fn refused_layout_never_publishes_or_changes_the_file() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("empty");
    let opts = compressed()?;
    let file = Local.create_file(&path, &opts)?;
    let original = fs::read(&path)?;
    let mut settings = layout(8, 100);
    settings.layout.push(LayoutHint::AdaptiveCodec {
        field: 2,
        candidates: vec!["lz4".into()],
    });
    let batch = Batch::durable(vec![columns(&[1], &[7])]);
    assert!(matches!(
        file.insert_columns(batch, &settings),
        Err(Error::Unsupported)
    ));
    assert_eq!(file.snapshot()?.generation(), 0);
    assert_eq!(fs::read(&path)?, original);
    drop(file);
    let inspect = Inspector::open(&path)?;
    let report = inspect.execute(Command::Check, Mode::ReadOnly, false)?;
    assert!(report.iter().any(|d| d.component == "pages"
        && d.message.contains("groups=0 ")
        && d.message.contains("ratio=1.000")));
    Ok(())
}

#[test]
fn every_short_group_size_matches_the_uncompressed_reference() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let opts = compressed()?;
    let file = Local.create_file(&dir.path().join("groups"), &opts)?;
    let mut reference = Vec::new();
    for size in 1usize..=17 {
        let first = u64::try_from(reference.len()).unwrap();
        let ids: Vec<_> = (first..first + 35).collect();
        let prices: Vec<_> = (0..35).map(|i| if i % 3 == 0 { 0 } else { i }).collect();
        let mut settings = layout(35, 16 * size + 2 * size.div_ceil(8));
        settings.layout.push(LayoutHint::AdaptiveCodec {
            field: 1,
            candidates: vec!["delta-lz4".into()],
        });
        settings
            .layout
            .push(LayoutHint::SparseSerialization { field: 2 });
        let mut batch = columns(&ids, &prices);
        batch.columns[1].validity = Some(&[0xAA, 0x55, 0, 255, 1]);
        file.insert_columns(Batch::durable(vec![batch]), &settings)?;
        for (i, (id, price)) in ids.into_iter().zip(prices).enumerate() {
            let mut row = trade(id, price);
            if [0xAA, 0x55, 0, 255, 1][i / 8] & (1 << (i % 8)) == 0 {
                row[1] = Cell::Null;
            }
            reference.push(row);
        }
        let guard = file.snapshot()?;
        let pages = file.indexes(&guard)?.pages;
        let last = pages
            .iter()
            .filter(|p| p.run == guard.generation() && p.field == 1);
        assert_eq!(
            last.map(|p| p.rows.get() as usize).collect::<Vec<_>>(),
            (0..35)
                .step_by(size)
                .map(|n| size.min(35 - n))
                .collect::<Vec<_>>()
        );
    }
    assert_eq!(read(&file)?, reference);
    Ok(())
}
