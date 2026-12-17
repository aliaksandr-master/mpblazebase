use super::*;
use crate::{
    accelerators::{FileFactory, FileOptions, IndexedReader},
    concurrency::Snapshots,
    engine::{Cell, CompactionOptions, Local, Row, data, tests::trades},
    schema::Field,
    write::{Batch, Writer},
};
use std::{
    io::{Seek, SeekFrom, Write},
    num::{NonZeroU32, NonZeroUsize},
};

fn budget(bytes: usize, milli: u32) -> RewriteBudget {
    RewriteBudget {
        max_output_bytes: NonZeroUsize::new(bytes).unwrap(),
        max_amplification_milli: NonZeroU32::new(milli).unwrap(),
    }
}

fn vertical(width: usize) -> CompactionStrategy {
    CompactionStrategy::Vertical {
        fields_per_pass: NonZeroUsize::new(width).unwrap(),
    }
}

fn refused<T>(result: &Result<T>) {
    assert!(matches!(result, Err(Error::Backpressure)));
}

#[test]
fn limits_compare_cross_products_without_rounding_or_overflow() -> Result<()> {
    let both = budget(150, 1500);
    check_budget(100, 150, &both)?;
    refused(&check_budget(101, 151, &both));
    refused(&check_budget(100, 151, &budget(151, 1500)));
    refused(&check_budget(3, 4, &budget(4, 1333)));
    check_budget(0, 0, &both)?;
    refused(&check_budget(0, 1, &both));
    check_budget(u64::MAX, usize::MAX as u64, &budget(usize::MAX, u32::MAX))?;
    refused(&check_budget(u64::MAX, u64::MAX, &budget(usize::MAX, 999)));
    Ok(())
}

#[test]
fn wide_nullable_duplicates_match_the_single_batch_codec() -> Result<()> {
    let mut options = trades::options();
    for id in 3..=21 {
        let mut field = options.schema.fields[1].clone();
        field.id = id;
        field.name = format!("label_{id}");
        field.data_type.name = "utf8".into();
        field.nullable = true;
        options.schema.fields.push(field);
    }
    options.enable_compaction()?;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("wide");
    let file = Local.create_file(&path, &options)?;
    let mut rows = Vec::new();
    let mut variable = 0;
    for i in 0..12 {
        let mut row = trades::trade(2, i);
        for id in 3..=21 {
            row.push(if (id + i) % 3 == 0 {
                Cell::Null
            } else {
                let text = format!("value-{id}-{i}");
                variable += text.len() as u64;
                Cell::Utf8(text)
            });
        }
        rows.push(row);
    }
    for group in rows.chunks(4) {
        file.accept(Batch::durable(group.to_vec()))?;
    }
    let guard = file.snapshot()?;
    let pack = |strategy, cap: &RewriteBudget| build(&file, &guard, strategy, cap);
    let generous = budget(usize::MAX, u32::MAX);
    let output = pack(CompactionStrategy::Automatic, &generous)?;
    assert_eq!(output.rows, 12);
    assert_eq!(output.delta_groups, 0);
    assert_eq!(
        output.live_bytes,
        2 * (2 + 12 * 8) + 19 * (2 + 13 * 8) + variable
    );
    assert_eq!(
        output.output_bytes,
        output.payload.len() as u64 + REWRITE_OVERHEAD
    );
    let origins: Vec<_> = (1..=3)
        .flat_map(|commit| (0..4).map(move |op| (commit, op)))
        .collect();
    let plain = data::encode(file.schema(), &rows)?;
    assert_eq!(output.payload, checkpoint::encode(&origins, &plain)?);
    let bytes = usize::try_from(output.output_bytes).unwrap();
    let milli = u32::try_from((output.output_bytes * 1000).div_ceil(output.live_bytes)).unwrap();
    for count in [1, 5, 21, usize::MAX] {
        let other = pack(vertical(count), &budget(bytes, milli))?;
        assert_eq!(other.payload, output.payload);
        assert!(other.payload.capacity() <= bytes);
    }
    refused(&pack(vertical(1), &budget(bytes - 1, u32::MAX)));
    refused(&pack(vertical(1), &budget(1, u32::MAX)));
    refused(&pack(vertical(1), &budget(usize::MAX, milli - 1)));
    refused(&pack(vertical(1), &budget(usize::MAX, 1000)));
    assert_eq!(pack(vertical(2), &generous)?.payload, output.payload);

    // The catalog has already been validated. A fault in the final column
    // must still fail the complete build after all preceding vertical passes.
    let last = file.indexes(&guard)?.pages.pop().unwrap();
    let mut corrupt = std::fs::OpenOptions::new().write(true).open(path)?;
    corrupt.seek(SeekFrom::Start(last.block.offset))?;
    corrupt.write_all(&[0xff])?;
    assert!(matches!(pack(vertical(1), &generous), Err(Error::Corrupt)));
    Ok(())
}

fn versioned(id: u64, price: i64, revision: u64) -> Row {
    let mut row = trades::trade(id, price);
    row.push(Cell::U64(revision));
    row
}

#[test]
fn mutable_rewrite_keeps_raw_puts_masks_and_deletion_floors_in_physical_order() -> Result<()> {
    let mut schema = trades::options().schema;
    schema.fields.push(Field {
        id: 3,
        name: "revision".into(),
        ..schema.fields[0].clone()
    });
    schema.revision_field = Some(3);
    let mut options = FileOptions::mutable([42; 16], 7, schema);
    options.enable_compaction()?;
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("mutations"), &options)?;
    let first = versioned(7, 77, 3);
    file.accept(Batch::durable(vec![versioned(2, 4, 1), first.clone()]))?;
    let mut updated = vec![
        versioned(1, 1, 1),
        versioned(2, 6, 2),
        versioned(1, 0, 2),
        versioned(3, 0, 2),
        versioned(4, 0, 3),
    ];
    let mut marks = vec![
        Mark::Put,
        Mark::Patch(vec![2]),
        Mark::Delete,
        Mark::Range(vec![Cell::U64(3)]),
        Mark::Range(vec![Cell::U64(5)]),
    ];
    let payload = delta::encode(file.schema(), &updated, &marks)?;
    file.publish(updated.len(), payload.len(), || Ok(payload))?;
    updated[0] = first;
    let guard = file.snapshot()?;
    let generous = budget(usize::MAX, u32::MAX);
    let output = build(&file, &guard, vertical(1), &generous)?;
    assert_eq!(output.rows, 5);
    assert_eq!(output.delta_groups, 1);
    assert_eq!(output.live_bytes, 3 * (1 + 5 * 8) + 5 + 8 + 2 * 12);
    let origins = [(1, 1), (2, 1), (2, 2), (2, 3), (2, 4)];
    let expected = delta::encode(file.schema(), &updated, &marks)?;
    assert_eq!(output.payload, checkpoint::encode(&origins, &expected)?);
    let full = build(&file, &guard, CompactionStrategy::Automatic, &generous)?;
    assert_eq!(output.payload, full.payload);
    let bytes = usize::try_from(output.output_bytes).unwrap();
    for shortage in [1, 33] {
        refused(&build(
            &file,
            &guard,
            vertical(2),
            &budget(bytes - shortage, u32::MAX),
        ));
    }
    let marker_bytes = delta::HEADER_BYTES + marks.len() + 8 + 2 * 12;
    let prefix = delta::prefix(file.schema(), &marks, marker_bytes)?;
    assert_eq!(prefix.len(), marker_bytes);
    assert!(prefix.capacity() <= marker_bytes);

    assert!(
        file.rewrite(&CompactionOptions::default(), false)?
            .published
    );
    let later = versioned(8, 0, 7);
    let payload = delta::encode(file.schema(), std::slice::from_ref(&later), &[Mark::Delete])?;
    file.publish(1, payload.len(), || Ok(payload))?;
    updated.push(later);
    marks.push(Mark::Delete);
    let mut origins = origins.to_vec();
    origins.push((3, 0));
    let next = build(&file, &file.snapshot()?, vertical(1), &generous)?;
    let expected = delta::encode(file.schema(), &updated, &marks)?;
    assert_eq!(next.payload, checkpoint::encode(&origins, &expected)?);
    assert_eq!(next.delta_groups, 2);
    assert_eq!(
        build(&file, &guard, vertical(1), &generous)?.payload,
        output.payload
    );
    Ok(())
}

#[test]
fn cached_catalog_cannot_hide_a_lost_source_during_rewrite() -> Result<()> {
    let dir = tempfile::tempdir()?;
    for mutable in [true, false] {
        let path = dir.path().join(format!("damaged-{mutable}"));
        let mut options = trades::options();
        let mut row = trades::trade(1, 2);
        if mutable {
            let mut schema = options.schema;
            schema.fields.push(Field {
                id: 3,
                name: "revision".into(),
                ..schema.fields[0].clone()
            });
            schema.revision_field = Some(3);
            options = FileOptions::mutable([42; 16], 7, schema);
            row.push(Cell::U64(1));
        }
        options.enable_compaction()?;
        let file = Local.create_file(&path, &options)?;
        file.accept(Batch::durable(vec![row]))?;
        let guard = file.snapshot()?;
        let pages = file.indexes(&guard)?.pages;
        let mut writer = std::fs::OpenOptions::new().write(true).open(path)?;
        writer.seek(SeekFrom::Start(pages[0].block.offset))?;
        writer.write_all(&[0xFF])?;
        let pack = || build(&file, &guard, vertical(1), &budget(usize::MAX, u32::MAX));
        assert!(matches!(pack(), Err(Error::Corrupt)));
        writer.set_len(0)?;
        assert!(matches!(pack(), Err(Error::Corrupt)));
    }
    Ok(())
}

#[test]
fn vertical_passes_abort_on_invalid_projection_or_short_directory() {
    let schema = trades::options().schema;
    let append = |limit, cell: Cell| {
        let mut bytes = vec![1, 2, 3];
        pages::pack::append(&mut bytes, &schema, 1, 1, limit, |_| {
            Ok(vec![vec![cell.clone()]])
        })
    };
    refused(&append(3, Cell::U64(1)));
    assert!(append(MAX_BYTES, Cell::Null).is_err());
    assert!(append(MAX_BYTES, Cell::Utf8("not a key".into())).is_err());
}
