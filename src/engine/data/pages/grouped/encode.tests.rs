use super::*;
use crate::engine::data::{
    Cell, MAX_CELLS, Row, encode,
    pages::grouped::{Directory, flat},
    tests::schema,
};
use std::num::NonZeroUsize;

fn limits(rows: usize, bytes: usize) -> LayoutHint {
    LayoutHint::AdaptiveGranularity {
        max_rows: NonZeroUsize::new(rows).unwrap_or(NonZeroUsize::MIN),
        target_bytes: NonZeroUsize::new(bytes).unwrap_or(NonZeroUsize::MIN),
    }
}

fn adaptive(field: FieldId, names: &[&str]) -> LayoutHint {
    LayoutHint::AdaptiveCodec {
        field,
        candidates: names.iter().map(ToString::to_string).collect(),
    }
}

fn compare_groups(record: &Record, rows: &[Row], hint: LayoutHint, ends: &[usize]) -> Result<()> {
    let raw = encode(record, rows)?;
    let grouped = pack(record, &raw, &[hint])?;
    assert_eq!(&*flat(record, &grouped)?, raw);
    let dir = Directory::read(record, &grouped)?;
    let width = record.fields.len();
    assert_eq!(dir.entries.len(), width * ends.len());
    let mut first = 0;
    for (group, &end) in ends.iter().enumerate() {
        let expected = encode(record, &rows[first..end])?;
        let mut bytes = &expected[pages::HEADER + width * pages::ENTRY..];
        for (i, field) in record.fields.iter().enumerate() {
            let index = group * width + i;
            let entry = &dir.entries[index];
            assert_eq!(entry.first.get() as usize, first);
            assert_eq!(entry.rows.get() as usize, end - first);
            let plain = dir.page(field, index)?;
            assert_eq!(
                plain.as_ref(),
                bytes.split_off(..plain.len()).ok_or(Error::Corrupt)?
            );
        }
        assert_eq!(bytes, [0_u8; 0]);
        first = end;
    }
    assert_eq!(first, rows.len());
    Ok(())
}

#[test]
fn exact_target_counts_every_offset_and_allows_one_oversized_value() -> Result<()> {
    let mut record = schema(&["u8", "binary"]);
    record.fields[0].codecs = vec!["lz4".into()];
    record.fields[1].codecs.clear();
    let rows = vec![
        vec![Cell::U8(1), Cell::Binary(vec![1])],
        vec![Cell::U8(2), Cell::Binary(vec![2, 3])],
        vec![Cell::U8(3), Cell::Binary(vec![4; 30])],
        vec![Cell::U8(4), Cell::Null],
        vec![Cell::U8(5), Cell::Binary(vec![])],
    ];
    // Two masks, two u8s, three offsets and three payload bytes.
    compare_groups(&record, &rows, limits(5, 31), &[2, 3, 5])?;
    compare_groups(&record, &rows, limits(5, 30), &[1, 2, 3, 5])?;
    compare_groups(&record, &rows, limits(1, usize::MAX), &[1, 2, 3, 4, 5])
}

#[test]
fn unaligned_masks_and_utf8_offsets_match_independent_raw_groups() -> Result<()> {
    let mut record = schema(&["u64", "utf8", "i16"]);
    record.fields[0].codecs = vec!["delta-lz4".into()];
    record.fields[2].codecs = vec!["sparse".into()];
    let rows: Vec<_> = (0..39)
        .map(|i| {
            vec![
                Cell::U64(i),
                if i % 3 == 0 {
                    Cell::Null
                } else {
                    Cell::Utf8(format!("é{i}"))
                },
                if i % 7 == 0 { Cell::Null } else { Cell::I16(0) },
            ]
        })
        .collect();
    for cap in 1..=17 {
        let ends: Vec<_> = (0..rows.len())
            .step_by(cap)
            .map(|i| (i + cap).min(rows.len()))
            .collect();
        compare_groups(&record, &rows, limits(cap, usize::MAX), &ends)?;
    }
    Ok(())
}

#[test]
fn validity_growth_changes_the_byte_boundary() -> Result<()> {
    let mut record = schema(&["u8"]);
    record.fields[0].codecs = vec!["lz4".into()];
    let rows = vec![vec![Cell::U8(42)]; 18];
    compare_groups(&record, &rows, limits(18, 10), &[8, 16, 18])?;
    compare_groups(&record, &rows, limits(18, 11), &[9, 18])
}

#[test]
fn per_field_hints_only_narrow_the_schema_choices() -> Result<()> {
    let mut record = schema(&["i64", "i64", "u8"]);
    for field in &mut record.fields[..2] {
        field.codecs = vec!["lz4".into(), "delta-lz4".into(), "sparse".into()];
    }
    let raw = encode(
        &record,
        &vec![vec![Cell::I64(0), Cell::I64(0), Cell::U8(0)]; 128],
    )?;
    let default = pack(&record, &raw, &[])?;
    let defaults = Directory::read(&record, &default)?;
    assert_eq!(defaults.head.groups.get(), 1);
    assert_eq!(defaults.entries[0].codec, 3);
    assert_eq!(defaults.entries[1].codec, 3);
    assert_eq!(
        default,
        pack(&record, &raw, &[LayoutHint::PageOffsetIndex])?
    );
    let packed = pack(
        &record,
        &raw,
        &[
            LayoutHint::SparseSerialization { field: 2 },
            adaptive(1, &["lz4"]),
            adaptive(3, &["raw"]),
        ],
    )?;
    let dir = Directory::read(&record, &packed)?;
    assert_eq!(dir.head.groups.get(), 1);
    assert_eq!(
        dir.entries.iter().map(|e| e.codec).collect::<Vec<_>>(),
        [1, 3, 0]
    );
    assert_eq!(&*flat(&record, &packed)?, raw);
    Ok(())
}

#[test]
fn unsupported_duplicate_and_conflicting_hints_fail_closed() -> Result<()> {
    let mut record = schema(&["u64", "utf8"]);
    record.fields[0].codecs = vec!["lz4".into(), "sparse".into()];
    let raw = encode(&record, &[vec![Cell::U64(0), Cell::Null]])?;
    let sparse = || LayoutHint::SparseSerialization { field: 1 };
    for hints in [
        vec![limits(1, 1), limits(2, 2)],
        vec![sparse(), sparse()],
        vec![sparse(), adaptive(1, &["sparse"])],
        vec![adaptive(1, &["lz4"]), adaptive(1, &["sparse"])],
        vec![adaptive(1, &[])],
        vec![adaptive(1, &["lz4", "lz4"])],
        vec![adaptive(1, &["sparse", "lz4"])],
        vec![adaptive(1, &["delta-lz4"])],
        vec![adaptive(1, &["raw"])],
        vec![adaptive(1, &["unknown"])],
        vec![adaptive(2, &["lz4"])],
        vec![adaptive(3, &["lz4"])],
        vec![LayoutHint::SparseSerialization { field: 2 }],
        vec![LayoutHint::SparseSerialization { field: 3 }],
        vec![LayoutHint::LightweightProjection {
            name: "test".into(),
            order: vec![],
        }],
    ] {
        assert!(matches!(
            pack(&record, &raw, &hints),
            Err(Error::Unsupported)
        ));
    }
    record.fields[1].codecs = vec!["sparse".into()];
    assert!(matches!(pack(&record, &raw, &[]), Err(Error::Unsupported)));
    Ok(())
}

#[test]
fn limits_apply_before_allocating_the_grouped_frame() -> Result<()> {
    let record = schema(&["u8"]);
    let mut raw = encode(&record, &[vec![Cell::U8(1)]])?;
    raw[4..8].copy_from_slice(&pages::count(MAX_CELLS + 1)?);
    assert!(matches!(pack(&record, &raw, &[]), Err(Error::Corrupt)));

    // Only the two offsets are needed to price a variable page.
    let capacity = MAX_BYTES - size_of::<Head>() - size_of::<Entry>() - 1 - 16;
    let price = |len| {
        let offsets = [U64::new(0), U64::new(len)];
        let column = Column {
            kind: Kind::Binary,
            mask: &[1],
            offsets: &offsets,
            bytes: &[],
            candidates: &[],
        };
        plan(&[column], 1, None)
    };
    assert_eq!(price(capacity as u64)?, (vec![1], MAX_BYTES));
    assert!(matches!(
        price(capacity as u64 + 1),
        Err(Error::ContractMismatch)
    ));
    Ok(())
}
