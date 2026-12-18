use super::*;
use crate::schema::{DataType, SortKey};
use crate::{
    accelerators::{BatchCursor, FileFactory},
    concurrency::Snapshots,
    engine::{Local, tests::trades},
    query::{Query, Reader},
    write::{Batch, Writer},
};

#[test]
fn borrowed_columns_strip_null_payloads_and_padding() -> Result<()> {
    let s = schema(&["bool", "binary", "utf8", "i64"]);
    let batch = ColumnarBatch {
        rows: 2,
        columns: vec![
            Column {
                field: 1,
                values: Values::Bool(&[true, false]),
                validity: Some(&[255]),
            },
            Column {
                field: 2,
                values: Values::Binary {
                    offsets: &[0, 2, 6],
                    data: b"abcdef",
                },
                validity: Some(&[253]),
            },
            Column {
                field: 3,
                values: Values::Utf8 {
                    offsets: &[0, 2, 3],
                    data: "éx",
                },
                validity: Some(&[254]),
            },
            Column {
                field: 4,
                values: Values::I64(&[91, 23]),
                validity: Some(&[252]),
            },
        ],
    };
    let expected = vec![
        vec![
            Cell::Bool(true),
            Cell::Binary(b"ab".to_vec()),
            Cell::Null,
            Cell::Null,
        ],
        vec![
            Cell::Bool(false),
            Cell::Null,
            Cell::Utf8("x".into()),
            Cell::Null,
        ],
    ];
    let bytes = encode_columns(&s, batch)?;
    assert_eq!(bytes, encode(&s, &expected)?);
    assert_eq!(validate_payload(&s, &bytes)?, 2);
    assert_eq!(decode(&s, &bytes)?, expected);
    Ok(())
}

#[test]
fn dense_snapshot_checks_frame_boundaries_ties_and_counters() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let file = Local.create_file(&temp.path().join("dense"), &trades::options())?;
    let query = Query::all(file.schema());
    let first: Vec<_> = (0..1024).map(|id| trades::trade(id, 1)).collect();
    file.accept(Batch::durable(first.clone()))?;
    let old = file.snapshot()?;
    let last = vec![
        trades::trade(0, 2),
        trades::trade(1023, 3),
        trades::trade(1023, 4),
    ];
    file.accept(Batch::durable(last.clone()))?;
    let latest = file.snapshot()?;
    file.accept(Batch::durable(vec![trades::trade(1, 5)]))?;
    assert_eq!(file.read(&old, &query)?.collect::<Result<Vec<_>>>()?, first);
    let mut expected = first;
    expected.insert(1, last[0].clone());
    expected.extend_from_slice(&last[1..]);
    let mut both = file.read(&latest, &query)?;
    assert_eq!(both.len(), 1027);
    assert_eq!(both.next_back().transpose()?, Some(trades::trade(1023, 4)));
    assert_eq!(both.next().transpose()?, Some(trades::trade(0, 1)));
    assert_eq!(both.len(), 1025);
    assert_eq!(
        file.read(&latest, &query)?.collect::<Result<Vec<_>>>()?,
        expected
    );
    let mut cursor = file.cursor(&latest, &query, &[])?;
    let mut actual = Vec::new();
    for (count, mask) in [(1024, 255), (3, 7)] {
        let batch = cursor.next_batch()?.unwrap();
        assert_eq!(batch.data.rows, count);
        assert_eq!(batch.data.columns[1].validity.unwrap().last(), Some(&mask));
        actual.extend(rows(file.schema(), batch.data)?);
    }
    assert!(cursor.next_batch()?.is_none());
    assert_eq!(actual, expected);
    let usage = file.state()?.usage;
    for (row_count, bytes) in [
        (usage.rows - 1, usage.bytes),
        (usage.rows + 1, usage.bytes),
        (usage.rows, usage.bytes - 1),
    ] {
        file.state()?.usage = crate::engine::Usage {
            rows: row_count,
            bytes,
        };
        assert!(matches!(
            file.read(&file.snapshot()?, &query),
            Err(Error::Corrupt)
        ));
    }
    Ok(())
}

#[test]
fn nullable_and_variable_scans_use_the_same_stable_order() -> Result<()> {
    let temp = tempfile::tempdir()?;
    for name in ["binary", "utf8"] {
        let mut options = trades::options();
        options.schema = schema(&[name]);
        let file = Local.create_file(&temp.path().join(name), &options)?;
        let row = |v: &str| {
            vec![if name == "binary" {
                Cell::Binary(v.as_bytes().to_vec())
            } else {
                Cell::Utf8(v.into())
            }]
        };
        file.accept(Batch::durable(vec![row("b"), row("a")]))?;
        let guard = file.snapshot()?;
        let query = Query::all(file.schema());
        let expected = vec![row("a"), row("b")];
        let mut both = file.read(&guard, &query)?;
        assert_eq!(both.next_back().transpose()?, Some(row("b")));
        assert_eq!(both.len(), 1);
        assert_eq!(both.next().transpose()?, Some(row("a")));
        assert!(both.next_back().is_none());
        assert_eq!(
            file.read(&guard, &query)?.collect::<Result<Vec<_>>>()?,
            expected
        );
        let mut cursor = file.cursor(&guard, &query, &[])?;
        assert_eq!(
            rows(file.schema(), cursor.next_batch()?.unwrap().data)?,
            expected
        );
        assert!(cursor.next_batch()?.is_none());
    }
    Ok(())
}

#[test]
fn dense_all_widths_and_no_key_preserve_row_alignment() -> Result<()> {
    let mut s = schema(&[
        "bool",
        "i8",
        "i16",
        "i32",
        "i64",
        "i128",
        "u8",
        "u16",
        "u32",
        "u64",
        "u128",
        "f32",
        "f64",
        "timestamp",
        "decimal",
    ]);
    for field in &mut s.fields {
        field.nullable = false;
    }
    let row = |v: u8| {
        vec![
            Cell::Bool(v != 0),
            Cell::I8(i8::try_from(v).unwrap() - 1),
            Cell::I16(i16::MIN + i16::from(v)),
            Cell::I32(i32::from(v) - 3),
            Cell::I64(i64::from(v) - 4),
            Cell::I128(i128::MIN + i128::from(v)),
            Cell::U8(v),
            Cell::U16(u16::from(v) + 8),
            Cell::U32(u32::from(v) + 9),
            Cell::U64(u64::from(v) + 10),
            Cell::U128(u128::MAX - u128::from(v)),
            Cell::F32(-2.5),
            Cell::F64(f64::INFINITY),
            Cell::I64(i64::from(v) + 13),
            Cell::I128(i128::from(v) - 7654),
        ]
    };
    let input = vec![row(2), row(0), row(1)];
    let bytes = encode(&s, &input)?;
    for key in (1..=11).chain([14, 15]).map(Some).chain([None]) {
        if let Some(id) = key {
            s.sort_key[0].field = id;
        } else {
            s.sort_key.clear();
        }
        let mut dense = Fixed::new(&s, input.len())?.unwrap();
        assert_eq!(dense.append(&s, &bytes, input.len())?, 3);
        let mut expected = input.clone();
        sort(&s, &mut expected);
        assert_eq!(dense.is_sorted(), input == expected);
        if !dense.is_sorted() {
            dense.sort();
        }
        assert!(dense.is_sorted());
        for (index, row) in expected.iter().enumerate() {
            assert_eq!(dense.row(index), *row);
        }
        assert_eq!(rows(&s, dense.next().unwrap().data)?, expected);
    }
    Ok(())
}

#[test]
fn fixed_masks_and_order_match_stable_row_sort_across_frames() -> Result<()> {
    let mut s = schema(&["u16", "i8", "bool", "f64", "u32"]);
    let input: Vec<_> = (0_u16..1027)
        .map(|i| {
            vec![
                Cell::U16(1027 - i),
                match i % 4 {
                    0 => Cell::Null,
                    1 => Cell::I8(0),
                    2 => Cell::I8(-1),
                    _ => Cell::I8(1),
                },
                match i % 3 {
                    0 => Cell::Null,
                    1 => Cell::Bool(true),
                    _ => Cell::Bool(false),
                },
                Cell::F64(f64::from(i)),
                Cell::Null,
            ]
        })
        .collect();
    for keys in [&[2, 3][..], &[3, 2], &[2], &[5], &[1], &[]] {
        s.sort_key = keys
            .iter()
            .map(|&field| SortKey {
                field,
                direction: Direction::Ascending,
            })
            .collect();
        validate(&s)?;
        let mut fixed = Fixed::new(&s, input.len())?.unwrap();
        assert!(fixed.is_sorted());
        for group in input.chunks(13) {
            fixed.append(&s, &encode(&s, group)?, input.len())?;
        }
        let mut expected = input.clone();
        sort(&s, &mut expected);
        assert_eq!(fixed.is_sorted(), input == expected);
        if !fixed.is_sorted() {
            fixed.sort();
        }
        assert!(fixed.is_sorted());
        for (i, row) in expected.iter().enumerate() {
            assert_eq!(fixed.row(i), *row);
        }
        for group in expected.chunks(crate::engine::scan::BATCH_ROWS) {
            let data = fixed.next().unwrap().data;
            let reference = Buffer::new(&s, group)?;
            for (column, expected) in data.columns.iter().zip(&reference.columns) {
                assert_eq!(column.validity, Some(expected.validity.as_slice()));
            }
            assert_eq!(rows(&s, data)?, group);
        }
        assert!(fixed.next().is_none());
    }
    Ok(())
}

#[test]
fn fixed_order_checks_later_keys_and_ignores_masked_values() -> Result<()> {
    let mut s = schema(&["u8", "u8"]);
    s.sort_key.push(SortKey {
        field: 2,
        direction: Direction::Ascending,
    });
    let mut fixed = Fixed::new(&s, 3)?.unwrap();
    let row = |v| vec![Cell::U8(1), v];
    fixed.append(&s, &encode(&s, &[row(Cell::U8(0)), row(Cell::U8(0))])?, 3)?;
    assert!(fixed.is_sorted());
    fixed.append(&s, &encode(&s, &[row(Cell::Null)])?, 3)?;
    assert!(!fixed.is_sorted());
    fixed.sort();
    assert_eq!(fixed.row(0), row(Cell::Null));

    let mut s = schema(&["u8"]);
    s.key_fields.clear();
    s.fields[0].nullable = true;
    let mut fixed = Fixed::new(&s, 4)?.unwrap();
    fixed.append(&s, &payload(2, 7, &[0xfc, 99, 12]), 4)?;
    fixed.append(&s, &payload(2, 7, &[0xfe, 13, 0]), 4)?;
    assert!(fixed.is_sorted());
    assert_eq!(
        fixed.next().unwrap().data.columns[0].validity.unwrap(),
        &[8]
    );
    Ok(())
}

#[test]
fn fixed_scan_rejects_malformed_pages_and_falls_back_for_variable_columns() -> Result<()> {
    for kind in ["binary", "utf8"] {
        assert!(Fixed::new(&schema(&["u8", kind]), 2)?.is_none());
    }
    let nullable = schema(&["u8", "u8"]);
    let mut bad = encode(&nullable, &[vec![Cell::U8(1), Cell::Null]])?;
    *bad.last_mut().unwrap() ^= 1;
    let mut fixed = Fixed::new(&nullable, 1)?.unwrap();
    assert!(matches!(
        fixed.append(&nullable, &bad, 1),
        Err(Error::Corrupt)
    ));
    let s = schema(&["u8"]);
    for page in [&[0, 255][..], &[1], &[1, 0, 1]] {
        let frame = payload(1, 7, page);
        let mut dense = Fixed::new(&s, 1)?.unwrap();
        assert!(matches!(dense.append(&s, &frame, 1), Err(Error::Corrupt)));
    }
    let mut dense = Fixed::new(&s, 1)?.unwrap();
    let variable = schema(&["utf8"]);
    let bytes = encode(&variable, &[vec![Cell::Utf8("ok".into())]])?;
    assert!(matches!(
        dense.append(&variable, &bytes, 1),
        Err(Error::Corrupt)
    ));
    Ok(())
}

#[test]
fn unsupported_types_fail_before_encoding_or_decoding() {
    let s = schema(&["unsupported"]);
    let column = Column {
        field: 1,
        values: Values::U8(&[5]),
        validity: None,
    };
    assert!(matches!(
        check_column(&s.fields[0], &column, 1),
        Err(Error::Unsupported)
    ));
    assert!(matches!(Fixed::new(&s, 1), Err(Error::Unsupported)));
    assert!(matches!(
        Buffer::new(&s, &[vec![Cell::U8(5)]]),
        Err(Error::Unsupported)
    ));
    assert!(matches!(pages::budget(&s, 1), Err(Error::Unsupported)));
    assert!(matches!(
        validate_payload(&s, &payload(1, 7, &[1, 5])),
        Err(Error::Unsupported)
    ));
    let mut variable = Kind::Binary.allocate(1);
    assert!(matches!(variable.extend_fixed(&[5]), Err(Error::Corrupt)));
}

#[test]
fn nullable_snapshot_checks_corruption_before_yielding_any_rows() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let mut options = trades::options();
    options.schema = schema(&["u8", "utf8"]);
    let file = Local.create_file(&temp.path().join("nullable"), &options)?;
    let group = vec![
        vec![Cell::U8(1), Cell::Null],
        vec![Cell::U8(1), Cell::Utf8("ok".into())],
    ];
    file.accept(Batch::durable(group.clone()))?;
    let guard = file.snapshot()?;
    let query = Query::all(file.schema());
    file.state()?.disk.append(b"invalid page", 1)?;
    let bad = file.snapshot()?;
    assert!(matches!(file.read(&bad, &query), Err(Error::Corrupt)));
    assert!(matches!(
        file.cursor(&bad, &query, &[]),
        Err(Error::Corrupt)
    ));
    assert_eq!(
        file.read(&guard, &query)?.collect::<Result<Vec<_>>>()?,
        group
    );
    let mut cursor = file.cursor(&guard, &query, &[])?;
    assert_eq!(
        rows(file.schema(), cursor.next_batch()?.unwrap().data)?,
        group
    );
    Ok(())
}

#[test]
fn authenticated_offsets_must_be_contiguous_and_on_codepoint_boundaries() {
    for offsets in [[1, 2, 3], [0, 2, 2], [0, 4, 3], [0, 1, 3]] {
        let mut page = vec![3];
        for offset in offsets {
            page.extend(u64::to_le_bytes(offset));
        }
        page.extend("éa".as_bytes());
        let bytes = payload(2, 15, &page);
        assert!(matches!(
            validate_payload(&schema(&["utf8"]), &bytes),
            Err(Error::Corrupt)
        ));
    }
}

#[test]
fn scan_buffer_can_combine_rows_larger_than_one_commit() -> Result<()> {
    let s = schema(&["binary"]);
    let group = [
        vec![Cell::Binary(vec![0; MAX_BYTES / 2])],
        vec![Cell::Binary(vec![0; MAX_BYTES / 2 + 1])],
    ];
    assert!(matches!(encode(&s, &group), Err(Error::ContractMismatch)));
    let buffer = Buffer::new(&s, &group)?;
    let batch = buffer.batch();
    let Values::Binary { offsets, data } = &batch.data.columns[0].values else {
        panic!()
    };
    assert_eq!(*offsets, &[0, 33_554_432, 67_108_865]);
    assert_eq!(data.len(), MAX_BYTES + 1);
    Ok(())
}

#[test]
fn limits_apply_to_cells_and_complete_physical_size() -> Result<()> {
    assert_eq!(MAX_CELLS, 1_000_000);
    assert_eq!(MAX_BYTES, 67_108_864);
    check_shape(2, 500_000)?;
    for (width, count) in [
        (0, 1),
        (1, 0),
        (2, 500_001),
        (1, usize::MAX),
        (usize::MAX, 1),
    ] {
        assert!(matches!(
            check_shape(width, count),
            Err(Error::ContractMismatch)
        ));
    }

    let s = schema(&["binary"]);
    let allowance = pages::budget(&s, 1)?;
    assert_eq!(allowance, MAX_BYTES - 12 - 41 - 1 - 16);
    // Both entry points must reject the payload before copying its bytes.
    let data = vec![0; allowance + 1];
    let offsets = [0, data.len() as u64];
    let batch = ColumnarBatch {
        rows: 1,
        columns: vec![Column {
            field: 1,
            values: Values::Binary {
                offsets: &offsets,
                data: &data,
            },
            validity: None,
        }],
    };
    assert!(matches!(rows(&s, batch), Err(Error::ContractMismatch)));
    assert!(matches!(
        encode(&s, &[vec![Cell::Binary(data)]]),
        Err(Error::ContractMismatch)
    ));
    Ok(())
}

#[test]
fn empty_values_are_distinct_from_null_and_unsorted_input_is_preserved_without_keys() -> Result<()>
{
    let mut s = schema(&["bool", "binary", "utf8"]);
    s.fields[0].nullable = true;
    s.key_fields.clear();
    s.sort_key.clear();
    validate(&s)?;
    let mut group = vec![
        vec![
            Cell::Bool(true),
            Cell::Binary(vec![]),
            Cell::Utf8(String::new()),
        ],
        vec![Cell::Null, Cell::Null, Cell::Null],
    ];
    let bytes = encode(&s, &group)?;
    sort(&s, &mut group);
    assert_eq!(decode(&s, &bytes)?, group);
    assert_eq!(compare(&Cell::Null, &Cell::Null), Ordering::Equal);
    assert_eq!(compare(&Cell::Null, &Cell::Bool(false)), Ordering::Less);
    assert_eq!(compare(&Cell::Bool(false), &Cell::Null), Ordering::Greater);
    assert_eq!(
        compare(&Cell::Bool(true), &Cell::Bool(false)),
        Ordering::Greater
    );
    assert_eq!(
        compare(&Cell::Binary(vec![1]), &Cell::Binary(vec![1, 0])),
        Ordering::Less
    );
    assert_eq!(
        compare(&Cell::U128(u128::MAX), &Cell::U128(1)),
        Ordering::Greater
    );
    Ok(())
}

#[test]
fn malformed_descriptors_are_rejected() {
    let s = schema(&["i8", "i16"]);
    for edit in [
        |r: &mut Record| r.name.clear(),
        |r: &mut Record| r.fields.clear(),
        |r: &mut Record| r.fields[1].id = 1,
        |r: &mut Record| r.fields[1].name = "field1".into(),
        |r: &mut Record| r.fields[1].name = "   ".into(),
        |r: &mut Record| r.fields[0].nullable = true,
        |r: &mut Record| r.key_fields.push(1),
        |r: &mut Record| r.key_fields.push(9),
        |r: &mut Record| r.sort_key.push(r.sort_key[0].clone()),
        |r: &mut Record| r.sort_key[0].field = 9,
    ] {
        let mut candidate = s.clone();
        edit(&mut candidate);
        assert!(matches!(validate(&candidate), Err(Error::InvalidSchema)));
    }
    for edit in [
        |r: &mut Record| r.revision_field = Some(2),
        |r: &mut Record| r.fields[1].historical_default = Some(vec![]),
        |r: &mut Record| r.fields[1].codecs = vec!["zstd".into()],
        |r: &mut Record| r.fields[1].codecs.push("raw".into()),
        |r: &mut Record| r.fields[0].data_type.name = "unknown".into(),
        |r: &mut Record| r.fields[0].data_type.parameters.push("1".into()),
        |r: &mut Record| r.sort_key[0].direction = Direction::Descending,
    ] {
        let mut candidate = s.clone();
        edit(&mut candidate);
        assert!(matches!(validate(&candidate), Err(Error::Unsupported)));
    }
}

#[test]
fn scales_are_canonical_and_units_explicit() {
    let mut s = schema(&["decimal", "timestamp"]);
    s.fields[0].codecs.clear();
    for scale in ["0", "4", "38", "39", "00", "+4", "-1", "256", ""] {
        s.fields[0].data_type.parameters[0] = scale.into();
        assert_eq!(validate(&s).is_ok(), matches!(scale, "0" | "4" | "38"));
    }
    s.fields[0].data_type.parameters[0] = "0".into();
    s.fields[1].data_type.parameters[0] = "ms".into();
    assert!(matches!(validate(&s), Err(Error::Unsupported)));
}

#[test]
fn row_admission_checks_every_value() {
    let s = schema(&["bool", "binary"]);
    let valid = vec![Cell::Bool(false), Cell::Null];
    assert!(matches!(encode(&s, &[]), Err(Error::ContractMismatch)));
    for bad in [
        vec![],
        vec![Cell::Bool(true)],
        vec![Cell::Null, Cell::Null],
        vec![Cell::Bool(false), Cell::Utf8(String::new())],
        vec![Cell::Bool(true), Cell::Null, Cell::Null],
    ] {
        assert!(matches!(
            encode(&s, &[valid.clone(), bad]),
            Err(Error::ContractMismatch)
        ));
    }
}

#[test]
fn input_columns_check_offsets_even_across_nulls() -> Result<()> {
    let s = schema(&["u8", "utf8"]);
    let keys = || Column {
        field: 1,
        values: Values::U8(&[1, 2]),
        validity: None,
    };
    let batch = |offsets| ColumnarBatch {
        rows: 2,
        columns: vec![
            keys(),
            Column {
                field: 2,
                values: Values::Utf8 {
                    offsets,
                    data: "éa",
                },
                validity: Some(&[2]),
            },
        ],
    };
    let offsets = [0, 2, 3];
    assert_eq!(
        rows(&s, batch(&offsets))?,
        vec![
            vec![Cell::U8(1), Cell::Null],
            vec![Cell::U8(2), Cell::Utf8("a".into())]
        ]
    );
    for invalid in [
        &[][..],
        &[0, 3],
        &[0, 2, 3, 3],
        &[1, 2, 3],
        &[0, 2, 2],
        &[0, 1, 3],
        &[0, 4, 3],
        &[0, u64::MAX, 3],
    ] {
        assert!(matches!(
            encode_columns(&s, batch(invalid)),
            Err(Error::ContractMismatch)
        ));
        assert!(matches!(
            rows(&s, batch(invalid)),
            Err(Error::ContractMismatch)
        ));
    }
    for edit in [
        |b: &mut ColumnarBatch<'_>| b.columns[1].field = 1,
        |b: &mut ColumnarBatch<'_>| b.columns[1].field = 9,
        |b: &mut ColumnarBatch<'_>| b.columns[1].values = Values::U8(&[1, 2]),
        |b: &mut ColumnarBatch<'_>| b.columns[0].values = Values::U8(&[1]),
        |b: &mut ColumnarBatch<'_>| b.columns[0].validity = Some(&[1]),
        |b: &mut ColumnarBatch<'_>| b.columns[1].validity = Some(&[]),
        |b: &mut ColumnarBatch<'_>| b.columns[1].validity = Some(&[3, 0]),
        |b: &mut ColumnarBatch<'_>| b.columns.clear(),
        |b: &mut ColumnarBatch<'_>| b.rows = usize::MAX,
        |b: &mut ColumnarBatch<'_>| b.rows = 0,
    ] {
        let mut bad = batch(&offsets);
        edit(&mut bad);
        assert!(matches!(rows(&s, bad), Err(Error::ContractMismatch)));
        let mut bad = batch(&offsets);
        edit(&mut bad);
        assert!(matches!(
            encode_columns(&s, bad),
            Err(Error::ContractMismatch)
        ));
    }
    Ok(())
}

#[test]
fn truncation_extra_bytes_bit_flips_and_reordered_fields_fail_closed() -> Result<()> {
    let mut s = schema(&["i16", "binary"]);
    let encoded = encode(&s, &[vec![Cell::I16(42), Cell::Binary(vec![1, 2, 3])]])?;
    for end in 0..encoded.len() {
        assert!(matches!(decode(&s, &encoded[..end]), Err(Error::Corrupt)));
        let mut changed = encoded.clone();
        changed[end] ^= 1;
        assert!(matches!(decode(&s, &changed), Err(Error::Corrupt)));
    }
    let mut extended = encoded.clone();
    extended.push(0);
    assert!(matches!(decode(&s, &extended), Err(Error::Corrupt)));
    s.fields.swap(0, 1);
    assert!(matches!(decode(&s, &encoded), Err(Error::Corrupt)));
    s.fields.swap(0, 1);
    s.fields[0].data_type.name = "u16".into();
    assert!(matches!(decode(&s, &encoded), Err(Error::Corrupt)));
    Ok(())
}

// Construct a single-page group independently, with a matching digest.
fn payload(count: u32, tag: u8, page: &[u8]) -> Vec<u8> {
    let mut bytes = b"MPG1".to_vec();
    bytes.extend(count.to_le_bytes());
    bytes.extend(1u32.to_le_bytes());
    bytes.extend(1u32.to_le_bytes());
    bytes.push(tag);
    bytes.extend(u32::try_from(page.len()).unwrap().to_le_bytes());
    let hash = blake3::Hasher::new().update(&bytes).update(page).finalize();
    bytes.extend(hash.as_bytes());
    bytes.extend(page);
    bytes
}

#[test]
fn v1_fixture_uses_little_endian_and_checks_lengths_before_decoding() -> Result<()> {
    let s = schema(&["i16"]);
    let expected = vec![vec![Cell::I16(-256)], vec![Cell::I16(256)]];
    let fixture = payload(2, 3, &[3, 0, 255, 0, 1]);
    assert_eq!(encode(&s, &expected)?, fixture);
    assert_eq!(decode(&s, &fixture)?, expected);
    for count in [0, 1, 3, 8, 1_000_001, u32::MAX] {
        assert!(matches!(
            decode(&s, &payload(count, 3, &[3, 0, 255, 0, 1])),
            Err(Error::Corrupt)
        ));
    }
    for (name, tag, invalid) in [
        ("bool", 1, &[][..]),
        ("bool", 1, &[1]),
        ("bool", 1, &[1, 2]),
        ("bool", 1, &[0, 1]),
        ("i16", 3, &[1, 2, 3, 4]),
        ("binary", 14, &[1, 0]),
        (
            "utf8",
            15,
            &[1, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 255],
        ),
        (
            "utf8",
            15,
            &[
                1, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0xc3, 0xa9,
            ],
        ),
    ] {
        assert!(matches!(
            validate_payload(&schema(&[name]), &payload(1, tag, invalid)),
            Err(Error::Corrupt)
        ));
        assert!(matches!(
            decode(&schema(&[name]), &payload(1, tag, invalid)),
            Err(Error::Corrupt)
        ));
    }
    Ok(())
}

pub(super) fn schema(names: &[&str]) -> Record {
    Record {
        name: "events".into(),
        version: 1,
        schema_hash: vec![],
        contract_hash: vec![],
        revision_field: None,
        fields: (1..)
            .zip(names)
            .map(|(id, &name)| Field {
                id,
                name: format!("field{id}"),
                data_type: DataType {
                    name: name.into(),
                    parameters: match name {
                        "timestamp" => vec!["ns".into()],
                        "decimal" => vec!["4".into()],
                        _ => vec![],
                    },
                },
                codecs: vec!["raw".into()],
                historical_default: None,
                nullable: id != 1,
            })
            .collect(),
        key_fields: vec![1],
        sort_key: vec![SortKey {
            field: 1,
            direction: Direction::Ascending,
        }],
    }
}

#[test]
fn all_types_round_trip_across_bitmap_boundary() -> Result<()> {
    let s = schema(&[
        "bool",
        "i8",
        "i16",
        "i32",
        "i64",
        "i128",
        "u8",
        "u16",
        "u32",
        "u64",
        "u128",
        "f32",
        "f64",
        "binary",
        "utf8",
        "decimal",
        "timestamp",
    ]);
    validate(&s)?;
    let row = vec![
        Cell::Bool(true),
        Cell::I8(-1),
        Cell::I16(i16::MIN),
        Cell::I32(-3),
        Cell::I64(-4),
        Cell::I128(i128::MIN),
        Cell::U8(7),
        Cell::U16(8),
        Cell::U32(9),
        Cell::U64(10),
        Cell::U128(u128::MAX),
        Cell::F32(-2.5),
        Cell::F64(f64::INFINITY),
        Cell::Binary(vec![0, 255]),
        Cell::Utf8("€".into()),
        Cell::I128(-7654),
        Cell::I64(13),
    ];
    let mut group = vec![row; 9];
    group[1][1..].fill(Cell::Null);
    let wide: Vec<_> = group.iter().cycle().take(259).cloned().collect();
    let expected = encode(&s, &wide)?;
    let mut pages = Vec::new();
    let mut decoder = pages::Decoder::default();
    for workers in [1, 2, 4, 8, 64] {
        assert_eq!(
            pages::prepare(&mut pages, &s, &wide, expected.len(), workers)?,
            workers > 1
        );
        assert_eq!(pages, expected);
        assert_eq!(decoder.rows(&s, &pages, MAX_BYTES)?, wide);
    }
    assert!(matches!(
        pages::prepare(&mut pages, &s, &wide, usize::MAX, 2),
        Err(Error::Backpressure)
    ));
    assert!(matches!(
        pages::prepare(&mut pages, &s, &wide, expected.len() - 1, 2),
        Err(Error::ContractMismatch)
    ));
    // Both the preparer's own lane and a spawned lane must reject malformed
    // columns. Neither failure may poison the reusable output buffer.
    let mut invalid = wide;
    for column in [16, 0] {
        let saved = std::mem::replace(&mut invalid[3][column], Cell::Utf8("wrong".into()));
        for workers in [1, 2] {
            assert!(matches!(
                pages::prepare(&mut pages, &s, &invalid, expected.len(), workers),
                Err(Error::ContractMismatch)
            ));
        }
        invalid[3][column] = saved;
    }
    assert!(pages::prepare(&mut pages, &s, &invalid, expected.len(), 2)?);
    assert_eq!(pages, expected);
    assert!(matches!(
        decoder.rows(&s, &pages[..pages.len() - 1], MAX_BYTES),
        Err(Error::Corrupt)
    ));
    assert_eq!(decoder.rows(&s, &pages, MAX_BYTES)?, invalid);
    let buffer = Buffer::new(&s, &group)?;
    let mut batch = buffer.batch();
    assert!(batch.selection.is_none());
    assert_eq!(batch.data.columns[1].validity, Some([0xfd, 1].as_slice()));
    batch.data.columns.reverse();
    let encoded = encode_columns(&s, batch.data)?;
    assert_eq!(encoded, encode(&s, &group)?);
    assert_eq!(validate_payload(&s, &encoded)?, group.len());
    let batch = buffer.batch();
    assert_eq!(rows(&s, batch.data)?, group);
    assert_eq!(decode(&s, &encode(&s, &group)?)?, group);
    Ok(())
}

#[test]
fn floats_preserve_bits_and_cannot_participate_in_order_or_identity() -> Result<()> {
    let mut s = schema(&["u8", "f32", "f64"]);
    let group = [vec![
        Cell::U8(1),
        Cell::F32(f32::from_bits(0xffc0_0001)),
        Cell::F64(-0.),
    ]];
    let output = decode(&s, &encode(&s, &group)?)?;
    let [_, Cell::F32(x), Cell::F64(y)] = output[0].as_slice() else {
        panic!()
    };
    assert_eq!(x.to_bits(), 0xffc0_0001);
    assert_eq!(y.to_bits(), (-0.0f64).to_bits());
    s.fields[1].nullable = false;
    s.key_fields = vec![2];
    assert!(validate(&s).is_err());
    s.key_fields = vec![1];
    s.sort_key[0].field = 3;
    assert!(validate(&s).is_err());
    Ok(())
}

#[test]
fn compound_order_is_ascending_null_first_and_stable() -> Result<()> {
    let mut s = schema(&["i8", "utf8", "u8"]);
    s.sort_key.insert(
        0,
        SortKey {
            field: 2,
            direction: Direction::Ascending,
        },
    );
    validate(&s)?;
    let row = |a, b: Option<&str>, c| {
        vec![
            Cell::I8(a),
            b.map_or(Cell::Null, |v| Cell::Utf8(v.into())),
            Cell::U8(c),
        ]
    };
    let expected = vec![
        row(2, None, 4),
        row(-1, Some("a"), 2),
        row(-1, Some("a"), 1),
        row(1, Some("a"), 0),
        row(0, Some("b"), 3),
    ];
    let mut actual = expected.clone();
    actual.rotate_right(2);
    sort(&s, &mut actual);
    assert_eq!(actual, expected);
    Ok(())
}

#[test]
fn authenticated_but_incompatible_directory_is_rejected() {
    let descriptor = schema(&["u8"]);
    for (field, value) in [(0, b'X'), (8, 2), (12, 2), (16, 8)] {
        let mut frame = payload(1, 7, &[1, 42]);
        frame[field] = value;
        let digest = blake3::Hasher::new()
            .update(&frame[..21])
            .update(&frame[53..])
            .finalize();
        frame[21..53].copy_from_slice(digest.as_bytes());
        assert!(matches!(
            pages::decode(&descriptor, &frame),
            Err(Error::Corrupt)
        ));
    }
}

#[test]
fn page_and_input_limits_include_offsets_and_utf8_data() -> Result<()> {
    let s = schema(&["utf8"]);
    let max = MAX_BYTES - 70;
    let group = [vec![Cell::Utf8("s".repeat(max + 1))]];
    assert!(matches!(encode(&s, &group), Err(Error::ContractMismatch)));
    drop(group);
    let mut frame = payload(1, 15, &[1]);
    frame.extend(0u64.to_le_bytes());
    frame.extend((max as u64).to_le_bytes());
    frame.resize(MAX_BYTES, b'x');
    for extra in [0, 1] {
        frame.resize(MAX_BYTES + extra, b'x');
        frame[17..21]
            .copy_from_slice(&u32::try_from(MAX_BYTES + extra - 53).unwrap().to_le_bytes());
        frame[62..70].copy_from_slice(&((max + extra) as u64).to_le_bytes());
        let hash = blake3::Hasher::new()
            .update(&frame[..21])
            .update(&frame[53..])
            .finalize();
        frame[21..53].copy_from_slice(hash.as_bytes());
        assert_eq!(pages::decode(&s, &frame).is_ok(), extra == 0);
    }
    let small = [vec![Cell::Utf8("ą".to_owned())]];
    assert_eq!(encoded_size(&s, &small)?, 72);
    Ok(())
}

#[test]
fn stream_order_handles_null_boundaries_and_variable_keys() -> Result<()> {
    for (name, value) in [
        ("bool", Cell::Bool(true)),
        ("utf8", Cell::Utf8("ok".into())),
        ("binary", Cell::Binary(vec![1])),
        ("i64", Cell::I64(-8)),
    ] {
        let s = schema(&["bool", name]);
        let mut frame = FrameBatch::default();
        let mut last = vec![];
        for v in [Cell::Null, value.clone(), Cell::Null] {
            let input = vec![vec![Cell::Bool(false), v.clone()]; 2];
            let encoded = encode(&s, &input)?;
            frame.load(&s, &encoded)?;
            let b = frame.batch(&encoded)?;
            FrameBatch::verify_order(&b.data, &[0], &mut vec![])?;
            FrameBatch::verify_order(&b.data, &[1], &mut vec![])?;
            let check = FrameBatch::verify_order(&b.data, &[0, 1], &mut last);
            if v == Cell::Null && last[1] == value {
                assert!(matches!(check, Err(Error::ContractMismatch)));
            } else {
                check?;
            }
        }
        let mut input = vec![vec![Cell::Bool(false), value]; 2];
        input[1][1] = Cell::Null;
        let encoded = encode(&s, &input)?;
        frame.load(&s, &encoded)?;
        let b = frame.batch(&encoded)?;
        assert!(matches!(
            FrameBatch::verify_order(&b.data, &[1], &mut vec![]),
            Err(Error::ContractMismatch)
        ));
    }
    Ok(())
}

#[test]
fn stream_aligned_and_unaligned_numbers_have_the_same_values() -> Result<()> {
    use zerocopy::IntoBytes;
    let s = schema(&["u64", "i64"]);
    let rows = vec![vec![Cell::U64(7), Cell::I64(-9)]; 16];
    let encoded = encode(&s, &rows)?;
    let mut storage = vec![0u128; encoded.len().div_ceil(16) + 1];
    let mut frame = FrameBatch::default();
    for shift in 0..16 {
        let payload = &mut storage.as_mut_bytes()[shift..shift + encoded.len()];
        payload.copy_from_slice(&encoded);
        frame.load(&s, payload)?;
        let b = frame.batch(payload)?;
        assert_eq!(materialize(&b.data)?, rows);
        let Values::U64(values) = b.data.columns[0].values else {
            panic!()
        };
        if cfg!(target_endian = "little") {
            assert_eq!(
                payload.as_ptr_range().contains(&values.as_ptr().cast()),
                shift % align_of::<u64>() == 0
            );
        }
    }
    Ok(())
}
