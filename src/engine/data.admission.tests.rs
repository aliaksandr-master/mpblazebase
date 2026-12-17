use super::*;
use crate::{
    accelerators::{ColumnarWriter, FileFactory, InsertOptions},
    engine::{Local, tests::trades},
    write::{Batch, Writer},
};

fn schema(names: &[&str]) -> Record {
    let mut schema = trades::options().schema;
    schema.key_fields.clear();
    schema.sort_key.clear();
    let prototype = schema.fields.remove(0);
    schema.fields = names
        .iter()
        .enumerate()
        .map(|(i, name)| {
            let mut field = prototype.clone();
            field.id = FieldId::try_from(i + 1).unwrap();
            field.name = (*name).into();
            field.data_type.name = (*name).into();
            field.nullable = true;
            field
        })
        .collect();
    schema
}

#[test]
fn fragments_match_one_canonical_page_per_field() -> Result<()> {
    let s = schema(&["i64", "binary", "utf8", "bool"]);
    let mut fragments = Vec::new();
    let mut expected = Vec::new();
    for mask in [Some(&[0xfd][..]), None, Some(&[0xf8]), Some(&[0xfa])] {
        let mut batch = ColumnarBatch {
            rows: 3,
            columns: vec![
                Column {
                    field: 1,
                    validity: mask,
                    values: Values::I64(&[-44, 99, 3]),
                },
                Column {
                    field: 2,
                    validity: mask,
                    values: Values::Binary {
                        offsets: &[0, 0, 2, 3],
                        data: b"xyz",
                    },
                },
                Column {
                    field: 3,
                    validity: mask,
                    values: Values::Utf8 {
                        offsets: &[0, 2, 3, 5],
                        data: "éxą",
                    },
                },
                Column {
                    field: 4,
                    validity: mask,
                    values: Values::Bool(&[true, true, false]),
                },
            ],
        };
        batch.columns.rotate_left(fragments.len());
        fragments.push(batch);
        for (i, (n, binary, text, flag)) in [
            (-44, "", "é", true),
            (99, "xy", "x", true),
            (3, "z", "ą", false),
        ]
        .into_iter()
        .enumerate()
        {
            expected.push(if mask.is_none_or(|m| present(m, i)) {
                vec![
                    Cell::I64(n),
                    Cell::Binary(binary.as_bytes().to_vec()),
                    Cell::Utf8(text.into()),
                    Cell::Bool(flag),
                ]
            } else {
                vec![Cell::Null; 4]
            });
        }
    }
    let plan = ColumnPlan::new(&s, fragments)?;
    let bytes = plan.encode()?;
    assert_eq!(plan.rows, 12);
    assert_eq!(plan.size, bytes.len());
    assert_eq!(bytes, encode(&s, &expected)?);
    assert_eq!(decode(&s, &bytes)?, expected);
    Ok(())
}

#[test]
fn validity_merges_preserve_prefix_and_strip_source_padding() {
    for offset in 0..16 {
        for rows in 1usize..=24 {
            let source = [0xa5, 0x4d, 0xff];
            for mask in [None, Some(&source[..rows.div_ceil(8)])] {
                let mut out = [0; 5];
                for i in 0..offset {
                    if i % 2 == 0 {
                        out[i / 8] |= 1 << (i % 8);
                    }
                }
                merge_mask(&mut out, offset, mask, rows);
                for i in 0..40 {
                    let expected = if i < offset {
                        i % 2 == 0
                    } else {
                        i < offset + rows && mask.is_none_or(|m| present(m, i - offset))
                    };
                    assert_eq!(present(&out, i), expected);
                }
            }
        }
    }
}

#[test]
fn raw_null_bytes_and_canonical_bytes_have_separate_limits() -> Result<()> {
    let s = schema(&["binary"]);
    let data = vec![b'x'; MAX_BYTES / 2];
    let offsets = [0, data.len() as u64];
    let fragment = |validity| ColumnarBatch {
        rows: 1,
        columns: vec![Column {
            field: 1,
            validity,
            values: Values::Binary {
                offsets: &offsets,
                data: &data,
            },
        }],
    };
    let null = || fragment(Some(&[0]));
    let plan = ColumnPlan::new(&s, vec![null(), null()])?;
    assert_eq!(plan.size, 12 + 41 + 1 + 3 * 8);
    assert_eq!(
        plan.encode()?,
        encode(&s, &[vec![Cell::Null], vec![Cell::Null]])?
    );
    assert!(matches!(
        ColumnPlan::new(&s, vec![null(), null(), null()]),
        Err(Error::ContractMismatch)
    ));
    assert!(matches!(
        ColumnPlan::new(&s, vec![fragment(None), fragment(None)]),
        Err(Error::ContractMismatch)
    ));
    let allowed = pages::budget(&s, 2)? - data.len();
    let tail_offsets = [0, allowed as u64];
    let tail = ColumnarBatch {
        rows: 1,
        columns: vec![Column {
            field: 1,
            validity: None,
            values: Values::Binary {
                offsets: &tail_offsets,
                data: &data[..allowed],
            },
        }],
    };
    assert_eq!(
        ColumnPlan::new(&s, vec![fragment(None), tail])?.size,
        MAX_BYTES
    );
    Ok(())
}

#[test]
fn admission_rechecks_after_encoding_and_keeps_validation_priority() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let file = Local.create_file(&temp.path().join("admission"), &trades::options())?;
    let rows = [trades::trade(2, 10)];
    let size = encoded_size(file.schema(), &rows)?;
    let result = file.publish(1, size, || {
        file.state.try_lock().unwrap().usage.bytes = 4 * MAX_BYTES;
        encode(file.schema(), &rows)
    });
    assert!(matches!(result, Err(Error::Backpressure)));
    assert_eq!(file.force_sync()?.durable, 0);
    assert!(matches!(
        file.publish(1, size, || panic!("quota must precede encoding")),
        Err(Error::Backpressure)
    ));
    file.state()?.usage.bytes = 0;
    let result = file.publish(1, size, || {
        file.shutdown()?;
        encode(file.schema(), &rows)
    });
    assert!(matches!(result, Err(Error::StaleOwner)));
    assert!(matches!(
        file.publish(1, size, || panic!("access must precede encoding")),
        Err(Error::StaleOwner)
    ));
    for invalid in [
        vec![],
        vec![Cell::Null, Cell::I64(4)],
        vec![Cell::U64(7), Cell::Bool(false)],
    ] {
        assert!(matches!(
            file.accept(Batch::durable(vec![invalid])),
            Err(Error::ContractMismatch)
        ));
    }
    let valid = || trades::columns(&[1, 2], &[1, 2]);
    for mutate in [
        |b: &mut ColumnarBatch<'_>| b.columns[0].validity = Some(&[]),
        |b: &mut ColumnarBatch<'_>| b.columns[1].validity = Some(&[1]),
        |b: &mut ColumnarBatch<'_>| b.columns[1].field = 1,
        |b: &mut ColumnarBatch<'_>| b.columns[0].field = 3,
        |b: &mut ColumnarBatch<'_>| b.rows = 0,
    ] {
        let mut invalid = valid();
        mutate(&mut invalid);
        let batch = Batch::durable(vec![valid(), invalid]);
        assert!(matches!(
            file.insert_columns(batch, &InsertOptions::default()),
            Err(Error::ContractMismatch)
        ));
    }
    Ok(())
}
