use super::*;
use crate::{
    accelerators::FileFactory,
    engine::{Local, tests::trades},
    schema::DataType,
};

fn ty(name: &str) -> DataType {
    DataType {
        name: name.into(),
        parameters: match name {
            "timestamp" => vec!["ns".into()],
            "decimal" => vec!["4".into()],
            _ => Vec::new(),
        },
    }
}

fn call(name: &str, args: Vec<Expr>) -> Expr {
    Expr::Call {
        function: name.into(),
        args,
        data_type: ty("bool"),
    }
}

fn comparison(name: &str, id: u32, kind: &str, value: &[u8]) -> Expr {
    call(
        name,
        vec![
            Expr::Field {
                id,
                data_type: ty(kind),
            },
            Expr::Literal {
                data_type: ty(kind),
                value: value.to_vec(),
            },
        ],
    )
}

#[test]
fn identity_and_literal_encodings_use_the_declared_widths() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let cases = [
        ("i8", Cell::I8(-1), vec![255]),
        ("i16", Cell::I16(-2), vec![254, 255]),
        ("i32", Cell::I32(-3), (-3_i32).to_le_bytes().to_vec()),
        ("i64", Cell::I64(i64::MIN), i64::MIN.to_le_bytes().to_vec()),
        (
            "i128",
            Cell::I128(i128::MIN),
            i128::MIN.to_le_bytes().to_vec(),
        ),
        ("u8", Cell::U8(7), vec![7]),
        ("u16", Cell::U16(258), vec![2, 1]),
        ("u32", Cell::U32(u32::MAX), vec![255; 4]),
        ("u64", Cell::U64(u64::MAX), vec![255; 8]),
        ("u128", Cell::U128(u128::MAX), vec![255; 16]),
        ("timestamp", Cell::I64(-1), vec![255; 8]),
        ("decimal", Cell::I128(-2), (-2_i128).to_le_bytes().to_vec()),
        ("bool", Cell::Bool(true), vec![1]),
        ("bool", Cell::Bool(false), vec![0]),
        ("utf8", Cell::Utf8("é".into()), vec![195, 169]),
        ("binary", Cell::Binary(vec![0, 255]), vec![0, 255]),
        ("binary", Cell::Binary(Vec::new()), vec![]),
        ("utf8", Cell::Utf8(String::new()), vec![]),
    ];
    let mut options = trades::options();
    let schema = &mut options.schema;
    schema.key_fields.clear();
    let mut cells = Vec::new();
    let mut expected = Vec::new();
    for (id, (kind, cell, bytes)) in (11..).zip(cases) {
        schema.fields.push(Field {
            id,
            name: format!("k{id}"),
            data_type: ty(kind),
            ..schema.fields[0].clone()
        });
        schema.key_fields.push(id);
        let eq = Predicate::bind(schema, &comparison("eq", id, kind, &bytes))?;
        assert!(eq.matches(std::slice::from_ref(&cell)));
        cells.push(cell);
        if matches!(kind, "binary" | "utf8") {
            expected.extend_from_slice(&u32::try_from(bytes.len()).unwrap().to_le_bytes());
        }
        expected.extend(bytes);
    }
    schema.fields.reverse();
    let file = Local.create_file(&temp.path().join("key"), &options)?;
    assert_eq!(file.encode_key(&cells)?, expected);
    assert_eq!(decode_key(file.schema(), &expected)?, cells);
    for n in 0..expected.len() {
        assert!(matches!(
            decode_key(file.schema(), &expected[..n]),
            Err(Error::ContractMismatch)
        ));
    }
    expected.push(0);
    assert!(matches!(
        decode_key(file.schema(), &expected),
        Err(Error::ContractMismatch)
    ));
    assert!(matches!(
        file.encode_key(&cells[1..]),
        Err(Error::ContractMismatch)
    ));
    for invalid in [Cell::Null, Cell::U8(255)] {
        cells[0] = invalid;
        assert!(matches!(
            file.encode_key(&cells),
            Err(Error::ContractMismatch)
        ));
    }
    Ok(())
}

#[test]
fn decoder_can_be_reused_after_a_bad_key() -> Result<()> {
    let mut schema = trades::options().schema;
    let single = KeyDecoder::new(&schema)?;
    schema.key_fields = vec![2, 1];
    let composite = KeyDecoder::new(&schema)?;
    for id in [7_u64, 42] {
        let bytes = id.to_le_bytes();
        assert_eq!(single.decode(&bytes)?, [Cell::U64(id)]);
        assert!(matches!(
            composite.decode(&bytes),
            Err(Error::ContractMismatch)
        ));
        let full = [(-1_i64).to_le_bytes(), bytes].concat();
        assert_eq!(composite.decode(&full)?, [Cell::I64(-1), Cell::U64(id)]);
        assert!(matches!(single.decode(&full), Err(Error::ContractMismatch)));
    }
    Ok(())
}

#[test]
fn malformed_keys_and_unsupported_types_fail_before_comparison() -> Result<()> {
    let mut options = trades::options();
    let schema = &mut options.schema;
    for (kind, bytes) in [
        ("utf8", vec![1, 0, 0, 0, 255]),
        ("binary", vec![255; 4]),
        ("bool", vec![2]),
    ] {
        schema.fields[0].data_type = ty(kind);
        assert!(matches!(
            decode_key(schema, &bytes),
            Err(Error::ContractMismatch)
        ));
    }
    for kind in ["f32", "f64", "unknown"] {
        schema.fields[0].data_type = ty(kind);
        let expr = comparison("eq", 1, kind, &[255; 8]);
        assert!(matches!(
            Predicate::bind(schema, &expr),
            Err(Error::Unsupported)
        ));
        assert!(matches!(
            decode_key(schema, &[255; 8]),
            Err(Error::Unsupported)
        ));
    }
    schema.key_fields = vec![3];
    assert!(matches!(decode_key(schema, &[]), Err(Error::InvalidSchema)));
    schema.key_fields.clear();
    assert!(matches!(decode_key(schema, &[]), Err(Error::Unsupported)));
    check_size(data::MAX_BYTES)?;
    assert!(matches!(
        check_size(data::MAX_BYTES + 1),
        Err(Error::Backpressure)
    ));
    Ok(())
}

#[test]
fn fast_filters_use_schema_positions_and_only_single_typed_terms() -> Result<()> {
    let schema = trades::options().schema;
    let price = || comparison("gt", 2, "i64", &i64::MIN.to_le_bytes());
    let venue = || comparison("eq", 1, "u64", &u64::MAX.to_le_bytes());
    assert!(matches!(
        Predicate::bind(&schema, &price())?.fast_filter(),
        Some(FastFilter::Greater {
            field: 1,
            threshold: i64::MIN
        })
    ));
    assert!(matches!(
        Predicate::bind(&schema, &venue())?.fast_filter(),
        Some(FastFilter::Equal {
            field: 0,
            literal: u64::MAX
        })
    ));
    for expr in [
        comparison("eq", 2, "i64", &[0; 8]),
        comparison("gt", 1, "u64", &[0; 8]),
        comparison("ge", 2, "i64", &[0; 8]),
        call("and", vec![price(), price()]),
        call("and", vec![venue(), price()]),
    ] {
        assert!(Predicate::bind(&schema, &expr)?.fast_filter().is_none());
    }
    Ok(())
}

#[test]
fn comparison_truth_tables_exclude_nulls() -> Result<()> {
    let mut schema = trades::options().schema;
    schema.fields[1].nullable = true;
    for (op, expected) in [
        ("eq", [false, true, false]),
        ("ne", [true, false, true]),
        ("lt", [true, false, false]),
        ("le", [true, true, false]),
        ("gt", [false, false, true]),
        ("ge", [false, true, true]),
    ] {
        let pred = Predicate::bind(&schema, &comparison(op, 2, "i64", &0_i64.to_le_bytes()))?;
        assert_eq!(pred.fields(), &[1]);
        assert_eq!([-1, 0, 1].map(|v| pred.matches(&[Cell::I64(v)])), expected);
        assert!(!pred.matches(&[Cell::Null]));
    }
    Ok(())
}

#[test]
fn conjunction_projects_each_field_once_in_first_use_order() -> Result<()> {
    let expr = call(
        "and",
        vec![
            comparison("gt", 2, "i64", &100_i64.to_le_bytes()),
            call(
                "and",
                vec![
                    comparison("ge", 1, "u64", &42_u64.to_le_bytes()),
                    comparison("lt", 1, "u64", &45_u64.to_le_bytes()),
                ],
            ),
            comparison("ne", 2, "i64", &125_i64.to_le_bytes()),
        ],
    );
    let pred = Predicate::bind(&trades::options().schema, &expr)?;
    assert_eq!(pred.fields(), &[1, 0]);
    for (id, price, keep) in [
        (41, 150, false),
        (42, 120, true),
        (42, 90, false),
        (43, 110, true),
        (44, 125, false),
        (45, 180, false),
    ] {
        assert_eq!(pred.matches(&[Cell::I64(price), Cell::U64(id)]), keep);
    }
    Ok(())
}

#[test]
fn bind_checks_shapes_types_parameters_and_raw_literals() {
    let mut schema = trades::options().schema;
    for expr in [
        call("or", vec![]),
        call("eq", vec![Expr::Parameter("n".into())]),
        Expr::Parameter("name".into()),
    ] {
        assert!(matches!(
            Predicate::bind(&schema, &expr),
            Err(Error::Unsupported)
        ));
    }
    let mut boolean = ty("bool");
    boolean.parameters.push("extra".into());
    for expr in [
        Expr::Call {
            function: "eq".into(),
            args: vec![],
            data_type: ty("u64"),
        },
        Expr::Call {
            function: "eq".into(),
            args: vec![],
            data_type: boolean,
        },
        call("and", vec![]),
        call("and", vec![comparison("eq", 1, "u64", &[0; 8])]),
        comparison("eq", 3, "u64", &[0; 8]),
        comparison("eq", 1, "i64", &[0; 8]),
        comparison("eq", 1, "u64", &[0; 7]),
        comparison("eq", 1, "u64", &[0; 9]),
    ] {
        assert!(matches!(
            Predicate::bind(&schema, &expr),
            Err(Error::ContractMismatch)
        ));
    }
    for (name, value) in [("bool", 2), ("utf8", 255)] {
        schema.fields[1].data_type = ty(name);
        let expr = comparison("eq", 2, name, &[value]);
        assert!(matches!(
            Predicate::bind(&schema, &expr),
            Err(Error::ContractMismatch)
        ));
    }
    schema.fields[1].data_type = ty("decimal");
    let mut other_scale = ty("decimal");
    other_scale.parameters[0] = "3".into();
    let expr = call(
        "eq",
        vec![
            Expr::Field {
                id: 2,
                data_type: ty("decimal"),
            },
            Expr::Literal {
                data_type: other_scale,
                value: vec![0; 16],
            },
        ],
    );
    assert!(matches!(
        Predicate::bind(&schema, &expr),
        Err(Error::ContractMismatch)
    ));
}

#[test]
fn bind_limits_call_depth_including_the_comparison() -> Result<()> {
    let schema = trades::options().schema;
    let term = || comparison("eq", 1, "u64", &[0; 8]);
    let mut expr = term();
    for _ in 1..32 {
        expr = call("and", vec![term(), expr]);
    }
    assert!(Predicate::bind(&schema, &expr)?.matches(&[Cell::U64(0)]));
    expr = call("and", vec![term(), expr]);
    assert!(matches!(
        Predicate::bind(&schema, &expr),
        Err(Error::Unsupported)
    ));
    Ok(())
}

#[test]
fn composite_keys_cannot_bypass_schema_checks() {
    let mut record = trades::options().schema;
    record.key_fields = vec![1, 42];
    assert!(matches!(
        KeyDecoder::new(&record),
        Err(Error::InvalidSchema)
    ));
    record.key_fields = vec![1, 2];
    record.fields[1].data_type = ty("f64");
    assert!(matches!(KeyDecoder::new(&record), Err(Error::Unsupported)));
    assert!(matches!(
        write_cell(&mut Vec::new(), &Cell::Null),
        Err(Error::ContractMismatch)
    ));
}

#[test]
fn oversized_keys_fail_before_copying_values() -> Result<()> {
    let mut spec = trades::options();
    spec.schema.fields[0].data_type = ty("binary");
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("large"), &spec)?;
    let bytes = vec![0; data::MAX_BYTES + 1];
    assert!(matches!(
        decode_key(file.schema(), &bytes),
        Err(Error::Backpressure)
    ));
    assert!(matches!(
        file.encode_key(&[Cell::Binary(bytes)]),
        Err(Error::Backpressure)
    ));
    Ok(())
}
