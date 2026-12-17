use super::*;
use crate::engine::tests::trades;

const ROWS: &str = r#"
    parameters = { minimum = "decimal(20,8)", id = "u64", type = "i64" }
    select = ["trade_id", "price", "Timestamp"]
    filter = "price > :minimum AND trade_id = :id AND price_ticks > :type"
    order = ["trade_id"]
"#;

const BARS: &str = r#"
    parameters = { width = "duration_ns" }
    group_by = ["trade_id", "time_bucket(Timestamp, :width)"]
    select = ["count(*)", "mean(price)", "open(price, Timestamp)", "sum(price_ticks)", "count(price)"]
    order = ["Timestamp"]
"#;

fn schema() -> Record {
    let mut schema = trades::options().schema;
    for (id, name, ty, param, nullable) in [
        (3, "price", "decimal", "8", true),
        (4, "Timestamp", "timestamp", "ns", false),
    ] {
        schema.fields.push(Field {
            id,
            name: name.into(),
            data_type: DataType {
                name: ty.into(),
                parameters: vec![param.into()],
            },
            nullable,
            ..schema.fields[0].clone()
        });
    }
    schema
}

fn plan(schema: &Record, body: &str) -> Result<Plan> {
    let (_, mut plans) = parser::parse(schema, &format!("generation=1\n[views.v]\n{body}"))?;
    let plan = plans.remove("v").ok_or(Error::InvalidSchema)?;
    binding::validate(schema, &plan)?;
    Ok(plan)
}

#[test]
fn positional_inputs_and_nullable_cells() -> Result<()> {
    let schema = schema();
    let plan = plan(&schema, ROWS)?;
    let generated = source(&schema, &plan)?;
    assert_eq!(generated, source(&schema, &plan)?);
    let mut remaining = generated.as_str();
    for expected in [
        "pub p_minimum: i128",
        "pub p_id: u64",
        "pub p_type: i64",
        "ViewValue::decimal(self.p_minimum, 8)",
        "ViewValue::unsigned(self.p_id)",
        "ViewValue::signed(self.p_type)",
        "pub c_trade_id: u64",
        "pub c_price: ::std::option::Option<i128>",
        "pub c_Timestamp: i64",
        "Cell::U64(c_trade_id)",
        "Cell::I128(value)",
        "Cell::Null",
        "Cell::I64(c_Timestamp)",
        "if cells.next().is_some()",
    ] {
        remaining = remaining
            .split_once(expected)
            .ok_or(Error::InvalidSchema)?
            .1;
    }
    assert_eq!(generated.matches("Cell::Null").count(), 1);
    Ok(())
}

#[test]
fn grouped_outputs_follow_the_reduction_layout() -> Result<()> {
    let schema = schema();
    let generated = source(&schema, &plan(&schema, BARS)?)?;
    for expected in [
        "pub p_width: u64",
        "ViewValue::duration_ns(self.p_width)",
        "pub c_group_0: u64",
        "pub c_group_1: i64",
        "pub c_value_0: u64",
        "pub c_value_1: ::std::option::Option<i128>",
        "pub c_value_2: ::std::option::Option<i128>",
        "pub c_value_3: ::std::option::Option<i128>",
        "pub c_value_4: u64",
    ] {
        assert!(generated.contains(expected), "{expected}");
    }
    assert_eq!(generated.matches("Cell::Null").count(), 3);
    Ok(())
}

#[test]
fn physical_projection_types() -> Result<()> {
    let mut schema = schema();
    for (ty, variant, rust) in [
        ("bool", "Bool", "bool"),
        ("i8", "I8", "i8"),
        ("i16", "I16", "i16"),
        ("i32", "I32", "i32"),
        ("i64", "I64", "i64"),
        ("i128", "I128", "i128"),
        ("u8", "U8", "u8"),
        ("u16", "U16", "u16"),
        ("u32", "U32", "u32"),
        ("u64", "U64", "u64"),
        ("u128", "U128", "u128"),
        ("f32", "F32", "f32"),
        ("f64", "F64", "f64"),
        ("binary", "Binary", "::std::vec::Vec<u8>"),
        ("utf8", "Utf8", "::std::string::String"),
    ] {
        schema.fields[1].data_type.name = ty.into();
        let generated = source(&schema, &plan(&schema, "select=['price_ticks']")?)?;
        assert!(generated.contains(&format!("pub c_price_ticks: {rust},")));
        assert!(generated.contains(&format!("Cell::{variant}(c_price_ticks)")));
        assert!(!generated.contains("ViewValue"));
    }
    Ok(())
}

#[test]
fn calling_convention_excludes_execution_policy() -> Result<()> {
    let schema = schema();
    let rows = plan(&schema, ROWS)?;
    let digest = signature(&schema, &rows)?;
    assert_eq!(digest.len(), 32);
    let mut changed = rows.clone();
    changed.order.clear();
    changed.filter = None;
    changed.view_hash = vec![1; 32];
    changed.functions_hash = vec![2; 32];
    assert_eq!(signature(&schema, &changed)?, digest);
    for change in [
        |p: &mut Plan| p.definition.name.push('x'),
        |p: &mut Plan| p.parameters.swap(1, 2),
        |p: &mut Plan| p.parameters[0].name.push('x'),
        |p: &mut Plan| p.parameters[0].data_type.parameters[0] = "21".into(),
        |p: &mut Plan| p.parameters[0].data_type.parameters[1] = "7".into(),
        |p: &mut Plan| p.parameters[1].data_type.name = "i64".into(),
        |p: &mut Plan| p.definition.expressions.swap(1, 2),
    ] {
        let mut changed = rows.clone();
        change(&mut changed);
        assert_ne!(signature(&schema, &changed)?, digest);
    }
    let mut changed = schema.clone();
    changed.fields[2].nullable = false;
    assert_ne!(signature(&changed, &rows)?, digest);
    changed.fields[2].nullable = true;
    changed.fields[2].name.push('x');
    assert_ne!(signature(&changed, &rows)?, digest);
    let mut changed = schema.clone();
    changed.fields[2].id = 10;
    assert_ne!(signature(&changed, &plan(&changed, ROWS)?)?, digest);
    Ok(())
}

#[test]
fn aggregate_arguments_and_group_identity_are_signed() -> Result<()> {
    let schema = schema();
    let bars = plan(&schema, BARS)?;
    let digest = signature(&schema, &bars)?;
    for (from, to) in [
        ("open", "close"),
        ("count(*)", "count(price)"),
        ("sum(price_ticks)", "sum(trade_id)"),
        ("trade_id", "price_ticks"),
        (
            "time_bucket(Timestamp, :width)",
            "time_bucket(Timestamp, :width)\", \"price_ticks",
        ),
    ] {
        let revised = plan(&schema, &BARS.replace(from, to))?;
        assert_ne!(signature(&schema, &revised)?, digest);
    }
    Ok(())
}

#[test]
fn reject_injected_colliding_or_unresolvable_inputs() -> Result<()> {
    let schema = schema();
    let rows = plan(&schema, ROWS)?;
    for name in ["", "x); }", "x\n#[cfg(test)]", "а", "r#match"] {
        let mut changed = rows.clone();
        changed.parameters[0].name = name.into();
        assert!(matches!(
            source(&schema, &changed),
            Err(Error::InvalidSchema)
        ));
        let mut changed = schema.clone();
        changed.fields[2].name = name.into();
        assert!(matches!(source(&changed, &rows), Err(Error::InvalidSchema)));
    }
    let mut changed = rows.clone();
    changed.parameters.push(rows.parameters[0].clone());
    assert!(matches!(
        source(&schema, &changed),
        Err(Error::InvalidSchema)
    ));
    let mut changed = rows.clone();
    changed
        .definition
        .expressions
        .push(rows.definition.expressions[0].clone());
    assert!(matches!(
        source(&schema, &changed),
        Err(Error::InvalidSchema)
    ));
    for invalid in ["bogus", "u64);"] {
        let mut changed = rows.clone();
        changed.parameters[0].data_type.name = invalid.into();
        assert!(source(&schema, &changed).is_err());
    }
    let mut changed = rows.clone();
    changed.parameters[0].data_type.parameters[1] = "8);".into();
    assert!(source(&schema, &changed).is_err());
    let mut changed = rows.clone();
    changed.definition.expressions[0] = Expr::Parameter("id".into());
    assert!(signature(&schema, &changed).is_err());
    assert!(source(&schema, &changed).is_err());
    let mut changed = schema.clone();
    changed.fields.remove(0);
    assert!(signature(&changed, &rows).is_err());
    assert!(source(&changed, &rows).is_err());
    let mut bars = plan(&schema, BARS)?;
    if let Expr::Call { data_type, .. } = &mut bars.definition.expressions[0] {
        data_type.name = "bogus".into();
    }
    assert!(source(&schema, &bars).is_err());
    bars.definition.expressions = rows.definition.expressions;
    assert!(source(&schema, &bars).is_err());
    Ok(())
}
