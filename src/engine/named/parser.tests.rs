use super::*;
use crate::engine::tests::trades;

const BASE: &str = "generation=1\n[views.v]\nselect=['trade_id']\n";

#[test]
fn plan_retains_schema_types_and_positional_parameter_order() -> Result<()> {
    let mut schema = trades::options().schema;
    schema.contract_hash = vec![3; 32];
    schema.fields[1].name = "price".into();
    schema.fields[1].data_type = DataType {
        name: "decimal".into(),
        parameters: vec!["8".into()],
    };
    let (version, plans) = parse(
        &schema,
        r#"
        generation = 9223372036854775807
        [views.above_price]
        parameters = { minimum = "decimal(20,8)", _id2 = "u64" }
        select = ["price", "trade_id"]
        filter = "  price   > :minimum AND trade_id != :_id2  "
        order = ["trade_id", "price"]
        [views.all]
        select = ["trade_id"]
        "#,
    )?;
    assert_eq!(version, i64::MAX.cast_unsigned());
    assert_eq!(plans.len(), 2);
    let plan = &plans["above_price"];
    assert_eq!(plan.definition.name, "above_price");
    assert!(matches!(
        plan.definition.update_mode,
        UpdateMode::Synchronous
    ));
    assert!(!plan.definition.aggregate);
    assert!(plan.group_by.is_empty());
    assert!(plan.view_hash.is_empty() && plan.functions_hash.is_empty());
    assert_eq!(plan.contract_hash, schema.contract_hash);
    assert_eq!(plan.parameters.len(), 2);
    assert_eq!(plan.parameters[0].name, "minimum");
    assert_eq!(plan.parameters[0].data_type.name, "decimal");
    assert_eq!(plan.parameters[0].data_type.parameters, ["20", "8"]);
    assert_eq!(plan.parameters[1].name, "_id2");
    assert_eq!(plan.parameters[1].data_type, schema.fields[0].data_type);
    assert!(matches!(
        plan.definition.expressions.as_slice(),
        [Expr::Field { id: 2, data_type }, Expr::Field { id: 1, .. }]
            if data_type == &schema.fields[1].data_type
    ));
    assert_eq!(plan.order.len(), 2);
    for (column, field) in plan.order.iter().zip(&schema.fields) {
        assert_eq!(column.field, field.id);
        assert_eq!(column.direction, Direction::Ascending);
    }
    let Some(Expr::Call {
        function,
        args,
        data_type,
    }) = &plan.filter
    else {
        panic!("missing conjunction");
    };
    assert_eq!(function, "and");
    assert_eq!(data_type.name, "bool");
    assert_eq!(data_type.parameters, Vec::<String>::new());
    assert_eq!(args.len(), 2);
    for (term, op, field, parameter) in [
        (&args[0], "gt", &schema.fields[1], "minimum"),
        (&args[1], "ne", &schema.fields[0], "_id2"),
    ] {
        let Expr::Call {
            function,
            args,
            data_type: result,
        } = term
        else {
            panic!("missing comparison");
        };
        assert_eq!(function, op);
        assert_eq!(result, data_type);
        assert!(matches!(
            args.as_slice(),
            [Expr::Field { id, data_type }, Expr::Parameter(name)]
                if *id == field.id && data_type == &field.data_type && name == parameter
        ));
    }
    let all = &plans["all"];
    assert!(all.parameters.is_empty() && all.order.is_empty() && all.filter.is_none());
    Ok(())
}

#[test]
fn integer_filters_use_field_width_and_signedness() -> Result<()> {
    let schema = trades::options().schema;
    for (filter, op, bytes, field) in [
        (
            "trade_id = 18446744073709551615",
            "eq",
            u64::MAX.to_le_bytes(),
            0,
        ),
        ("trade_id >= 0", "ge", 0_u64.to_le_bytes(), 0),
        (
            "price_ticks < -9223372036854775808",
            "lt",
            i64::MIN.to_le_bytes(),
            1,
        ),
        (
            "price_ticks <= 9223372036854775807",
            "le",
            i64::MAX.to_le_bytes(),
            1,
        ),
    ] {
        let (_, plans) = parse(&schema, &format!("{BASE}filter='{filter}'"))?;
        let Some(Expr::Call { function, args, .. }) = &plans["v"].filter else {
            panic!("missing comparison");
        };
        assert_eq!(function, op);
        assert!(matches!(
            args.as_slice(),
            [Expr::Field { .. }, Expr::Literal { data_type, value }]
                if data_type == &schema.fields[field].data_type && value == &bytes
        ));
    }
    Ok(())
}

#[test]
fn rejects_unknown_or_malformed_sections_without_partial_plans() {
    let schema = trades::options().schema;
    for source in [
        "",
        "generation=1",
        "[views.v]\nselect=['trade_id']",
        "generation=0\n[views.v]\nselect=['trade_id']",
        "generation=-1\n[views.v]\nselect=['trade_id']",
        "generation=1\nviews=42",
        "generation=1\n[views]",
        "generation=1\n[views]\nv='hello'",
        "generation=1\n[views.v]",
        "generation=1\n[views.v]\nselect=[]",
        "generation=1\n[views.v]\nselect='trade_id'",
        "generation=1\n[views.v]\nselect=[1]",
        "generation=1\n[views.v]\nselect=['trade_id','trade_id']",
    ] {
        assert!(parse(&schema, source).is_err(), "{source}");
    }
    assert!(matches!(
        parse(&schema, &format!("hints={{}}\n{BASE}")),
        Err(Error::Unsupported)
    ));
    for extra in [
        "select=['trade_id']",
        "[views.v]",
        "[views.other]\nselect=['bad']",
        "[views.'']\nselect=['trade_id']",
        "[views.1abc]\nselect=['trade_id']",
        "[views.'é']\nselect=['trade_id']",
        "[views.a-b]\nselect=['trade_id']",
        "parameters=[]",
        "parameters={a=0}",
        "parameters={p='i64', p='u64'}",
        "parameters={a-b='u64'}",
        "order=['trade_id','trade_id']",
        "order=[]",
        "order=['trade_id DESC']",
        "order=['missing']",
        "filter=1",
        "group_by=[]",
        "aggregate=true",
        "typo=4",
    ] {
        assert!(
            parse(&schema, &format!("{BASE}{extra}")).is_err(),
            "{extra}"
        );
    }
}

#[test]
fn addressable_fields_must_have_identifier_names_even_when_present_in_the_schema() {
    let mut schema = trades::options().schema;
    for name in ["_price8", "trade-id", "0price", "Δ", &"x".repeat(129)] {
        schema.fields[1].name = name.into();
        let valid = name == "_price8";
        for source in [
            format!("generation=1\n[views.v]\nselect=['{name}']"),
            format!("{BASE}order=['{name}']"),
            format!("{BASE}filter='{name} = 1'"),
        ] {
            assert_eq!(parse(&schema, &source).is_ok(), valid, "{source}");
        }
    }
}

#[test]
fn parameter_types_are_exact_and_bounded() -> Result<()> {
    let schema = trades::options().schema;
    for kind in ["decimal(1,0)", "decimal(38,38)", "decimal(38,0)", "i64"] {
        let (_, plans) = parse(&schema, &format!("{BASE}parameters={{p='{kind}'}}"))?;
        let parameter = &plans["v"].parameters[0];
        assert_eq!(parameter.name, "p");
        if kind == "i64" {
            assert_eq!(parameter.data_type, schema.fields[1].data_type);
        }
    }
    for kind in [
        "",
        "bool",
        "decimal",
        "decimal(0,0)",
        "decimal(1,2)",
        "decimal(39,1)",
        "decimal(999,1)",
        "decimal(01,0)",
        "decimal(+1,0)",
        "decimal(1,-1)",
        "decimal(1, 0)",
        "decimal(1,00)",
        "decimal(1)",
        "decimal(1,0,0)",
        "decimal(1,0)x",
    ] {
        let source = format!("{BASE}parameters={{p='{kind}'}}");
        assert!(parse(&schema, &source).is_err(), "{kind}");
    }
    Ok(())
}

#[test]
fn malformed_predicates_never_turn_into_unfiltered_scans() {
    let mut schema = trades::options().schema;
    for filter in [
        "",
        "   ",
        "trade_id",
        "trade_id >",
        "trade_id = 2 AND",
        "trade_id>:id",
        "trade_id = 1 OR price_ticks > 2",
        "trade_id = 1 and trade_id = 1",
        "trade_id > 4 extra",
        "trade_id == 42",
        "trade_id > :missing",
        "trade_id = :",
        "missing = 1",
        "unknown(trade_id) = 1",
        "trade_id = -1",
        "trade_id = 18446744073709551616",
        "price_ticks > -9223372036854775809",
        "price_ticks = 9223372036854775808",
        "price_ticks < 0.1",
    ] {
        assert!(
            parse(&schema, &format!("{BASE}filter='{filter}'")).is_err(),
            "{filter}"
        );
    }
    schema.fields[1].data_type.name = "decimal".into();
    schema.fields[1].data_type.parameters = vec!["8".into()];
    assert!(parse(&schema, &format!("{BASE}filter='price_ticks = 1'")).is_err());
}

#[test]
fn document_and_identifier_limits_are_inclusive() -> Result<()> {
    let schema = trades::options().schema;
    let mut source = BASE.replace("views.v", &format!("views.{}", "a".repeat(128)));
    source.push('#');
    source.extend(std::iter::repeat_n('x', MAX_CONFIG_BYTES - source.len()));
    parse(&schema, &source)?;
    source.push('x');
    assert!(matches!(parse(&schema, &source), Err(Error::Unsupported)));
    let long = BASE.replace("views.v", &format!("views.{}", "a".repeat(129)));
    assert!(parse(&schema, &long).is_err());
    let deep = format!("{BASE}order={}{}", "[".repeat(1024), "]".repeat(1024));
    assert!(parse(&schema, &deep).is_err());
    Ok(())
}

#[test]
fn count_limits_are_inclusive() {
    let mut schema = trades::options().schema;
    let mut names = Vec::new();
    for id in 3..260 {
        let mut field = schema.fields[0].clone();
        field.id = id;
        field.name = format!("f{id}");
        names.push(format!("'{}'", field.name));
        schema.fields.push(field);
    }
    for (n, valid) in [(256, true), (257, false)] {
        let projection = format!("generation=1\n[views.v]\nselect=[{}]", names[..n].join(","));
        assert_eq!(parse(&schema, &projection).is_ok(), valid);
        let mut views = "generation=1\n".to_string();
        for i in 0..n {
            use std::fmt::Write;
            writeln!(views, "[views.v{i}]\nselect=['trade_id']").unwrap();
        }
        assert_eq!(parse(&schema, &views).is_ok(), valid);
    }
    for (n, valid) in [(64, true), (65, false)] {
        let params = (0..n).map(|i| format!("p{i}='u64'")).collect::<Vec<_>>();
        for extra in [
            format!("order=[{}]", names[..n].join(",")),
            format!("parameters={{{}}}", params.join(",")),
            format!("filter='{}'", vec!["trade_id = 1"; n].join(" AND ")),
        ] {
            assert_eq!(
                parse(&schema, &format!("{BASE}{extra}")).is_ok(),
                valid,
                "{extra}"
            );
        }
    }
}
