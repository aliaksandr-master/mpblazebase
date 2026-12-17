use super::*;
use crate::{
    engine::{
        ViewFunctions, ViewValue,
        named::{binding, parser},
        tests::trades,
    },
    query::Order,
    views::Functions,
};

fn parameterized(name: &str, parameter: &str) -> DataType {
    DataType {
        name: name.into(),
        parameters: vec![parameter.into()],
    }
}

fn schema() -> Record {
    let mut schema = trades::options().schema;
    for (id, name, data_type, nullable) in [
        (3, "ts", parameterized("timestamp", "ns"), false),
        (4, "price", parameterized("decimal", "8"), true),
        (5, "volume", plain("u64"), true),
        (6, "ratio", plain("f64"), false),
    ] {
        schema.fields.push(Field {
            id,
            name: name.into(),
            data_type,
            nullable,
            ..schema.fields[0].clone()
        });
    }
    schema
}

fn plan(schema: &Record, body: &str) -> Result<Plan> {
    let source = format!("generation=1\n[views.v]\n{body}");
    let (_, mut plans) = parser::parse(schema, &source)?;
    let plan = plans.remove("v").ok_or(Error::InvalidSchema)?;
    binding::validate(schema, &plan)?;
    Ok(plan)
}

const BARS: &str = r#"
    parameters = { min = "i64", width = "duration_ns" }
    group_by = ["trade_id", "time_bucket(ts, :width)"]
    order = ["ts", "trade_id"]
    filter = "price_ticks > :min"
    select = ["open(price, ts)", "high(price)", "low(price)", "close(price,ts)",
              "sum(volume)", "mean(price)", "min(price)", "max(price)", "count(*)", "count(price)"]
"#;

#[test]
fn bind_grouped_inputs_in_declaration_order() -> Result<()> {
    let schema = schema();
    let bars = plan(&schema, BARS)?;
    assert!(bars.definition.aggregate);
    assert!(matches!(&bars.group_by[0], Expr::Field { id: 1, .. }));
    assert!(
        matches!(&bars.group_by[1], Expr::Call { function, args, data_type }
        if function == "time_bucket" && timestamp(data_type) &&
        matches!(&args[..], [Expr::Field {id:3,..}, Expr::Parameter(name)] if name == "width"))
    );
    assert_eq!(bars.definition.expressions.len(), 10);
    for (expr, (name, ids, output)) in bars.definition.expressions.iter().zip([
        ("open", vec![4, 3], parameterized("decimal", "8")),
        ("high", vec![4], parameterized("decimal", "8")),
        ("low", vec![4], parameterized("decimal", "8")),
        ("close", vec![4, 3], parameterized("decimal", "8")),
        ("sum", vec![5], plain("i128")),
        ("mean", vec![4], parameterized("decimal", "14")),
        ("min", vec![4], parameterized("decimal", "8")),
        ("max", vec![4], parameterized("decimal", "8")),
        ("count", vec![], plain("u64")),
        ("count", vec![4], plain("u64")),
    ]) {
        let Expr::Call {
            function,
            args,
            data_type,
        } = expr
        else {
            panic!("expected aggregate")
        };
        assert_eq!(function, name);
        assert_eq!(data_type, &output);
        assert_eq!(args.len(), ids.len());
        for (arg, expected) in args.iter().zip(ids) {
            assert!(matches!(arg, Expr::Field {id, ..} if *id == expected));
        }
    }
    for ns in [1, 60_000_000_000, i64::MAX.cast_unsigned()] {
        let width = ViewValue::duration_ns(ns);
        assert_eq!(width, [&[4][..], &ns.to_le_bytes()].concat());
        let args = [ViewValue::signed(-3), width];
        assert!(matches!(
            binding::query(&schema, &bars, &args),
            Err(Error::Unsupported)
        ));
        let (query, intervals) = binding::input(&schema, &bars, &args)?;
        assert_eq!(intervals, [0, ns]);
        assert_eq!(query.projection, [1, 3, 4, 5]);
        assert!(matches!(query.order, Order::By(keys) if keys == bars.order));
        assert!(matches!(query.filter, Some(Expr::Call { args, .. })
            if matches!(&args[1], Expr::Literal { value, .. } if value == &(-3_i64).to_le_bytes())));
    }
    Ok(())
}

#[test]
fn duration_requires_exact_type_encoding_and_range() -> Result<()> {
    let schema = schema();
    let bars = plan(&schema, BARS)?;
    for width in [
        ViewValue::duration_ns(0),
        ViewValue::duration_ns(1 << 63),
        ViewValue::duration_ns(u64::MAX),
        ViewValue::unsigned(1),
        ViewValue::signed(1),
        vec![4; 8],
        vec![4; 10],
        vec![],
    ] {
        assert!(binding::input(&schema, &bars, &[ViewValue::signed(1), width]).is_err());
    }
    assert!(binding::input(&schema, &bars, &[ViewValue::signed(1)]).is_err());
    assert!(binding::input(&schema, &bars, &[]).is_err());
    assert!(
        binding::input(
            &schema,
            &bars,
            &[ViewValue::duration_ns(1), ViewValue::duration_ns(1)]
        )
        .is_err()
    );
    Ok(())
}

#[test]
fn scalar_counts_project_one_field_and_keep_row_views_distinct() -> Result<()> {
    let schema = schema();
    let ordinary = plan(&schema, "select=['trade_id']")?;
    assert!(binding::input(&schema, &ordinary, &[]).is_err());
    assert!(matches!(
        plan(&schema, "select=['trade_id']\nparameters={d='duration_ns'}"),
        Err(Error::Unsupported)
    ));
    let count = plan(&schema, "select=['count(*)']")?;
    let (query, intervals) = binding::input(&schema, &count, &[])?;
    assert_eq!(intervals, Vec::<u64>::new());
    assert_eq!(query.projection, [1]);
    let grouped = plan(
        &schema,
        "select=['count(*)']\ngroup_by=['ts','price_ticks']",
    )?;
    let (query, intervals) = binding::input(&schema, &grouped, &[])?;
    assert_eq!(intervals, [0, 0]);
    assert_eq!(query.projection, [3, 2]);
    Ok(())
}

#[test]
fn repeated_buckets_share_a_field_and_bind_distinct_intervals() -> Result<()> {
    let schema = schema();
    let grouped = plan(
        &schema,
        r#"
        parameters = { long = "duration_ns", short = "duration_ns" }
        group_by = ["time_bucket(ts,:short)", "trade_id", "time_bucket(ts,:long)"]
        select = ["sum(price_ticks)", "count(trade_id)"]
    "#,
    )?;
    let (query, intervals) = binding::input(
        &schema,
        &grouped,
        &[ViewValue::duration_ns(60), ViewValue::duration_ns(5)],
    )?;
    assert_eq!(query.projection, [3, 1, 2]);
    assert_eq!(intervals, [5, 0, 60]);
    Ok(())
}

#[test]
fn signatures_enforce_scales_and_argument_arity() -> Result<()> {
    let decimal = |s| parameterized("decimal", s);
    let resolve = |name, args: &[DataType]| ViewFunctions.result_type(name, args);
    assert_eq!(resolve("sum", &[decimal("0")])?, decimal("0"));
    assert_eq!(resolve("mean", &[decimal("32")])?, decimal("38"));
    assert_eq!(resolve("mean", &[plain("i64")])?, decimal("6"));
    assert_eq!(resolve("count", &[])?, plain("u64"));
    for bad in [
        decimal("33"),
        decimal("39"),
        decimal("01"),
        plain("f32"),
        plain("i128"),
    ] {
        assert!(resolve("mean", &[bad]).is_err());
    }
    for name in [
        "open",
        "close",
        "sum",
        "min",
        "high",
        "max",
        "low",
        "mean",
        "time_bucket",
    ] {
        assert!(resolve(name, &[]).is_err());
        assert!(resolve(name, &[plain("u64"), plain("u64")]).is_err());
    }
    assert!(resolve("count", &[plain("f64")]).is_err());
    Ok(())
}

#[test]
fn reject_unsupported_or_malformed_definitions_before_scanning() {
    let schema = schema();
    for select in [
        "mean(ratio)",
        "count(ratio)",
        "count(ts)",
        "count()",
        "sum(*)",
        "sum(price,ts)",
        "sum(price, ts, ts)",
        "open(price)",
        "close(price,ts)",
        "sum(missing)",
        "high(min(price))",
        "avg(price)",
        "time_bucket(ts,:width)",
        "sum(price) + 1",
        "sum(price)','trade_id",
        "trade_id','sum(price)",
    ] {
        assert!(
            plan(&schema, &format!("select=['{select}']")).is_err(),
            "{select}"
        );
    }
    for extra in [
        "group_by=[]",
        "group_by=[42]",
        "group_by=['ratio']",
        "group_by=['volume']",
        "group_by=['price']",
        "group_by=['sum(price_ticks)']",
        "group_by=['time_bucket(ts)']",
        "group_by=['time_bucket(ts, 10)']",
        "group_by=['time_bucket(ts, :width)']",
        "group_by=['time_bucket(ts, :width, :x)']",
        "parameters={d='duration_ns'}",
        "parameters={d='duration_ns'}\nfilter='trade_id = :d'",
        "parameters={d='u64'}\ngroup_by=['time_bucket(ts,:d)']",
        "parameters={d='duration_ns'}\ngroup_by=['time_bucket(price_ticks,:d)']",
    ] {
        assert!(
            plan(&schema, &format!("select=['count(*)']\n{extra}")).is_err(),
            "{extra}"
        );
    }
    for body in [
        "select=['trade_id']\ngroup_by=['trade_id']",
        "select=['sum(price)',1]",
        "select=['close(price, ts)']\norder=['trade_id','ts']",
        "select=['open(price, trade_id)']\norder=['trade_id']",
    ] {
        assert!(plan(&schema, body).is_err(), "{body}");
    }
    let mut modified = schema.clone();
    modified.fields[2].nullable = true;
    assert!(plan(&modified, BARS).is_err());
    assert!(plan(&modified, "select=['open(price, ts)']\norder=['ts']").is_err());
    modified.fields[5].data_type = plain("binary");
    assert!(plan(&modified, "select=['count(*)']").is_err());
    assert!(plan(&modified, "select=['trade_id']").is_ok());
}

#[test]
fn group_and_aggregate_limits_are_inclusive() -> Result<()> {
    let schema = schema();
    let body = |keys, functions| {
        format!(
            "select=[{}]\ngroup_by=[{}]",
            "'count(*)',".repeat(functions),
            "'trade_id',".repeat(keys)
        )
    };
    plan(&schema, &body(16, 32))?;
    assert!(plan(&schema, &body(17, 1)).is_err());
    assert!(plan(&schema, &body(1, 33)).is_err());
    Ok(())
}

#[test]
fn recheck_typed_calls_and_dependencies() -> Result<()> {
    let schema = schema();
    let bars = plan(&schema, BARS)?;
    let reject = |edit: fn(&mut Plan)| {
        let mut bad = bars.clone();
        edit(&mut bad);
        assert!(binding::validate(&schema, &bad).is_err());
    };
    reject(|p| p.group_by.resize(17, p.group_by[0].clone()));
    reject(|p| p.group_by[1] = Expr::Parameter("width".into()));
    reject(|p| p.definition.expressions[0] = p.group_by[1].clone());
    reject(|p| {
        if let Expr::Call { args, .. } = &mut p.group_by[1] {
            args.clear();
        }
    });
    reject(|p| {
        if let Expr::Call { data_type, .. } = &mut p.group_by[1] {
            *data_type = plain("i64");
        }
    });
    reject(|p| {
        if let Expr::Call { data_type, .. } = &mut p.definition.expressions[0] {
            *data_type = plain("i128");
        }
    });
    reject(|p| {
        if let Expr::Call { args, .. } = &mut p.definition.expressions[0] {
            args[0] = Expr::Parameter("min".into());
        }
    });
    reject(|p| {
        if let Expr::Call { args, .. } = &mut p.definition.expressions[0] {
            args[0] = Expr::Field {
                id: 4,
                data_type: plain("i64"),
            };
        }
    });
    Ok(())
}
