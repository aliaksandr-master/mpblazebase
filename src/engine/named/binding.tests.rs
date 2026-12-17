use super::*;
use crate::{
    engine::{Cell, tests::trades},
    schema::SortKey,
    views::Definition,
};

fn ty(name: &str, parameters: &[&str]) -> DataType {
    DataType {
        name: name.into(),
        parameters: parameters.iter().map(|s| (*s).into()).collect(),
    }
}

fn field(id: u32, data_type: DataType) -> Expr {
    Expr::Field { id, data_type }
}

fn call(name: &str, args: Vec<Expr>) -> Expr {
    Expr::Call {
        function: name.into(),
        args,
        data_type: boolean(),
    }
}

fn plan() -> Plan {
    let id = field(1, ty("u64", &[]));
    let price = field(2, ty("i64", &[]));
    Plan {
        definition: Definition {
            name: "above".into(),
            expressions: vec![price.clone(), id.clone()],
            update_mode: UpdateMode::Synchronous,
            aggregate: false,
        },
        parameters: vec![
            Parameter {
                name: "id".into(),
                data_type: ty("u64", &[]),
            },
            Parameter {
                name: "minimum".into(),
                data_type: ty("i64", &[]),
            },
        ],
        filter: Some(call(
            "and",
            vec![
                call("gt", vec![price, Expr::Parameter("minimum".into())]),
                call("eq", vec![id.clone(), Expr::Parameter("id".into())]),
                call(
                    "ne",
                    vec![
                        id,
                        Expr::Literal {
                            data_type: ty("u64", &[]),
                            value: 4_u64.to_le_bytes().to_vec(),
                        },
                    ],
                ),
            ],
        )),
        group_by: vec![],
        order: vec![SortKey {
            field: 1,
            direction: Direction::Ascending,
        }],
        view_hash: vec![],
        functions_hash: vec![],
        contract_hash: vec![],
    }
}

#[test]
fn declaration_order_is_independent_of_use_and_projection_order() -> Result<()> {
    let schema = trades::options().schema;
    let plan = plan();
    validate(&schema, &plan)?;
    let id = ViewValue::unsigned(u64::MAX);
    let minimum = ViewValue::signed(i64::MIN);
    assert_eq!(id, [&[3][..], &u64::MAX.to_le_bytes()].concat());
    assert_eq!(minimum, [&[2][..], &i64::MIN.to_le_bytes()].concat());
    let bound = query(&schema, &plan, &[id.clone(), minimum.clone()])?;
    assert_eq!(bound.projection, [2, 1]);
    assert!(matches!(bound.order, Order::By(ref keys) if keys == &plan.order));
    assert!(bound.limit.is_none() && bound.index.is_none() && bound.range.is_none());
    let pred = Predicate::bind(&schema, &bound.filter.ok_or(Error::ContractMismatch)?)?;
    assert!(pred.matches(&[Cell::I64(-1), Cell::U64(u64::MAX)]));
    assert!(!pred.matches(&[Cell::I64(i64::MIN), Cell::U64(u64::MAX)]));
    assert!(!pred.matches(&[Cell::I64(-1), Cell::U64(0)]));
    for args in [
        vec![],
        vec![id.clone()],
        vec![id.clone(), minimum.clone(), id.clone()],
        vec![minimum.clone(), id.clone()],
        vec![vec![], minimum.clone()],
        vec![id.clone(), vec![2; 8]],
        vec![vec![3; 10], minimum.clone()],
        vec![vec![4; 9], minimum.clone()],
        vec![id.clone(), vec![3; 9]],
    ] {
        assert!(matches!(
            query(&schema, &plan, &args),
            Err(Error::ContractMismatch)
        ));
    }
    let bound = query(&schema, &plan, &[ViewValue::unsigned(4), minimum])?;
    assert!(
        !Predicate::bind(&schema, &bound.filter.ok_or(Error::ContractMismatch)?)?
            .matches(&[Cell::I64(0), Cell::U64(4)])
    );
    Ok(())
}

#[test]
fn decimal_precision_is_checked_before_lowering_to_the_field_scale() -> Result<()> {
    let mut schema = trades::options().schema;
    let mut plan = plan();
    plan.order.clear();
    let decimal = ty("decimal", &["8"]);
    schema.fields[1].data_type = decimal.clone();
    let price = field(2, decimal);
    plan.definition.expressions = vec![price.clone()];
    plan.filter = Some(call("gt", vec![price, Expr::Parameter("minimum".into())]));
    plan.parameters = vec![Parameter {
        name: "minimum".into(),
        data_type: ty("decimal", &["20", "8"]),
    }];
    validate(&schema, &plan)?;
    let bind = |n| query(&schema, &plan, &[ViewValue::decimal(n, 8)]);
    let base = 10_i128.pow(20);
    for n in [base - 1, 0, 1 - base] {
        let bound = bind(n)?;
        assert!(matches!(bound.order, Order::Ascending));
        let pred = Predicate::bind(&schema, &bound.filter.ok_or(Error::ContractMismatch)?)?;
        assert!(pred.matches(&[Cell::I128(n + 1)]));
        assert!(!pred.matches(&[Cell::I128(n)]));
        assert!(!pred.matches(&[Cell::Null]));
    }
    for n in [base, -base, i128::MIN, i128::MAX] {
        assert!(matches!(bind(n), Err(Error::ContractMismatch)));
    }
    let encoded = ViewValue::decimal(-3, 8);
    assert_eq!(encoded, [&[1, 8][..], &(-3_i128).to_le_bytes()].concat());
    for value in [
        vec![],
        vec![1, 8],
        vec![1; 18],
        ViewValue::signed(10),
        ViewValue::decimal(10, 7),
        ViewValue::decimal(10, 9),
        encoded[..17].to_vec(),
        [encoded.clone(), vec![0]].concat(),
        [vec![2], encoded[1..].to_vec()].concat(),
    ] {
        assert!(matches!(
            query(&schema, &plan, &[value]),
            Err(Error::ContractMismatch)
        ));
    }
    plan.parameters[0].data_type = ty("decimal", &["38", "8"]);
    validate(&schema, &plan)?;
    query(
        &schema,
        &plan,
        &[ViewValue::decimal(10_i128.pow(38) - 1, 8)],
    )?;
    for shape in [
        &["20", "7"][..],
        &["8"],
        &["7", "8"],
        &["08", "8"],
        &["20", "+8"],
    ] {
        plan.parameters[0].data_type = ty("decimal", shape);
        assert!(validate(&schema, &plan).is_err());
    }
    Ok(())
}

#[test]
fn functions_recognize_only_supported_signatures() -> Result<()> {
    let boolean = ty("bool", &[]);
    let signed = ty("i64", &[]);
    let unsigned = ty("u64", &[]);
    let decimal = ty("decimal", &["0"]);
    let resolve = |name, args: &[DataType]| ViewFunctions.result_type(name, args);
    for name in ["eq", "ne", "gt", "ge", "lt", "le"] {
        for field in [&signed, &unsigned, &decimal] {
            assert_eq!(resolve(name, &[field.clone(), field.clone()])?, boolean);
        }
        assert_eq!(
            resolve(name, &[decimal.clone(), ty("decimal", &["1", "0"])])?,
            boolean
        );
        assert_eq!(
            resolve(
                name,
                &[ty("decimal", &["38"]), ty("decimal", &["38", "38"])]
            )?,
            boolean
        );
        assert!(resolve(name, &[]).is_err());
        assert!(resolve(name, &[signed.clone(), unsigned.clone()]).is_err());
    }
    assert_eq!(
        resolve("and", &[boolean.clone(), boolean.clone(), boolean.clone()])?,
        boolean
    );
    assert!(resolve("and", std::slice::from_ref(&boolean)).is_err());
    assert!(resolve("and", &[boolean.clone(), signed.clone()]).is_err());
    assert!(matches!(resolve("execute", &[]), Err(Error::Unsupported)));
    for field in [
        boolean,
        ty("f64", &[]),
        ty("i64", &["0"]),
        ty("decimal", &["39"]),
    ] {
        assert!(resolve("eq", &[field.clone(), field]).is_err());
    }
    for rhs in [
        signed,
        ty("decimal", &["0", "0"]),
        ty("decimal", &["39", "0"]),
        ty("decimal", &["1", "2"]),
        ty("decimal", &["+1", "0"]),
        ty("decimal", &["1", "00"]),
        ty("decimal", &["-1", "0"]),
    ] {
        assert!(resolve("lt", &[decimal.clone(), rhs]).is_err());
    }
    Ok(())
}

#[test]
fn projections_orders_and_metadata_are_checked_even_without_a_filter() -> Result<()> {
    let schema = trades::options().schema;
    let mut base = plan();
    base.filter = None;
    assert!(validate(&schema, &base).is_err());
    base.parameters.clear();
    validate(&schema, &base)?;
    assert!(query(&schema, &base, &[])?.filter.is_none());
    let id = field(1, ty("u64", &[]));
    for expressions in [
        vec![],
        vec![id.clone(), id.clone()],
        vec![field(7, ty("u64", &[]))],
        vec![field(1, ty("i64", &[]))],
        vec![Expr::Parameter("id".into())],
    ] {
        let mut bad = base.clone();
        bad.definition.expressions = expressions;
        assert!(validate(&schema, &bad).is_err());
    }
    let reject = |edit: fn(&mut Plan)| {
        let mut bad = base.clone();
        edit(&mut bad);
        assert!(validate(&schema, &bad).is_err());
    };
    reject(|p| p.order[0].direction = Direction::Descending);
    reject(|p| p.order[0].field = 42);
    reject(|p| p.order.push(p.order[0].clone()));
    reject(|p| p.definition.aggregate = true);
    reject(|p| p.definition.update_mode = UpdateMode::Asynchronous);
    reject(|p| p.group_by.push(p.definition.expressions[0].clone()));
    reject(|p| p.contract_hash.push(0));
    Ok(())
}

#[test]
fn invalid_filters_fail_at_registration() -> Result<()> {
    let schema = trades::options().schema;
    let mut plan = plan();
    plan.parameters.truncate(1);
    let id = field(1, ty("u64", &[]));
    let param = Expr::Parameter("id".into());
    let term = call("eq", vec![id.clone(), param.clone()]);
    let mut wrong_type = term.clone();
    if let Expr::Call { data_type, .. } = &mut wrong_type {
        *data_type = ty("i64", &[]);
    }
    let bad_root = Expr::Call {
        function: "and".into(),
        args: vec![term.clone(), term.clone()],
        data_type: ty("i64", &[]),
    };
    for filter in [
        bad_root,
        wrong_type,
        id.clone(),
        param.clone(),
        call("eq", vec![]),
        call("and", vec![term.clone()]),
        call("unknown", vec![id.clone(), param.clone()]),
        call("eq", vec![id.clone(), Expr::Parameter("missing".into())]),
        call("eq", vec![field(42, ty("u64", &[])), param.clone()]),
        call("eq", vec![field(2, ty("i64", &[])), param.clone()]),
        call("eq", vec![id.clone(), id.clone()]),
        call(
            "eq",
            vec![
                id.clone(),
                Expr::Literal {
                    data_type: ty("decimal", &["8"]),
                    value: vec![0; 16],
                },
            ],
        ),
        call(
            "and",
            vec![
                term.clone(),
                call(
                    "eq",
                    vec![
                        id,
                        Expr::Literal {
                            data_type: ty("u64", &[]),
                            value: vec![0; 7],
                        },
                    ],
                ),
            ],
        ),
    ] {
        plan.filter = Some(filter);
        assert!(validate(&schema, &plan).is_err());
    }
    plan.filter = Some(call("and", vec![term.clone(), term]));
    validate(&schema, &plan)?;
    plan.parameters.push(plan.parameters[0].clone());
    assert!(validate(&schema, &plan).is_err());
    Ok(())
}

#[test]
fn malformed_terms_cannot_drop_the_filter_during_substitution() {
    let schema = trades::options().schema;
    let mut plan = plan();
    let inputs = [ViewValue::unsigned(1), ViewValue::signed(10)];
    for filter in [
        Expr::Parameter("minimum".into()),
        call("eq", vec![]),
        call(
            "eq",
            vec![field(1, ty("u64", &[])), Expr::Parameter("missing".into())],
        ),
    ] {
        plan.filter = Some(filter);
        assert!(matches!(
            query(&schema, &plan, &inputs),
            Err(Error::ContractMismatch)
        ));
    }
    plan.filter = None;
    plan.parameters.clear();
    plan.definition.expressions = vec![Expr::Parameter("id".into())];
    assert!(matches!(
        query(&schema, &plan, &[]),
        Err(Error::ContractMismatch)
    ));
}
