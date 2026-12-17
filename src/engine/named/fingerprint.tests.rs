use super::*;
use crate::schema::SortKey;
use crate::views::{Definition, Parameter};

fn schema() -> Record {
    Record {
        name: "trades".into(),
        version: 3,
        schema_hash: vec![1; 32],
        contract_hash: vec![2; 32],
        revision_field: None,
        fields: vec![],
        key_fields: vec![],
        sort_key: vec![],
    }
}

fn ty(name: &str, parameters: &[&str]) -> DataType {
    DataType {
        name: name.into(),
        parameters: parameters.iter().map(ToString::to_string).collect(),
    }
}

fn field(id: u32) -> Expr {
    Expr::Field {
        id,
        data_type: ty("u64", &[]),
    }
}

fn call(name: &str, args: Vec<Expr>) -> Expr {
    Expr::Call {
        function: name.into(),
        args,
        data_type: ty("bool", &[]),
    }
}

fn plan() -> Result<Plan> {
    let order = [4, 1].map(|field| SortKey {
        field,
        direction: Direction::Ascending,
    });
    let filter = call(
        "and",
        vec![
            call(
                "gt",
                vec![
                    Expr::Field {
                        id: 2,
                        data_type: ty("decimal", &["8"]),
                    },
                    Expr::Parameter("minimum".into()),
                ],
            ),
            call(
                "ne",
                vec![
                    field(3),
                    Expr::Literal {
                        data_type: ty("u64", &[]),
                        value: 4u64.to_le_bytes().to_vec(),
                    },
                ],
            ),
        ],
    );
    let mut plan = Plan {
        definition: Definition {
            name: "above_price".into(),
            expressions: vec![field(5), field(1)],
            update_mode: UpdateMode::Synchronous,
            aggregate: false,
        },
        parameters: vec![Parameter {
            name: "minimum".into(),
            data_type: ty("decimal", &["20", "8"]),
        }],
        filter: Some(filter),
        group_by: vec![],
        order: order.into(),
        view_hash: vec![],
        functions_hash: vec![],
        contract_hash: schema().contract_hash,
    };
    seal(&schema(), &mut plan)?;
    Ok(plan)
}

#[test]
fn fingerprints_and_explanations_are_stable() -> Result<()> {
    let mut candidate = plan()?;
    let expected = plan()?;
    seal(&schema(), &mut candidate)?;
    verify(&schema(), &candidate, &expected)?;
    let actual = explain(&schema(), &candidate);
    assert_eq!(actual, explain(&schema(), &expected));
    assert_eq!(
        actual,
        concat!(
            "view=above_price\nrequired=1,2,3,4,5\n",
            "functions=and@1,eq@1,ge@1,gt@1,le@1,lt@1,ne@1\n",
            "view_hash=5c9e4211404a2ff5e5c9db72f6c7e4d6da7c0bdf46845c0945abeb7045a4ce8c\n",
            "functions_hash=adac0fe0f57de300d1a6d6dcf3762da336e2d3367d6f99c2bcb3e478ab9efeb6\n",
            "contract_hash=0202020202020202020202020202020202020202020202020202020202020202",
        )
    );
    Ok(())
}

#[test]
fn reject_stale_or_replaced_hashes() -> Result<()> {
    let expected = plan()?;
    for edit in [
        (|p: &mut Plan| p.view_hash[0] ^= 1) as fn(&mut Plan),
        |p| p.functions_hash[0] ^= 1,
        |p| p.contract_hash[0] ^= 1,
        |p| p.group_by.push(field(1)),
    ] {
        let mut candidate = expected.clone();
        edit(&mut candidate);
        assert!(matches!(
            verify(&schema(), &candidate, &expected),
            Err(Error::ContractMismatch)
        ));
    }
    for edit in [
        (|s: &mut Record| s.schema_hash[0] ^= 1) as fn(&mut Record),
        |s| s.version += 1,
        |s| s.contract_hash[0] ^= 1,
    ] {
        let mut other = schema();
        edit(&mut other);
        assert!(verify(&other, &expected, &expected).is_err());
    }
    let mut other = schema();
    other.contract_hash[0] ^= 1;
    let mut candidate = expected.clone();
    candidate.contract_hash.clone_from(&other.contract_hash);
    assert!(verify(&other, &candidate, &expected).is_err());
    Ok(())
}

#[test]
fn changed_plans_fail_with_copied_and_recomputed_hashes() -> Result<()> {
    let expected = plan()?;
    let edits: &[fn(&mut Plan)] = &[
        |p| p.definition.name.push('x'),
        |p| p.definition.aggregate = true,
        |p| p.definition.update_mode = UpdateMode::Asynchronous,
        |p| p.definition.expressions.reverse(),
        |p| p.definition.expressions[0] = field(6),
        |p| p.parameters[0].name.push('x'),
        |p| p.parameters[0].data_type.parameters[1] = "7".into(),
        |p| p.parameters[0].data_type.name.push('x'),
        |p| p.order.reverse(),
        |p| p.order[0].direction = Direction::Descending,
        |p| p.order[0].field += 1,
        |p| p.filter = None,
        |p| arguments(p.filter.as_mut().unwrap()).reverse(),
    ];
    for edit in edits {
        let mut candidate = expected.clone();
        edit(&mut candidate);
        reject_change(candidate, &expected)?;
    }
    Ok(())
}

fn reject_change(mut candidate: Plan, expected: &Plan) -> Result<()> {
    assert!(verify(&schema(), &candidate, expected).is_err());
    seal(&schema(), &mut candidate)?;
    assert_ne!(candidate.view_hash, expected.view_hash);
    assert!(verify(&schema(), &candidate, expected).is_err());
    Ok(())
}

fn arguments(expr: &mut Expr) -> &mut [Expr] {
    let Expr::Call { args, .. } = expr else {
        unreachable!()
    };
    args
}

#[test]
fn every_nested_argument_contributes_to_the_hash() -> Result<()> {
    let expected = plan()?;
    let edits: &[fn(&mut [Expr])] = &[
        |args| {
            let Expr::Call { function, .. } = &mut args[0] else {
                unreachable!()
            };
            *function = "lt".into();
        },
        |args| {
            let Expr::Call { data_type, .. } = &mut args[0] else {
                unreachable!()
            };
            data_type.name.push('x');
        },
        |args| arguments(&mut args[0])[1] = Expr::Parameter("higher".into()),
        |args| {
            let Expr::Field { data_type, .. } = &mut arguments(&mut args[0])[0] else {
                unreachable!()
            };
            data_type.parameters[0] = "7".into();
        },
        |args| {
            let Expr::Literal { value, .. } = &mut arguments(&mut args[1])[1] else {
                unreachable!()
            };
            value[0] ^= 1;
        },
        |args| {
            let Expr::Literal { data_type, .. } = &mut arguments(&mut args[1])[1] else {
                unreachable!()
            };
            data_type.name = "i64".into();
        },
    ];
    for edit in edits {
        let mut candidate = expected.clone();
        edit(arguments(candidate.filter.as_mut().unwrap()));
        reject_change(candidate, &expected)?;
    }
    Ok(())
}

#[test]
fn type_parameters_have_unambiguous_boundaries() -> Result<()> {
    let mut expected = plan()?;
    expected.parameters[0].data_type = ty("decimal", &["31", "1"]);
    seal(&schema(), &mut expected)?;
    let mut other = expected.clone();
    other.parameters[0].data_type = ty("decimal", &["3", "11"]);
    reject_change(other, &expected)
}

#[test]
fn depth_and_node_budget_apply_to_the_entire_plan() -> Result<()> {
    let mut wide = plan()?;
    wide.definition.expressions = vec![field(1); 4095];
    wide.filter = Some(field(1));
    seal(&schema(), &mut wide)?;
    let expected = wide.clone();
    wide.definition.expressions.push(field(2));
    assert!(verify(&schema(), &wide, &expected).is_err());
    assert!(seal(&schema(), &mut wide).is_err());
    let mut deep = plan()?;
    let mut tree = field(1);
    for _ in 1..32 {
        tree = call("and", vec![tree]);
    }
    deep.filter = Some(tree);
    seal(&schema(), &mut deep)?;
    let expected = deep.clone();
    deep.filter = Some(call("and", vec![deep.filter.take().unwrap()]));
    assert!(verify(&schema(), &deep, &expected).is_err());
    assert!(seal(&schema(), &mut deep).is_err());
    Ok(())
}

#[test]
fn aggregate_registry_and_every_grouping_key_affect_compatibility() -> Result<()> {
    let mut grouped = plan()?;
    let ordinary = grouped.functions_hash.clone();
    grouped.definition.aggregate = true;
    grouped.group_by = vec![field(6), field(7)];
    seal(&schema(), &mut grouped)?;
    assert_ne!(ordinary, grouped.functions_hash);
    let output = explain(&schema(), &grouped);
    assert!(output.contains("required=1,2,3,4,5,6,7"));
    assert!(output.contains("mean@1"));
    let mut changed = grouped.clone();
    changed.group_by.reverse();
    reject_change(changed, &grouped)?;
    Ok(())
}
