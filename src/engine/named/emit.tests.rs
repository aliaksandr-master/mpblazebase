use super::*;
use crate::{Error, engine::tests::trades};

#[test]
fn module_names_are_prefixed_and_checked_before_interpolation() -> Result<()> {
    let schema = trades::options().schema;
    let (_, mut plans) = parser::parse(&schema, "generation=1\n[views.type]\nselect=['trade_id']")?;
    let mut plan = plans.remove("type").ok_or(Error::InvalidSchema)?;
    let source = module(&schema, &plan)?;
    assert!(source.contains("pub mod view_type {"));
    assert!(source.contains("filter: ::std::option::Option::None"));
    for bad in ["", "a;mod x", "x{} //", "état", "a\n#[cfg(test)]"] {
        plan.definition.name = bad.into();
        assert!(matches!(module(&schema, &plan), Err(Error::InvalidSchema)));
    }
    Ok(())
}

#[test]
fn generated_plan_preserves_types_predicates_order_and_hashes() -> Result<()> {
    let schema = trades::options().schema;
    let (_, plans) = parser::parse(
        &schema,
        r#"
        generation = 1
        [views.Select2]
        parameters = { limit = "u64" }
        select = ["trade_id"]
        filter = "trade_id > :limit AND trade_id != 260"
        order = ["trade_id"]
        "#,
    )?;
    let mut plan = plans["Select2"].clone();
    plan.view_hash = vec![2];
    plan.functions_hash = vec![3];
    plan.contract_hash = vec![4];
    let source = module(&schema, &plan)?;
    for expected in [
        "pub mod view_Select2 {",
        "UpdateMode::Synchronous",
        "Direction::Ascending",
        "filter: ::std::option::Option::Some(",
        "Expr::Parameter(::std::string::String::from(\"limit\"))",
        "Expr::Field { id: 1,",
        "Expr::Literal { value: ::std::vec![4, 1, 0, 0, 0, 0, 0, 0]",
        "Expr::Call { function: ::std::string::String::from(\"and\")",
        "view_hash: ::std::vec![2]",
        "functions_hash: ::std::vec![3]",
        "contract_hash: ::std::vec![4]",
    ] {
        assert!(source.contains(expected), "{expected}");
    }
    plan.definition.update_mode = UpdateMode::Asynchronous;
    plan.order[0].direction = Direction::Descending;
    let alternate = plan_source(&plan);
    assert!(alternate.contains("UpdateMode::Asynchronous"));
    assert!(alternate.contains("Direction::Descending"));
    Ok(())
}

#[test]
fn grouped_source_attaches_the_selected_schema_and_signature() -> Result<()> {
    let mut schema = trades::options().schema;
    schema.schema_hash = vec![9, 8, 7];
    let (_, plans) = parser::parse(
        &schema,
        "generation=1\n[views.g]\nselect=['count(*)']\ngroup_by=['trade_id']",
    )?;
    let plan = &plans["g"];
    let source = module(&schema, plan)?;
    let signature = typed::signature(&schema, plan)?;
    assert!(source.contains(&format!("::std::vec!{signature:?}")));
    assert!(source.contains("::std::vec![9, 8, 7]"));
    assert!(source.contains("aggregate: true"));
    assert!(source.contains("group_by: ::std::vec![::mpblaze_base::views::Expr::Field { id: 1,"));
    Ok(())
}

#[test]
fn literal_tokens_cannot_break_out_of_a_string() {
    assert_eq!(
        string_literal("\";panic!(); //\\\n\0"),
        r#"::std::string::String::from("\";panic!(); //\\\n\0")"#,
    );
    let ty = DataType {
        name: "decimal".into(),
        parameters: vec!["20".into(), "8".into()],
    };
    assert_eq!(
        data_type(&ty),
        r#"::mpblaze_base::schema::DataType { name: ::std::string::String::from("decimal"), parameters: ::std::vec![::std::string::String::from("20"), ::std::string::String::from("8")] }"#
    );
}
