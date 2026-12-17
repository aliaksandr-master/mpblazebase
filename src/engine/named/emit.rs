//! Emit a Rust module from a sealed catalog plan, never the caller's candidate.
use super::{parser, typed};
use crate::{
    Result,
    schema::{DataType, Direction, Record, SortKey},
    views::{Expr, Parameter, Plan, UpdateMode},
};

#[cfg(test)]
#[path = "emit.tests.rs"]
mod tests;

fn string_literal(value: &str) -> String {
    format!("::std::string::String::from({value:?})")
}

fn vector<T>(items: &[T], render: fn(&T) -> String) -> String {
    let entries = items.iter().map(render).collect::<Vec<_>>().join(", ");
    format!("::std::vec![{entries}]")
}

fn data_type(ty: &DataType) -> String {
    let name = string_literal(&ty.name);
    let parameters = vector(&ty.parameters, |v| string_literal(v));
    format!("::mpblaze_base::schema::DataType {{ name: {name}, parameters: {parameters} }}")
}

fn expression(expr: &Expr) -> String {
    let variant = match expr {
        Expr::Parameter(name) => format!("Parameter({})", string_literal(name)),
        Expr::Field { id, data_type: ty } => {
            format!("Field {{ id: {id}, data_type: {} }}", data_type(ty))
        }
        Expr::Literal {
            value,
            data_type: ty,
        } => {
            format!(
                "Literal {{ value: ::std::vec!{value:?}, data_type: {} }}",
                data_type(ty)
            )
        }
        Expr::Call {
            function,
            args,
            data_type: ty,
        } => {
            let function = string_literal(function);
            let args = vector(args, expression);
            let ty = data_type(ty);
            format!("Call {{ function: {function}, args: {args}, data_type: {ty} }}")
        }
    };
    format!("::mpblaze_base::views::Expr::{variant}")
}

fn parameter(param: &Parameter) -> String {
    let name = string_literal(&param.name);
    let ty = data_type(&param.data_type);
    format!("::mpblaze_base::views::Parameter {{ name: {name}, data_type: {ty} }}")
}

fn sort_key(key: &SortKey) -> String {
    let field = key.field;
    let direction = match key.direction {
        Direction::Ascending => "Ascending",
        Direction::Descending => "Descending",
    };
    format!(
        "::mpblaze_base::schema::SortKey {{ field: {field}, direction: ::mpblaze_base::schema::Direction::{direction} }}"
    )
}

fn plan_source(plan: &Plan) -> String {
    let definition = &plan.definition;
    let mode = match definition.update_mode {
        UpdateMode::Synchronous => "Synchronous",
        UpdateMode::Asynchronous => "Asynchronous",
    };
    let filter = match &plan.filter {
        Some(expr) => format!("::std::option::Option::Some({})", expression(expr)),
        None => "::std::option::Option::None".into(),
    };
    format!(
        r"::mpblaze_base::views::Plan {{
                    definition: ::mpblaze_base::views::Definition {{
                        name: {},
                        expressions: {},
                        update_mode: ::mpblaze_base::views::UpdateMode::{mode},
                        aggregate: {},
                    }},
                    parameters: {},
                    filter: {filter},
                    group_by: {},
                    order: {},
                    view_hash: ::std::vec!{:?},
                    functions_hash: ::std::vec!{:?},
                    contract_hash: ::std::vec!{:?},
                }}",
        string_literal(&definition.name),
        vector(&definition.expressions, expression),
        definition.aggregate,
        vector(&plan.parameters, parameter),
        vector(&plan.group_by, expression),
        vector(&plan.order, sort_key),
        plan.view_hash,
        plan.functions_hash,
        plan.contract_hash,
    )
}

pub(super) fn module(schema: &Record, plan: &Plan) -> Result<String> {
    // The only document token used as a module identifier.
    let name = &plan.definition.name;
    parser::identifier(name)?;
    let types = typed::source(schema, plan)?
        .trim_end()
        .replace('\n', "\n    ");
    let signature = typed::signature(schema, plan)?;
    let schema_hash = &schema.schema_hash;
    let plan = plan_source(plan);
    Ok(format!(
        r"#[allow(non_snake_case)]
pub mod view_{name} {{
    {types}

    /// The immutable plan and its dependency fingerprints.
    #[must_use]
    pub fn artifact() -> &'static ::mpblaze_base::engine::ViewArtifact {{
        static ARTIFACT: ::std::sync::LazyLock<::mpblaze_base::engine::ViewArtifact> =
            ::std::sync::LazyLock::new(|| ::mpblaze_base::engine::ViewArtifact::new(
                ::std::vec!{schema_hash:?},
                ::std::vec!{signature:?},
                {plan},
            ));
        &ARTIFACT
    }}
{ENTRY_POINTS}
}}
"
    ))
}

const ENTRY_POINTS: &str = r"
    /// Run this view against the binding's pinned snapshot.
    ///
    /// # Errors
    /// Reports incompatible dependencies, invalid arguments and read or decoding failures.
    pub fn run(
        binding: &::mpblaze_base::engine::ViewBinding<'_>,
        mode: ::mpblaze_base::codegen::Mode,
        parameters: &Parameters,
    ) -> ::mpblaze_base::Result<::std::vec::Vec<Output>> {
        let rows = artifact().read(binding, mode, &parameters.encode())?;
        rows.into_iter().map(Output::decode).collect()
    }

    /// A compiled view borrowing a pinned binding.
    pub struct Bound<'a, 'b>(pub &'a ::mpblaze_base::engine::ViewBinding<'b>);

    impl ::mpblaze_base::codegen::CompiledView for Bound<'_, '_> {
        type Parameters = Parameters;
        type Output = ::std::vec::Vec<Output>;

        fn validate(
            &self,
            schema: &::mpblaze_base::schema::Record,
            plan: &::mpblaze_base::views::Plan,
        ) -> ::mpblaze_base::Result<()> {
            artifact().validate(schema, plan)
        }

        fn execute(
            &self,
            snapshot: &impl ::mpblaze_base::concurrency::Snapshot,
            parameters: &Self::Parameters,
        ) -> ::mpblaze_base::Result<Self::Output> {
            let rows = artifact().execute(
                self.0,
                ::mpblaze_base::codegen::Mode::Compiled,
                snapshot,
                &parameters.encode(),
            )?;
            rows.into_iter().map(Output::decode).collect()
        }
    }";
