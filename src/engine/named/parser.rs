//! Parse the standalone catalog into typed, unsealed view plans.

use crate::{
    Error, Result,
    config::MAX_CONFIG_BYTES,
    schema::{DataType, Direction, Field, Record, SortKey},
    views::{Definition, Expr, Parameter, Plan, UpdateMode},
};
use std::collections::{BTreeMap, HashMap, HashSet};
use toml_edit::{Document, Item, TableLike};

const MAX_VIEWS: usize = 256;
const MAX_PARAMETERS: usize = 64;
const MAX_COMPARISONS: usize = 64;
const MAX_PROJECTION: usize = 256;
const MAX_ORDER: usize = 64;
const MAX_NAME: usize = 128;

pub(super) type Fields<'a> = HashMap<&'a str, &'a Field>;

pub(super) fn parse(schema: &Record, source: &str) -> Result<(u64, BTreeMap<String, Plan>)> {
    if source.len() > MAX_CONFIG_BYTES {
        return Err(Error::Unsupported);
    }
    let document = Document::parse(source).map_err(|_| Error::InvalidSchema)?;
    let root = document.as_table();
    check_keys(root, &["generation", "views"])?;
    let generation = root
        .get("generation")
        .and_then(Item::as_integer)
        .and_then(|n| u64::try_from(n).ok())
        .filter(|&n| n > 0)
        .ok_or(Error::InvalidSchema)?;
    let views = root
        .get("views")
        .and_then(Item::as_table_like)
        .ok_or(Error::InvalidSchema)?;
    if views.is_empty() {
        return Err(Error::InvalidSchema);
    }
    if views.len() > MAX_VIEWS {
        return Err(Error::Unsupported);
    }
    // The partition descriptor already guarantees distinct names and IDs.
    let fields = schema.fields.iter().map(|f| (f.name.as_str(), f)).collect();
    let mut plans = BTreeMap::new();
    for (name, value) in views.iter() {
        identifier(name)?;
        let view = value.as_table_like().ok_or(Error::InvalidSchema)?;
        check_keys(
            view,
            &["parameters", "select", "filter", "order", "group_by"],
        )?;
        let parameters = parameters(view.get("parameters"))?;
        let select = view.get("select").ok_or(Error::InvalidSchema)?;
        let aggregate = select
            .as_array()
            .and_then(|a| a.get(0))
            .and_then(toml_edit::Value::as_str)
            .is_some_and(|s| s.contains('('));
        let (expressions, group_by) = if aggregate {
            super::syntax::parse(select, view.get("group_by"), &fields)?
        } else {
            if view.get("group_by").is_some()
                || parameters.iter().any(|p| p.data_type.name == "duration_ns")
            {
                return Err(Error::Unsupported);
            }
            (
                columns(select, &fields, MAX_PROJECTION, field_expr)?,
                Vec::new(),
            )
        };
        let order = match view.get("order") {
            None => Vec::new(),
            Some(item) => columns(item, &fields, MAX_ORDER, |field| SortKey {
                field: field.id,
                direction: Direction::Ascending,
            })?,
        };
        let filter = view
            .get("filter")
            .map(|item| {
                predicate(
                    item.as_str().ok_or(Error::InvalidSchema)?,
                    &fields,
                    &parameters,
                )
            })
            .transpose()?;
        let plan = Plan {
            definition: Definition {
                name: name.into(),
                expressions,
                update_mode: UpdateMode::Synchronous,
                aggregate,
            },
            parameters,
            filter,
            group_by,
            order,
            view_hash: Vec::new(),
            functions_hash: Vec::new(),
            contract_hash: schema.contract_hash.clone(),
        };
        plans.insert(name.into(), plan);
    }
    Ok((generation, plans))
}

fn check_keys(table: &dyn TableLike, allowed: &[&str]) -> Result<()> {
    if table.iter().any(|(key, _)| !allowed.contains(&key)) {
        return Err(Error::Unsupported);
    }
    Ok(())
}

pub(super) fn identifier(name: &str) -> Result<()> {
    if name.len() > MAX_NAME
        || !matches!(
            name.as_bytes().first(),
            Some(b'a'..=b'z' | b'A'..=b'Z' | b'_')
        )
        || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
    {
        return Err(Error::InvalidSchema);
    }
    Ok(())
}

pub(super) fn field_expr(field: &Field) -> Expr {
    Expr::Field {
        id: field.id,
        data_type: field.data_type.clone(),
    }
}

pub(super) fn resolve<'a>(fields: &Fields<'a>, name: &str) -> Result<&'a Field> {
    identifier(name)?;
    fields.get(name).copied().ok_or(Error::ContractMismatch)
}

pub(super) fn bounded(item: &Item, limit: usize) -> Result<&toml_edit::Array> {
    let names = item.as_array().ok_or(Error::InvalidSchema)?;
    if names.is_empty() {
        return Err(Error::InvalidSchema);
    }
    if names.len() > limit {
        return Err(Error::Unsupported);
    }
    Ok(names)
}

fn columns<T>(
    item: &Item,
    fields: &Fields<'_>,
    limit: usize,
    convert: impl Fn(&Field) -> T,
) -> Result<Vec<T>> {
    let names = bounded(item, limit)?;
    let mut seen = HashSet::with_capacity(names.len());
    let mut result = Vec::with_capacity(names.len());
    for value in names {
        let field = resolve(fields, value.as_str().ok_or(Error::InvalidSchema)?)?;
        if !seen.insert(field.id) {
            return Err(Error::InvalidSchema);
        }
        result.push(convert(field));
    }
    Ok(result)
}

fn parameters(item: Option<&Item>) -> Result<Vec<Parameter>> {
    let Some(item) = item else {
        return Ok(Vec::new());
    };
    let table = item.as_table_like().ok_or(Error::InvalidSchema)?;
    if table.len() > MAX_PARAMETERS {
        return Err(Error::Unsupported);
    }
    // TOML iteration order is the positional binding order.
    table
        .iter()
        .map(|(name, ty)| {
            identifier(name)?;
            Ok(Parameter {
                name: name.into(),
                data_type: parameter_type(ty.as_str().ok_or(Error::InvalidSchema)?)?,
            })
        })
        .collect()
}

fn parameter_type(ty: &str) -> Result<DataType> {
    if matches!(ty, "i64" | "u64" | "duration_ns") {
        return Ok(DataType {
            name: ty.into(),
            parameters: Vec::new(),
        });
    }
    let (precision, scale) = ty
        .strip_prefix("decimal(")
        .and_then(|args| args.strip_suffix(')'))
        .and_then(|args| args.split_once(','))
        .ok_or(Error::Unsupported)?;
    let ty = DataType {
        name: "decimal".into(),
        parameters: vec![precision.into(), scale.into()],
    };
    super::binding::validate_parameter(&ty).map_err(|_| Error::InvalidSchema)?;
    Ok(ty)
}

fn operand(text: &str, ty: &DataType, parameters: &[Parameter]) -> Result<Expr> {
    if let Some(name) = text.strip_prefix(':') {
        if !parameters.iter().any(|p| p.name == name) {
            return Err(Error::ContractMismatch);
        }
        return Ok(Expr::Parameter(name.into()));
    }
    let bytes = match ty.name.as_str() {
        "u64" => text.parse::<u64>().map(u64::to_le_bytes),
        "i64" => text.parse::<i64>().map(i64::to_le_bytes),
        _ => return Err(Error::Unsupported),
    }
    .map_err(|_| Error::InvalidSchema)?;
    Ok(Expr::Literal {
        data_type: ty.clone(),
        value: bytes.to_vec(),
    })
}

fn call(name: &str, args: Vec<Expr>) -> Expr {
    Expr::Call {
        function: name.into(),
        args,
        data_type: DataType {
            name: "bool".into(),
            parameters: Vec::new(),
        },
    }
}

fn predicate(text: &str, fields: &Fields<'_>, parameters: &[Parameter]) -> Result<Expr> {
    let mut tokens = text.split_ascii_whitespace();
    let mut terms = Vec::new();
    loop {
        if terms.len() >= MAX_COMPARISONS {
            return Err(Error::Unsupported);
        }
        let field = resolve(fields, tokens.next().ok_or(Error::InvalidSchema)?)?;
        let function = match tokens.next().ok_or(Error::InvalidSchema)? {
            "=" => "eq",
            "!=" => "ne",
            ">" => "gt",
            ">=" => "ge",
            "<" => "lt",
            "<=" => "le",
            _ => return Err(Error::Unsupported),
        };
        let value = operand(
            tokens.next().ok_or(Error::InvalidSchema)?,
            &field.data_type,
            parameters,
        )?;
        let term = call(function, vec![field_expr(field), value]);
        match tokens.next() {
            Some("AND") => terms.push(term),
            Some(_) => return Err(Error::InvalidSchema),
            None if terms.is_empty() => return Ok(term),
            None => {
                terms.push(term);
                return Ok(call("and", terms));
            }
        }
    }
}

#[cfg(test)]
#[path = "parser.tests.rs"]
mod tests;
