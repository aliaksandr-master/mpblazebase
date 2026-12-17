//! Bounded aggregate expressions and their static contracts.
use super::{
    binding::component,
    parser::{Fields, bounded, field_expr, resolve},
};
use crate::{
    Error, Result,
    engine::data::{self, Kind},
    schema::{DataType, Field, Record},
    views::{Expr, Plan},
};
use std::collections::HashSet;
use toml_edit::Item;

const MAX_GROUP_KEYS: usize = 16;
const MAX_AGGREGATES: usize = 32;
const MEAN_EXTRA_DIGITS: u8 = 6;

pub(super) fn scale(ty: &DataType) -> Result<u8> {
    match (ty.name.as_str(), ty.parameters.as_slice()) {
        ("i64" | "u64", []) => Ok(0),
        ("decimal", [s]) => component(s),
        _ => Err(Error::ContractMismatch),
    }
}

fn timestamp(ty: &DataType) -> bool {
    ty.name == "timestamp" && ty.parameters == ["ns"]
}

fn plain(name: &str) -> DataType {
    DataType {
        name: name.into(),
        parameters: Vec::new(),
    }
}

pub(super) fn result_type(function: &str, args: &[DataType]) -> Result<DataType> {
    if function == "time_bucket" {
        return match args {
            [time, width] if timestamp(time) && width == &plain("duration_ns") => Ok(time.clone()),
            _ => Err(Error::ContractMismatch),
        };
    }
    let field = match function {
        "count" if args.is_empty() => return Ok(plain("u64")),
        "open" | "close" => match args {
            [field, time] if timestamp(time) => field,
            _ => return Err(Error::ContractMismatch),
        },
        "count" | "sum" | "min" | "max" | "mean" | "high" | "low" => {
            let [field] = args else {
                return Err(Error::ContractMismatch);
            };
            field
        }
        _ => return Err(Error::Unsupported),
    };
    let scale = scale(field)?;
    match function {
        "count" => Ok(plain("u64")),
        "mean" if scale > 38 - MEAN_EXTRA_DIGITS => Err(Error::Unsupported),
        "mean" => Ok(DataType {
            name: "decimal".into(),
            parameters: vec![(scale + MEAN_EXTRA_DIGITS).to_string()],
        }),
        _ if field.name == "decimal" => Ok(field.clone()),
        _ => Ok(plain("i128")),
    }
}

// Arguments cannot be nested. Every token must resolve as one complete identifier,
// except for the literal star in count(*) and a named time_bucket parameter.
fn call(text: &str) -> Result<(&str, &str)> {
    let (function, body) = text
        .strip_suffix(')')
        .and_then(|s| s.split_once('('))
        .ok_or(Error::InvalidSchema)?;
    Ok((function, body.trim_ascii()))
}

fn aggregate(text: &str, fields: &Fields<'_>) -> Result<Expr> {
    let (function, body) = call(text)?;
    let mut args = Vec::new();
    let mut types = Vec::new();
    if !(function == "count" && body == "*") {
        for token in body.split(',') {
            if args.len() == 2 {
                return Err(Error::InvalidSchema);
            }
            let field = resolve(fields, token.trim_ascii())?;
            args.push(field_expr(field));
            types.push(field.data_type.clone());
        }
    }
    Ok(Expr::Call {
        function: function.into(),
        args,
        data_type: result_type(function, &types)?,
    })
}

fn group(text: &str, fields: &Fields<'_>) -> Result<Expr> {
    if !text.contains('(') {
        return Ok(field_expr(resolve(fields, text)?));
    }
    let ("time_bucket", body) = call(text)? else {
        return Err(Error::Unsupported);
    };
    let (name, width) = body.split_once(',').ok_or(Error::InvalidSchema)?;
    let field = resolve(fields, name.trim_ascii())?;
    let parameter = width
        .trim_ascii()
        .strip_prefix(':')
        .ok_or(Error::InvalidSchema)?;
    super::parser::identifier(parameter)?;
    Ok(Expr::Call {
        function: "time_bucket".into(),
        args: vec![field_expr(field), Expr::Parameter(parameter.into())],
        data_type: field.data_type.clone(),
    })
}

pub(super) fn parse(
    select: &Item,
    groups: Option<&Item>,
    fields: &Fields<'_>,
) -> Result<(Vec<Expr>, Vec<Expr>)> {
    let expressions = bounded(select, MAX_AGGREGATES)?
        .iter()
        .map(|v| aggregate(v.as_str().ok_or(Error::InvalidSchema)?, fields))
        .collect::<Result<_>>()?;
    let group_by = match groups {
        Some(item) => bounded(item, MAX_GROUP_KEYS)?
            .iter()
            .map(|v| group(v.as_str().ok_or(Error::InvalidSchema)?, fields))
            .collect::<Result<_>>()?,
        None => Vec::new(),
    };
    Ok((expressions, group_by))
}

pub(super) fn validate(schema: &Record, plan: &Plan, used: &mut HashSet<usize>) -> Result<()> {
    if plan.group_by.len() > MAX_GROUP_KEYS || plan.definition.expressions.len() > MAX_AGGREGATES {
        return Err(Error::Unsupported);
    }
    for field in &schema.fields {
        if matches!(Kind::parse(field)?, Kind::Binary | Kind::Utf8) {
            return Err(Error::Unsupported);
        }
    }
    let indices = data::field_indices(schema);
    let resolve_field = |expr: &Expr| -> Result<&Field> {
        let Expr::Field { id, data_type } = expr else {
            return Err(Error::ContractMismatch);
        };
        let field = &schema.fields[*indices.get(id).ok_or(Error::ContractMismatch)?];
        if &field.data_type != data_type {
            return Err(Error::ContractMismatch);
        }
        Ok(field)
    };
    for key in &plan.group_by {
        let field = match key {
            Expr::Field { .. } => {
                let field = resolve_field(key)?;
                let ty = &field.data_type;
                if !timestamp(ty) && !matches!(ty.name.as_str(), "i64" | "u64") {
                    return Err(Error::ContractMismatch);
                }
                field
            }
            Expr::Call {
                function,
                args,
                data_type,
            } if function == "time_bucket" => {
                let [time, Expr::Parameter(name)] = args.as_slice() else {
                    return Err(Error::ContractMismatch);
                };
                let field = resolve_field(time)?;
                let (index, parameter) = plan
                    .parameters
                    .iter()
                    .enumerate()
                    .find(|(_, p)| &p.name == name)
                    .ok_or(Error::ContractMismatch)?;
                used.insert(index);
                let types = [field.data_type.clone(), parameter.data_type.clone()];
                if &result_type(function, &types)? != data_type {
                    return Err(Error::ContractMismatch);
                }
                field
            }
            _ => return Err(Error::ContractMismatch),
        };
        if field.nullable {
            return Err(Error::ContractMismatch);
        }
    }
    for expr in &plan.definition.expressions {
        let Expr::Call {
            function,
            args,
            data_type,
        } = expr
        else {
            return Err(Error::ContractMismatch);
        };
        if function == "time_bucket" || args.len() > 2 {
            return Err(Error::ContractMismatch);
        }
        let fields = args.iter().map(resolve_field).collect::<Result<Vec<_>>>()?;
        let types = fields
            .iter()
            .map(|f| f.data_type.clone())
            .collect::<Vec<_>>();
        if &result_type(function, &types)? != data_type {
            return Err(Error::ContractMismatch);
        }
        // Only open and close have two field inputs.
        if let [_, time] = fields.as_slice()
            && (time.nullable || plan.order.first().map(|k| k.field) != Some(time.id))
        {
            return Err(Error::ContractMismatch);
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "syntax.tests.rs"]
mod tests;
