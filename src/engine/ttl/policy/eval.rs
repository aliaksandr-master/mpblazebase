use super::{
    MAX_DEPTH,
    expr::{self, Value},
};
use crate::{Error, Result, compaction::ttl::Interval, schema::Record, views::Expr};
use std::cmp::Ordering;
pub(super) fn eval(
    schema: &Record,
    expression: &Expr,
    row: &crate::engine::Row,
    cutoff: i64,
    depth: usize,
) -> Result<Value> {
    if depth >= MAX_DEPTH {
        return Err(Error::ContractMismatch);
    }
    match expression {
        Expr::Parameter(_) => Err(Error::Unsupported),
        Expr::Literal { data_type, value } => expr::decode(data_type, value),
        Expr::Field { id, .. } => expr::cell(
            row.get(
                schema
                    .fields
                    .iter()
                    .position(|field| field.id == *id)
                    .ok_or(Error::ContractMismatch)?,
            )
            .ok_or(Error::ContractMismatch)?,
        ),
        Expr::Call { function, args, .. } => {
            let arguments = args
                .iter()
                .map(|arg| eval(schema, arg, row, cutoff, depth + 1))
                .collect::<Result<Vec<_>>>()?;
            apply(&function.to_ascii_lowercase(), &arguments, cutoff)
        }
    }
}
fn apply(function: &str, arguments: &[Value], cutoff: i64) -> Result<Value> {
    Ok(match (function, arguments) {
        ("ttl_cutoff", []) => Value::Int(cutoff.into()),
        ("is_null", [value]) => Value::Bool(*value == Value::Null),
        ("is_not_null", [value]) => Value::Bool(*value != Value::Null),
        ("not", [Value::Bool(value)]) => Value::Bool(!value),
        ("not", [Value::Null]) => Value::Null,
        ("and" | "or", [left, right]) => logic(function, left, right)?,
        ("greatest", _) => greatest(arguments)?,
        (operator, [left, right])
            if matches!(
                operator,
                "eq" | "ne" | "lt" | "le" | "gt" | "ge" | "=" | "!=" | "<" | "<=" | ">" | ">="
            ) =>
        {
            compare(operator, left, right)?
        }
        (function, [Value::Int(timestamp), amount]) if expr::unit(function).is_ok() => {
            let amount = match amount {
                Value::Int(value) => i64::try_from(*value),
                Value::UInt(value) => i64::try_from(*value),
                Value::Null => return Ok(Value::Null),
                _ => return Err(Error::ContractMismatch),
            }
            .map_err(|_| Error::ContractMismatch)?;
            Value::Int(
                expr::shift(
                    i64::try_from(*timestamp).map_err(|_| Error::ContractMismatch)?,
                    Interval {
                        amount,
                        unit: expr::unit(function)?,
                    },
                )?
                .into(),
            )
        }
        (_, arguments) if arguments.contains(&Value::Null) => Value::Null,
        _ => return Err(Error::Unsupported),
    })
}
fn logic(function: &str, left: &Value, right: &Value) -> Result<Value> {
    let decisive = Value::Bool(function == "or");
    if left == &decisive || right == &decisive {
        return Ok(decisive);
    }
    if left == &Value::Null || right == &Value::Null {
        return Ok(Value::Null);
    }
    if matches!((left, right), (Value::Bool(_), Value::Bool(_))) {
        return Ok(Value::Bool(function == "and"));
    }
    Err(Error::ContractMismatch)
}
fn greatest(arguments: &[Value]) -> Result<Value> {
    let mut maximum = None;
    for value in arguments {
        match value {
            Value::Null => return Ok(Value::Null),
            Value::Int(value) => {
                maximum = Some(maximum.map_or(*value, |previous: i128| previous.max(*value)));
            }
            _ => return Err(Error::ContractMismatch),
        }
    }
    Ok(Value::Int(maximum.ok_or(Error::ContractMismatch)?))
}
fn compare(function: &str, left: &Value, right: &Value) -> Result<Value> {
    if *left == Value::Null || *right == Value::Null {
        return Ok(Value::Null);
    }
    let order = match (left, right) {
        (Value::Int(left), Value::Int(right)) => left.cmp(right),
        (Value::UInt(left), Value::UInt(right)) => left.cmp(right),
        (Value::UInt(left), Value::Int(right)) => match u128::try_from(*right) {
            Ok(right) => left.cmp(&right),
            Err(_) => Ordering::Greater,
        },
        (Value::Int(left), Value::UInt(right)) => match u128::try_from(*left) {
            Ok(left) => left.cmp(right),
            Err(_) => Ordering::Less,
        },
        (Value::Bool(left), Value::Bool(right)) => left.cmp(right),
        (Value::Text(left), Value::Text(right)) => left.cmp(right),
        _ => return Err(Error::ContractMismatch),
    };
    Ok(Value::Bool(match function {
        "eq" | "=" => order == Ordering::Equal,
        "ne" | "!=" => order != Ordering::Equal,
        "lt" | "<" => order == Ordering::Less,
        "le" | "<=" => order != Ordering::Greater,
        "gt" | ">" => order == Ordering::Greater,
        "ge" | ">=" => order != Ordering::Less,
        _ => return Err(Error::Unsupported),
    }))
}
