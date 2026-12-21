//! One typed TTL expression language shared by TOML and direct Rust rules.
mod bind;
mod eval;
mod expr;
mod parse;
#[cfg(test)]
#[path = "policy.tests.rs"]
mod tests;

use crate::compaction::ttl::{Deadline, DeleteSelector, Rule};
use crate::{
    Error, Result,
    schema::{DataType, Record},
    views::Expr,
};
pub(in crate::engine) use bind::{bind, bind_stored};
const MAX_DEPTH: usize = 64;
const MAX_NODES: usize = 4096;
pub(super) fn ty(name: &str) -> DataType {
    DataType {
        name: name.into(),
        parameters: if name == "timestamp" {
            vec!["ns".into()]
        } else {
            vec![]
        },
    }
}
pub(super) fn literal_int(n: i64) -> Expr {
    Expr::Literal {
        data_type: ty("i64"),
        value: n.to_le_bytes().to_vec(),
    }
}
fn call(name: &str, args: Vec<Expr>, data_type: DataType) -> Expr {
    Expr::Call {
        function: name.into(),
        args,
        data_type,
    }
}
fn expression_type(e: &Expr) -> Result<&DataType> {
    match e {
        Expr::Field { data_type, .. }
        | Expr::Literal { data_type, .. }
        | Expr::Call { data_type, .. } => Ok(data_type),
        Expr::Parameter(_) => Err(Error::Unsupported),
    }
}
fn condition(schema: &Record, e: &Expr, standalone: bool) -> Result<()> {
    let mut nodes = 0;
    let (t, fields) = expr::check(schema, e, true, 0, &mut nodes)?;
    if t != ty("bool") || (standalone && !fields) {
        return Err(Error::ContractMismatch);
    }
    Ok(())
}
fn deadline(schema: &Record, d: &Deadline) -> Result<()> {
    let mut nodes = 0;
    let (t, fields) = expr::check(schema, &d.expression, false, 0, &mut nodes)?;
    if t != ty("timestamp") || !fields {
        return Err(Error::ContractMismatch);
    }
    if let Some(i) = d.interval {
        expr::shift(0, i)?;
    }
    Ok(())
}
fn selector(schema: &Record, s: &DeleteSelector) -> Result<()> {
    match s {
        DeleteSelector::Where(e) => condition(schema, e, true),
        DeleteSelector::At {
            deadline: d,
            filter,
        } => {
            deadline(schema, d)?;
            if let Some(e) = filter {
                condition(schema, e, false)?;
            }
            Ok(())
        }
    }
}
pub(in crate::engine) fn validate(schema: &Record, rules: &[Rule]) -> Result<()> {
    validate_stored(schema, rules)?;
    validate_windows(rules)
}

pub(in crate::engine) fn validate_windows(rules: &[Rule]) -> Result<()> {
    for rule in rules {
        if let Rule::NamedDelete {
            recovery: crate::compaction::ttl::Recovery::RetainFor(period),
            ..
        } = rule
        {
            bind::recovery_duration(period.get())?;
        }
    }
    Ok(())
}

// Opening an already published policy must never depend on the wall clock.
pub(super) fn validate_stored(schema: &Record, rules: &[Rule]) -> Result<()> {
    if rules.len() > MAX_NODES {
        return Err(Error::ContractMismatch);
    }
    let mut names = std::collections::HashSet::new();
    for r in rules {
        match r {
            Rule::DeleteWhere(e) => condition(schema, e, true)?,
            Rule::Delete {
                deadline: d,
                filter,
            } => {
                deadline(schema, d)?;
                if let Some(e) = filter {
                    condition(schema, e, false)?;
                }
            }
            Rule::NamedDelete {
                name,
                selector: s,
                recovery,
            } => {
                if name.trim().is_empty() || name.len() > 1024 || !names.insert(name) {
                    return Err(Error::ContractMismatch);
                }
                selector(schema, s)?;
                if let crate::compaction::ttl::Recovery::RetainFor(period) = recovery {
                    i64::try_from(i128::from(period.get()) * 1_000_000_000)
                        .map_err(|_| Error::ContractMismatch)?;
                }
            }
            Rule::ResetColumn { deadline: d, field } => {
                deadline(schema, d)?;
                if !schema.fields.iter().any(|f| f.id == *field)
                    || schema.key_fields.contains(field)
                    || schema.revision_field == Some(*field)
                    || schema.sort_key.iter().any(|k| k.field == *field)
                {
                    return Err(Error::ContractMismatch);
                }
            }
            _ => return Err(Error::Unsupported),
        }
    }
    Ok(())
}
fn due(schema: &Record, d: &Deadline, row: &crate::engine::Row, cutoff: i64) -> Result<bool> {
    match expr::eval(schema, &d.expression, row, cutoff, 0)? {
        expr::Value::Null => Ok(false),
        expr::Value::Int(t) => {
            let t = i64::try_from(t).map_err(|_| Error::ContractMismatch)?;
            let t = if let Some(i) = d.interval {
                expr::shift(t, i)?
            } else {
                t
            };
            Ok(t <= cutoff)
        }
        _ => Err(Error::ContractMismatch),
    }
}
fn predicate(schema: &Record, e: &Expr, row: &crate::engine::Row, cutoff: i64) -> Result<bool> {
    Ok(matches!(
        expr::eval(schema, e, row, cutoff, 0)?,
        expr::Value::Bool(true)
    ))
}
pub(in crate::engine) fn matches(
    schema: &Record,
    rule: &Rule,
    row: &crate::engine::Row,
    cutoff: i64,
) -> Result<bool> {
    match rule {
        Rule::DeleteWhere(e) => predicate(schema, e, row, cutoff),
        Rule::Delete {
            deadline: d,
            filter,
        } => Ok(due(schema, d, row, cutoff)?
            && match filter {
                Some(e) => predicate(schema, e, row, cutoff)?,
                None => true,
            }),
        Rule::NamedDelete { selector: s, .. } => match s {
            DeleteSelector::Where(e) => predicate(schema, e, row, cutoff),
            DeleteSelector::At {
                deadline: d,
                filter,
            } => Ok(due(schema, d, row, cutoff)?
                && match filter {
                    Some(e) => predicate(schema, e, row, cutoff)?,
                    None => true,
                }),
        },
        Rule::ResetColumn { deadline: d, .. } => due(schema, d, row, cutoff),
        _ => Err(Error::Unsupported),
    }
}
