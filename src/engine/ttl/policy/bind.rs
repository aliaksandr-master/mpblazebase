use super::{MAX_NODES, parse, validate_stored};
use crate::{
    Error, Result,
    compaction::ttl::{Deadline, DeleteSelector, Recovery, Rule},
    config::Settings,
    schema::Record,
};
use std::num::NonZeroU64;
use toml_edit::{DocumentMut, Table};
fn text<'a>(table: &'a Table, key: &str) -> Result<Option<&'a str>> {
    table
        .get(key)
        .map(|v| v.as_str().ok_or(Error::ContractMismatch))
        .transpose()
}
fn period(s: &str) -> Result<NonZeroU64> {
    let split = s.len().checked_sub(1).ok_or(Error::ContractMismatch)?;
    let number = s.get(..split).ok_or(Error::ContractMismatch)?;
    let unit = s.get(split..).ok_or(Error::ContractMismatch)?;
    if number.is_empty() || !number.bytes().all(|c| c.is_ascii_digit()) {
        return Err(Error::ContractMismatch);
    }
    let n = number.parse::<u64>().map_err(|_| Error::ContractMismatch)?;
    let scale = match unit {
        "s" => 1,
        "m" => 60,
        "h" => 3600,
        "d" => 86_400,
        "w" => 604_800,
        _ => return Err(Error::ContractMismatch),
    };
    let seconds = n.checked_mul(scale).ok_or(Error::ContractMismatch)?;
    NonZeroU64::new(seconds).ok_or(Error::ContractMismatch)
}

pub(super) fn recovery_duration(seconds: u64) -> Result<()> {
    let nanos = i64::try_from(
        seconds
            .checked_mul(1_000_000_000)
            .ok_or(Error::ContractMismatch)?,
    )
    .map_err(|_| Error::ContractMismatch)?;
    let current = super::super::now()?;
    current.checked_add(nanos).ok_or(Error::ContractMismatch)?;
    Ok(())
}
pub(in crate::engine) fn bind(settings: &Settings, schema: &Record) -> Result<Option<Vec<Rule>>> {
    let result = bind_stored(settings, schema)?;
    if let Some(rules) = &result {
        super::validate_windows(rules)?;
    }
    Ok(result)
}

pub(in crate::engine) fn bind_stored(
    settings: &Settings,
    schema: &Record,
) -> Result<Option<Vec<Rule>>> {
    if settings.toml.len() > crate::config::MAX_CONFIG_BYTES {
        return Err(Error::ContractMismatch);
    }
    let document = settings
        .toml
        .parse::<DocumentMut>()
        .map_err(|_| Error::ContractMismatch)?;
    let Some(item) = document.get("ttl") else {
        return Ok(None);
    };
    if item.as_array().is_some_and(toml_edit::Array::is_empty) {
        return Ok(Some(Vec::new()));
    }
    let tables = item.as_array_of_tables().ok_or(Error::ContractMismatch)?;
    if tables.len() > MAX_NODES {
        return Err(Error::ContractMismatch);
    }
    let mut rules = Vec::with_capacity(tables.len());
    for table in tables {
        let action = text(table, "action")?.unwrap_or("delete");
        if !matches!(action, "delete" | "reset_column") {
            return Err(Error::Unsupported);
        }
        let allowed = if action == "delete" {
            &[
                "action",
                "name",
                "deadline",
                "condition",
                "recoverable",
                "recovery_period",
            ][..]
        } else {
            &["action", "deadline", "field"][..]
        };
        if table.iter().any(|(k, _)| !allowed.contains(&k)) {
            return Err(Error::ContractMismatch);
        }
        let deadline = text(table, "deadline")?
            .map(|s| {
                parse::parse(schema, s, false).map(|expression| Deadline {
                    expression,
                    interval: None,
                })
            })
            .transpose()?;
        let condition = text(table, "condition")?
            .map(|s| parse::parse(schema, s, true))
            .transpose()?;
        if action == "reset_column" {
            let name = text(table, "field")?.ok_or(Error::ContractMismatch)?;
            let field = schema
                .fields
                .iter()
                .find(|f| f.name == name)
                .ok_or(Error::ContractMismatch)?
                .id;
            rules.push(Rule::ResetColumn {
                deadline: deadline.ok_or(Error::ContractMismatch)?,
                field,
            });
            continue;
        }
        let name = text(table, "name")?;
        let recoverable = table
            .get("recoverable")
            .map(|v| v.as_bool().ok_or(Error::ContractMismatch))
            .transpose()?
            .unwrap_or(false);
        let recovery_period = text(table, "recovery_period")?;
        if recoverable != recovery_period.is_some() || recoverable && name.is_none() {
            return Err(Error::ContractMismatch);
        }
        let recovery = if let Some(s) = recovery_period {
            Recovery::RetainFor(period(s)?)
        } else {
            Recovery::Disabled
        };
        let selector = match (deadline, condition) {
            (Some(deadline), filter) => DeleteSelector::At { deadline, filter },
            (None, Some(e)) => DeleteSelector::Where(e),
            _ => return Err(Error::ContractMismatch),
        };
        rules.push(if let Some(name) = name {
            Rule::NamedDelete {
                name: name.into(),
                selector,
                recovery,
            }
        } else {
            match selector {
                DeleteSelector::Where(e) => Rule::DeleteWhere(e),
                DeleteSelector::At { deadline, filter } => Rule::Delete { deadline, filter },
            }
        });
    }
    validate_stored(schema, &rules)?;
    Ok(Some(rules))
}
