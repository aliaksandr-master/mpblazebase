//! Durable typed rules for standalone owners. File-local tags are independent
//! of the order of the public enum variants.
use super::{
    Digest,
    codec::{Input, Out},
};
use crate::{
    Error, Result,
    compaction::ttl::{Deadline, DeleteSelector, Interval, IntervalUnit, Recovery, Rule},
    schema::DataType,
    views::Expr,
};
use std::num::NonZeroU64;

const UNITS: [IntervalUnit; 11] = [
    IntervalUnit::Nanosecond,
    IntervalUnit::Microsecond,
    IntervalUnit::Millisecond,
    IntervalUnit::Second,
    IntervalUnit::Minute,
    IntervalUnit::Hour,
    IntervalUnit::Day,
    IntervalUnit::Week,
    IntervalUnit::Month,
    IntervalUnit::Quarter,
    IntervalUnit::Year,
];

fn write_type(out: &mut Out, ty: &DataType) -> Result<()> {
    out.bytes(ty.name.as_bytes())?;
    out.count(ty.parameters.len())?;
    for param in &ty.parameters {
        out.bytes(param.as_bytes())?;
    }
    Ok(())
}

fn read_type(input: &mut Input<'_>) -> Result<DataType> {
    Ok(DataType {
        name: input.string()?,
        parameters: input.list(64, Input::string)?,
    })
}

fn write_expr(out: &mut Out, expr: &Expr) -> Result<()> {
    match expr {
        Expr::Field { id, data_type } => {
            out.byte(0)?;
            write_type(out, data_type)?;
            out.put(&id.to_le_bytes())
        }
        Expr::Literal { value, data_type } => {
            out.byte(1)?;
            write_type(out, data_type)?;
            out.bytes(value)
        }
        Expr::Call {
            function,
            args,
            data_type,
        } => {
            out.byte(2)?;
            write_type(out, data_type)?;
            out.bytes(function.as_bytes())?;
            out.count(args.len())?;
            for arg in args {
                write_expr(out, arg)?;
            }
            Ok(())
        }
        Expr::Parameter(_) => Err(Error::Unsupported),
    }
}

fn read_expr(input: &mut Input<'_>, depth: usize) -> Result<Expr> {
    if depth > 64 {
        return Err(Error::Corrupt);
    }
    let tag = input.byte()?;
    let data_type = read_type(input)?;
    match tag {
        0 => Ok(Expr::Field {
            id: input.u32()?,
            data_type,
        }),
        1 => Ok(Expr::Literal {
            value: input.bytes()?.to_vec(),
            data_type,
        }),
        2 => Ok(Expr::Call {
            function: input.string()?,
            args: input.list(4096, |i| read_expr(i, depth + 1))?,
            data_type,
        }),
        _ => Err(Error::Corrupt),
    }
}

fn write_deadline(out: &mut Out, deadline: &Deadline) -> Result<()> {
    write_expr(out, &deadline.expression)?;
    if let Some(interval) = deadline.interval {
        let tag = UNITS
            .iter()
            .position(|u| std::mem::discriminant(u) == std::mem::discriminant(&interval.unit))
            .ok_or(Error::Unsupported)?;
        out.byte(u8::try_from(tag + 1).map_err(|_| Error::Unsupported)?)?;
        out.put(&interval.amount.to_le_bytes())?;
    } else {
        out.byte(0)?;
    }
    Ok(())
}

fn read_deadline(input: &mut Input<'_>) -> Result<Deadline> {
    let expression = read_expr(input, 0)?;
    let interval = match input.byte()? {
        0 => None,
        tag => Some(Interval {
            unit: *UNITS.get(usize::from(tag - 1)).ok_or(Error::Corrupt)?,
            amount: input.i64()?,
        }),
    };
    Ok(Deadline {
        expression,
        interval,
    })
}

fn write_at(out: &mut Out, deadline: &Deadline, filter: Option<&Expr>) -> Result<()> {
    write_deadline(out, deadline)?;
    out.byte(u8::from(filter.is_some()))?;
    if let Some(expr) = filter {
        write_expr(out, expr)?;
    }
    Ok(())
}

fn read_filter(input: &mut Input<'_>) -> Result<Option<Expr>> {
    input.flag()?.then(|| read_expr(input, 0)).transpose()
}

pub(super) fn write(out: &mut Out, rule: &Rule) -> Result<()> {
    match rule {
        Rule::DeleteWhere(expr) => {
            out.byte(0)?;
            write_expr(out, expr)
        }
        Rule::Delete { deadline, filter } => {
            out.byte(1)?;
            write_at(out, deadline, filter.as_ref())
        }
        Rule::NamedDelete {
            name,
            selector,
            recovery,
        } => {
            out.byte(2)?;
            out.bytes(name.as_bytes())?;
            let seconds = match recovery {
                Recovery::Disabled => 0,
                Recovery::RetainFor(n) => n.get(),
            };
            out.put(&seconds.to_le_bytes())?;
            match selector {
                DeleteSelector::Where(expr) => {
                    out.byte(0)?;
                    write_expr(out, expr)
                }
                DeleteSelector::At { deadline, filter } => {
                    out.byte(1)?;
                    write_at(out, deadline, filter.as_ref())
                }
            }
        }
        Rule::ResetColumn { deadline, field } => {
            out.byte(3)?;
            write_deadline(out, deadline)?;
            out.put(&field.to_le_bytes())
        }
        _ => Err(Error::Unsupported),
    }
}

pub(super) fn read(input: &mut Input<'_>) -> Result<Rule> {
    Ok(match input.byte()? {
        0 => Rule::DeleteWhere(read_expr(input, 0)?),
        1 => Rule::Delete {
            deadline: read_deadline(input)?,
            filter: read_filter(input)?,
        },
        2 => {
            let name = input.string()?;
            let recovery =
                NonZeroU64::new(input.u64()?).map_or(Recovery::Disabled, Recovery::RetainFor);
            let selector = match input.byte()? {
                0 => DeleteSelector::Where(read_expr(input, 0)?),
                1 => DeleteSelector::At {
                    deadline: read_deadline(input)?,
                    filter: read_filter(input)?,
                },
                _ => return Err(Error::Corrupt),
            };
            Rule::NamedDelete {
                name,
                selector,
                recovery,
            }
        }
        3 => Rule::ResetColumn {
            deadline: read_deadline(input)?,
            field: input.u32()?,
        },
        _ => return Err(Error::Corrupt),
    })
}

// Keep protection stable across spelling changes in equivalent bound calls.
// This normalization does not change the stored policy or the public AST.
fn canonical(expr: &mut Expr) {
    if let Expr::Call { function, args, .. } = expr {
        function.make_ascii_lowercase();
        let name = match function.as_str() {
            "=" => "eq",
            "!=" => "ne",
            "<" => "lt",
            "<=" => "le",
            ">" => "gt",
            ">=" => "ge",
            "addyears" => "ttl_add_year",
            _ => function.as_str(),
        };
        if function != name {
            *function = name.to_owned();
        }
        for arg in args {
            canonical(arg);
        }
    }
}

fn canonical_deadline(deadline: &mut Deadline) {
    canonical(&mut deadline.expression);
    if let Some(interval) = deadline.interval.take() {
        let function = match interval.unit {
            IntervalUnit::Nanosecond => "ttl_add_nanosecond",
            IntervalUnit::Microsecond => "ttl_add_microsecond",
            IntervalUnit::Millisecond => "ttl_add_millisecond",
            IntervalUnit::Second => "ttl_add_second",
            IntervalUnit::Minute => "ttl_add_minute",
            IntervalUnit::Hour => "ttl_add_hour",
            IntervalUnit::Day => "ttl_add_day",
            IntervalUnit::Week => "ttl_add_week",
            IntervalUnit::Month => "ttl_add_month",
            IntervalUnit::Quarter => "ttl_add_quarter",
            IntervalUnit::Year => "ttl_add_year",
        };
        let data_type = super::policy::ty("timestamp");
        let value = std::mem::replace(&mut deadline.expression, super::policy::literal_int(0));
        deadline.expression = Expr::Call {
            function: function.into(),
            args: vec![value, super::policy::literal_int(interval.amount)],
            data_type,
        };
    }
}

pub(super) fn identity(rule: &Rule) -> Result<Digest> {
    let mut out = Out::default();
    if let Rule::NamedDelete { name, .. } = rule {
        out.byte(2)?;
        out.bytes(name.as_bytes())?;
    } else {
        let mut normalized = rule.clone();
        match &mut normalized {
            Rule::DeleteWhere(expr) => canonical(expr),
            Rule::Delete { deadline, filter } => {
                canonical_deadline(deadline);
                if let Some(expr) = filter {
                    canonical(expr);
                }
            }
            Rule::ResetColumn { deadline, .. } => canonical_deadline(deadline),
            _ => return Err(Error::Unsupported),
        }
        write(&mut out, &normalized)?;
    }
    Ok(out.digest())
}
