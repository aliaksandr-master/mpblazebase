pub(super) use super::eval::eval;
use super::{MAX_DEPTH, MAX_NODES, expression_type, ty};
use crate::{
    Error, Result,
    schema::{DataType, Record},
    views::Expr,
};
use crate::{
    compaction::ttl::{Interval, IntervalUnit},
    engine::Cell,
};
#[derive(Clone, Debug, PartialEq)]
pub(super) enum Value {
    Null,
    Bool(bool),
    Int(i128),
    UInt(u128),
    Text(String),
}
fn integer(t: &DataType) -> bool {
    t.parameters.is_empty()
        && matches!(
            t.name.as_str(),
            "i8" | "i16" | "i32" | "i64" | "i128" | "u8" | "u16" | "u32" | "u64" | "u128"
        )
}
fn supported(t: &DataType) -> bool {
    integer(t) || *t == ty("timestamp") || *t == ty("bool") || *t == ty("utf8") || *t == ty("null")
}
pub(super) fn check(
    schema: &Record,
    e: &Expr,
    clock: bool,
    depth: usize,
    nodes: &mut usize,
) -> Result<(DataType, bool)> {
    *nodes += 1;
    if depth >= MAX_DEPTH || *nodes > MAX_NODES {
        return Err(Error::ContractMismatch);
    }
    let declared = expression_type(e)?;
    if !supported(declared) {
        return Err(Error::Unsupported);
    }
    let (actual, fields) = match e {
        Expr::Parameter(_) => return Err(Error::Unsupported),
        Expr::Field { id, data_type } => {
            if !schema
                .fields
                .iter()
                .any(|f| f.id == *id && f.data_type == *data_type)
            {
                return Err(Error::ContractMismatch);
            }
            (data_type.clone(), true)
        }
        Expr::Literal { data_type, value } => {
            decode(data_type, value)?;
            (data_type.clone(), false)
        }
        Expr::Call { function, args, .. } => {
            if function.len() > 64 || args.len() > MAX_NODES {
                return Err(Error::Unsupported);
            }
            let f = function.to_ascii_lowercase();
            let mut types = Vec::new();
            let mut fields = false;
            for a in args {
                let (t, has) = check(schema, a, clock, depth + 1, nodes)?;
                types.push(t);
                fields |= has;
            }
            let all = |t: &DataType| types.iter().all(|x| x == t || *x == ty("null"));
            let out = match f.as_str() {
                "ttl_cutoff" if clock && args.is_empty() => ty("timestamp"),
                "and" | "or" if args.len() == 2 && all(&ty("bool")) => ty("bool"),
                "not" if args.len() == 1 && all(&ty("bool")) => ty("bool"),
                "is_null" | "is_not_null" if args.len() == 1 => ty("bool"),
                "eq" | "ne" | "lt" | "le" | "gt" | "ge" | "=" | "!=" | "<" | "<=" | ">" | ">="
                    if args.len() == 2
                        && (types[0] == types[1]
                            || integer(&types[0]) && integer(&types[1])
                            || types.contains(&ty("null"))) =>
                {
                    ty("bool")
                }
                "greatest" if !args.is_empty() && all(&ty("timestamp")) => ty("timestamp"),
                "addyears"
                | "ttl_add_year"
                | "ttl_add_month"
                | "ttl_add_quarter"
                | "ttl_add_week"
                | "ttl_add_day"
                | "ttl_add_hour"
                | "ttl_add_minute"
                | "ttl_add_second"
                | "ttl_add_millisecond"
                | "ttl_add_microsecond"
                | "ttl_add_nanosecond"
                    if args.len() == 2 && types[0] == ty("timestamp") && integer(&types[1]) =>
                {
                    ty("timestamp")
                }
                _ => return Err(Error::Unsupported),
            };
            (out, fields)
        }
    };
    if *declared != actual {
        return Err(Error::ContractMismatch);
    }
    Ok((actual, fields))
}
pub(super) fn decode(t: &DataType, b: &[u8]) -> Result<Value> {
    if b.len() > crate::config::MAX_CONFIG_BYTES {
        return Err(Error::ContractMismatch);
    }
    let bad = || Error::ContractMismatch;
    Ok(match t.name.as_str() {
        "null" if b.is_empty() => Value::Null,
        "bool" => match b {
            [0] => Value::Bool(false),
            [1] => Value::Bool(true),
            _ => return Err(bad()),
        },
        "utf8" => Value::Text(String::from_utf8(b.to_vec()).map_err(|_| bad())?),
        "timestamp" | "i64" => Value::Int(i128::from(i64::from_le_bytes(
            b.try_into().map_err(|_| bad())?,
        ))),
        "i8" => Value::Int(i128::from(i8::from_le_bytes(
            b.try_into().map_err(|_| bad())?,
        ))),
        "i16" => Value::Int(i128::from(i16::from_le_bytes(
            b.try_into().map_err(|_| bad())?,
        ))),
        "i32" => Value::Int(i128::from(i32::from_le_bytes(
            b.try_into().map_err(|_| bad())?,
        ))),
        "i128" => Value::Int(i128::from_le_bytes(b.try_into().map_err(|_| bad())?)),
        "u8" => Value::Int(i128::from(u8::from_le_bytes(
            b.try_into().map_err(|_| bad())?,
        ))),
        "u16" => Value::Int(i128::from(u16::from_le_bytes(
            b.try_into().map_err(|_| bad())?,
        ))),
        "u32" => Value::Int(i128::from(u32::from_le_bytes(
            b.try_into().map_err(|_| bad())?,
        ))),
        "u64" => Value::Int(i128::from(u64::from_le_bytes(
            b.try_into().map_err(|_| bad())?,
        ))),
        "u128" => Value::UInt(u128::from_le_bytes(b.try_into().map_err(|_| bad())?)),
        _ => return Err(Error::Unsupported),
    })
}
pub(super) fn cell(c: &Cell) -> Result<Value> {
    Ok(match c {
        Cell::Null => Value::Null,
        Cell::Bool(x) => Value::Bool(*x),
        Cell::Utf8(x) => Value::Text(x.clone()),
        Cell::I8(x) => Value::Int((*x).into()),
        Cell::I16(x) => Value::Int((*x).into()),
        Cell::I32(x) => Value::Int((*x).into()),
        Cell::I64(x) => Value::Int((*x).into()),
        Cell::I128(x) => Value::Int(*x),
        Cell::U8(x) => Value::Int((*x).into()),
        Cell::U16(x) => Value::Int((*x).into()),
        Cell::U32(x) => Value::Int((*x).into()),
        Cell::U64(x) => Value::Int((*x).into()),
        Cell::U128(x) => Value::UInt(*x),
        _ => return Err(Error::Unsupported),
    })
}
pub(super) fn unit(name: &str) -> Result<IntervalUnit> {
    Ok(
        match name
            .strip_prefix("ttl_add_")
            .unwrap_or(name)
            .to_ascii_lowercase()
            .as_str()
        {
            "nanosecond" => IntervalUnit::Nanosecond,
            "microsecond" => IntervalUnit::Microsecond,
            "millisecond" => IntervalUnit::Millisecond,
            "second" => IntervalUnit::Second,
            "minute" => IntervalUnit::Minute,
            "hour" => IntervalUnit::Hour,
            "day" => IntervalUnit::Day,
            "week" => IntervalUnit::Week,
            "month" => IntervalUnit::Month,
            "quarter" => IntervalUnit::Quarter,
            "year" | "addyears" => IntervalUnit::Year,
            _ => return Err(Error::Unsupported),
        },
    )
}
pub(super) fn shift(timestamp: i64, interval: Interval) -> Result<i64> {
    let scale: i128 = match interval.unit {
        IntervalUnit::Nanosecond => 1,
        IntervalUnit::Microsecond => 1_000,
        IntervalUnit::Millisecond => 1_000_000,
        IntervalUnit::Second => 1_000_000_000,
        IntervalUnit::Minute => 60_000_000_000,
        IntervalUnit::Hour => 3_600_000_000_000,
        IntervalUnit::Day => 86_400_000_000_000,
        IntervalUnit::Week => 604_800_000_000_000,
        IntervalUnit::Month | IntervalUnit::Quarter | IntervalUnit::Year => {
            return calendar(timestamp, interval);
        }
    };
    i64::try_from(i128::from(timestamp) + i128::from(interval.amount) * scale)
        .map_err(|_| Error::ContractMismatch)
}
fn calendar(timestamp: i64, interval: Interval) -> Result<i64> {
    let months = interval
        .amount
        .checked_mul(match interval.unit {
            IntervalUnit::Year => 12,
            IntervalUnit::Quarter => 3,
            _ => 1,
        })
        .ok_or(Error::ContractMismatch)?;
    let instant = jiff::Timestamp::from_nanosecond(i128::from(timestamp))
        .map_err(|_| Error::ContractMismatch)?;
    let civil = jiff::tz::Offset::UTC.to_datetime(instant);
    let total = i64::from(civil.year())
        .checked_mul(12)
        .and_then(|value| value.checked_add(i64::from(civil.month()) - 1))
        .and_then(|value| value.checked_add(months))
        .ok_or(Error::ContractMismatch)?;
    let year = i16::try_from(total.div_euclid(12)).map_err(|_| Error::ContractMismatch)?;
    let month = i8::try_from(total.rem_euclid(12) + 1).map_err(|_| Error::ContractMismatch)?;
    let mut day = civil.day();
    let date = loop {
        if let Ok(date) = jiff::civil::Date::new(year, month, day) {
            break date;
        }
        day -= 1;
        if day == 0 {
            return Err(Error::ContractMismatch);
        }
    };
    let days = date.duration_since(jiff::civil::date(1970, 1, 1)).as_secs() / 86_400;
    let nanos = i128::from(days) * 86_400_000_000_000
        + i128::from(timestamp.rem_euclid(86_400_000_000_000));
    i64::try_from(nanos).map_err(|_| Error::ContractMismatch)
}
