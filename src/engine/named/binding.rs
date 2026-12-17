//! Validate the immutable definition once and bind values to a fresh query per call.
use super::syntax;
use crate::{
    Error, Result, Value,
    engine::{data, expression::Predicate, ranking::OrderKey},
    query::{Order, Query},
    schema::{DataType, Direction, Record},
    views::{Expr, Functions, Parameter, Plan, UpdateMode},
};
use std::collections::HashSet;

#[cfg(test)]
#[path = "binding.tests.rs"]
mod tests;

const DECIMAL: u8 = 1;
const SIGNED: u8 = 2;
const UNSIGNED: u8 = 3;
const DURATION: u8 = 4;

/// Encodes a non-null view argument with an explicit type and little-endian payload.
pub struct ViewValue;

impl ViewValue {
    /// Encode a decimal as its signed coefficient and number of fractional digits.
    /// Binding checks both the declared scale and the precision of the coefficient.
    #[must_use]
    pub fn decimal(unscaled: i128, scale: u8) -> Value {
        [&[DECIMAL, scale][..], &unscaled.to_le_bytes()].concat()
    }

    /// Encode an `i64` argument.
    #[must_use]
    pub fn signed(value: i64) -> Value {
        [&[SIGNED][..], &value.to_le_bytes()].concat()
    }

    /// Encode a `u64` argument.
    #[must_use]
    pub fn unsigned(value: u64) -> Value {
        [&[UNSIGNED][..], &value.to_le_bytes()].concat()
    }

    /// Encode a bucket width. Binding requires 1 through `i64::MAX` nanoseconds.
    #[must_use]
    pub fn duration_ns(value: u64) -> Value {
        [&[DURATION][..], &value.to_le_bytes()].concat()
    }
}

pub(super) fn component(text: &str) -> Result<u8> {
    text.parse::<u8>()
        .ok()
        .filter(|&n| {
            n <= 38 && !text.starts_with('+') && (text.len() == 1 || !text.starts_with('0'))
        })
        .ok_or(Error::ContractMismatch)
}

enum Argument {
    Signed,
    Unsigned,
    Duration,
    Decimal { precision: u8, scale: u8 },
}

impl Argument {
    fn parse(ty: &DataType) -> Result<Self> {
        match (ty.name.as_str(), ty.parameters.as_slice()) {
            ("i64", []) => Ok(Self::Signed),
            ("u64", []) => Ok(Self::Unsigned),
            ("duration_ns", []) => Ok(Self::Duration),
            ("decimal", [p, s]) => {
                let precision = component(p)?;
                let scale = component(s)?;
                if precision == 0 || scale > precision {
                    return Err(Error::ContractMismatch);
                }
                Ok(Self::Decimal { precision, scale })
            }
            _ => Err(Error::ContractMismatch),
        }
    }

    fn example(&self) -> Value {
        match self {
            Self::Signed => ViewValue::signed(0),
            Self::Unsigned => ViewValue::unsigned(0),
            Self::Duration => ViewValue::duration_ns(1),
            Self::Decimal { scale, .. } => ViewValue::decimal(0, *scale),
        }
    }

    fn payload(self, value: &[u8]) -> Result<&[u8]> {
        match (self, value) {
            (Self::Signed, [SIGNED, bytes @ ..]) | (Self::Unsigned, [UNSIGNED, bytes @ ..])
                if bytes.len() == 8 =>
            {
                Ok(bytes)
            }
            (Self::Decimal { precision, scale }, [DECIMAL, actual, bytes @ ..])
                if scale == *actual =>
            {
                let raw = bytes.try_into().map_err(|_| Error::ContractMismatch)?;
                if i128::from_le_bytes(raw).unsigned_abs() >= 10_u128.pow(u32::from(precision)) {
                    return Err(Error::ContractMismatch);
                }
                Ok(bytes)
            }
            _ => Err(Error::ContractMismatch),
        }
    }
}

pub(super) fn validate_parameter(ty: &DataType) -> Result<()> {
    Argument::parse(ty).map(drop)
}

/// Typed predicates, grouping and reduction functions available to named views.
pub struct ViewFunctions;

fn boolean() -> DataType {
    DataType {
        name: "bool".into(),
        parameters: Vec::new(),
    }
}

impl Functions for ViewFunctions {
    fn result_type(&self, name: &str, args: &[DataType]) -> Result<DataType> {
        let result = boolean();
        let valid = match name {
            "and" => args.len() >= 2 && args.iter().all(|arg| arg == &result),
            "eq" | "ne" | "gt" | "ge" | "lt" | "le" => {
                let [field, rhs] = args else {
                    return Err(Error::ContractMismatch);
                };
                match (field.name.as_str(), field.parameters.as_slice()) {
                    ("i64" | "u64", []) => field == rhs,
                    ("decimal", [s]) => {
                        let scale = component(s)?;
                        field == rhs
                            || matches!(Argument::parse(rhs)?, Argument::Decimal { scale: n, .. } if n == scale)
                    }
                    _ => false,
                }
            }
            _ => return syntax::result_type(name, args),
        };
        valid.then_some(result).ok_or(Error::ContractMismatch)
    }
}

fn comparison(
    expr: &Expr,
    declarations: &[Parameter],
    used: &mut HashSet<usize>,
) -> Result<DataType> {
    let Expr::Call {
        function,
        args,
        data_type,
    } = expr
    else {
        return Err(Error::ContractMismatch);
    };
    let [
        Expr::Field {
            data_type: field, ..
        },
        rhs,
    ] = args.as_slice()
    else {
        return Err(Error::ContractMismatch);
    };
    let ty = match rhs {
        Expr::Parameter(name) => {
            let (index, param) = declarations
                .iter()
                .enumerate()
                .find(|(_, p)| &p.name == name)
                .ok_or(Error::ContractMismatch)?;
            used.insert(index);
            &param.data_type
        }
        Expr::Literal { data_type, .. } if matches!(data_type.name.as_str(), "i64" | "u64") => {
            data_type
        }
        _ => return Err(Error::ContractMismatch),
    };
    let result = ViewFunctions.result_type(function, &[field.clone(), ty.clone()])?;
    if result != boolean() || &result != data_type {
        return Err(Error::ContractMismatch);
    }
    Ok(result)
}

pub(super) fn validate(schema: &Record, plan: &Plan) -> Result<()> {
    if (!plan.definition.aggregate && !plan.group_by.is_empty())
        || !matches!(plan.definition.update_mode, UpdateMode::Synchronous)
        || plan
            .order
            .iter()
            .any(|key| key.direction != Direction::Ascending)
    {
        return Err(Error::Unsupported);
    }
    if !plan.order.is_empty() {
        OrderKey::bind(schema, &plan.order)?;
    }
    if plan.definition.expressions.is_empty() {
        return Err(Error::ContractMismatch);
    }
    let mut used = HashSet::new();
    if plan.definition.aggregate {
        syntax::validate(schema, plan, &mut used)?;
    } else {
        let mut available = data::field_indices(schema);
        for expr in &plan.definition.expressions {
            let Expr::Field { id, data_type } = expr else {
                return Err(Error::ContractMismatch);
            };
            let index = available.remove(id).ok_or(Error::ContractMismatch)?;
            if &schema.fields[index].data_type != data_type {
                return Err(Error::ContractMismatch);
            }
        }
    }
    if let Some(filter) = &plan.filter {
        if let Expr::Call {
            function,
            args,
            data_type,
        } = filter
            && function == "and"
        {
            let types = args
                .iter()
                .map(|term| comparison(term, &plan.parameters, &mut used))
                .collect::<Result<Vec<_>>>()?;
            if &ViewFunctions.result_type(function, &types)? != data_type {
                return Err(Error::ContractMismatch);
            }
        } else {
            comparison(filter, &plan.parameters, &mut used)?;
        }
    }
    if used.len() != plan.parameters.len() {
        return Err(Error::ContractMismatch);
    }
    let examples = plan
        .parameters
        .iter()
        .map(|p| Argument::parse(&p.data_type).map(|a| a.example()))
        .collect::<Result<Vec<_>>>()?;
    let bound = if plan.definition.aggregate {
        input(schema, plan, &examples)?.0
    } else {
        query(schema, plan, &examples)?
    };
    if let Some(filter) = bound.filter {
        Predicate::bind(schema, &filter)?;
    }
    Ok(())
}

fn substitute(expr: &mut Expr, declarations: &[Parameter], values: &[Value]) -> Result<()> {
    let Expr::Call { args, .. } = expr else {
        return Err(Error::ContractMismatch);
    };
    let [Expr::Field { data_type, .. }, rhs] = args.as_mut_slice() else {
        return Err(Error::ContractMismatch);
    };
    if let Expr::Parameter(name) = rhs {
        let (param, value) = declarations
            .iter()
            .zip(values)
            .find(|(p, _)| p.name == *name)
            .ok_or(Error::ContractMismatch)?;
        *rhs = Expr::Literal {
            data_type: data_type.clone(),
            value: Argument::parse(&param.data_type)?.payload(value)?.to_vec(),
        };
    }
    Ok(())
}

// Only catalog-owned plans reach this path. Validation proved every argument is used.
pub(super) fn query(schema: &Record, plan: &Plan, parameters: &[Value]) -> Result<Query> {
    if plan.definition.aggregate {
        return Err(Error::Unsupported);
    }
    let projection = plan
        .definition
        .expressions
        .iter()
        .map(|expr| match expr {
            Expr::Field { id, .. } => Ok(*id),
            _ => Err(Error::ContractMismatch),
        })
        .collect::<Result<_>>()?;
    bind(schema, plan, parameters, projection)
}

fn bind(schema: &Record, plan: &Plan, parameters: &[Value], projection: Vec<u32>) -> Result<Query> {
    if schema.contract_hash != plan.contract_hash || parameters.len() != plan.parameters.len() {
        return Err(Error::ContractMismatch);
    }
    let mut filter = plan.filter.clone();
    if let Some(expr) = &mut filter {
        let terms = match expr {
            Expr::Call { function, args, .. } if function == "and" => args.as_mut_slice(),
            term => std::slice::from_mut(term),
        };
        for term in terms {
            substitute(term, &plan.parameters, parameters)?;
        }
    }
    Ok(Query {
        range: None,
        filter,
        projection,
        order: if plan.order.is_empty() {
            Order::Ascending
        } else {
            Order::By(plan.order.clone())
        },
        limit: None,
        index: None,
    })
}

fn interval(plan: &Plan, parameters: &[Value], name: &str) -> Result<u64> {
    let (_, value) = plan
        .parameters
        .iter()
        .zip(parameters)
        .find(|(p, _)| p.name == name)
        .ok_or(Error::ContractMismatch)?;
    let [DURATION, bytes @ ..] = value.as_slice() else {
        return Err(Error::ContractMismatch);
    };
    let ns = u64::from_le_bytes(bytes.try_into().map_err(|_| Error::ContractMismatch)?);
    if ns == 0 || ns > i64::MAX.cast_unsigned() {
        return Err(Error::ContractMismatch);
    }
    Ok(ns)
}

// Order and predicate columns are bound separately by the scan.
pub(super) fn input(
    schema: &Record,
    plan: &Plan,
    parameters: &[Value],
) -> Result<(Query, Vec<u64>)> {
    if !plan.definition.aggregate {
        return Err(Error::Unsupported);
    }
    let projection = aggregate_projection(schema, plan);
    if projection.is_empty() {
        return Err(Error::InvalidSchema);
    }
    let mut intervals = Vec::with_capacity(plan.group_by.len());
    for expr in &plan.group_by {
        intervals.push(match expr {
            Expr::Field { .. } => 0,
            Expr::Call { args, .. } => {
                let [_, Expr::Parameter(name)] = args.as_slice() else {
                    return Err(Error::ContractMismatch);
                };
                interval(plan, parameters, name)?
            }
            _ => return Err(Error::ContractMismatch),
        });
    }
    Ok((bind(schema, plan, parameters, projection)?, intervals))
}

pub(super) fn aggregate_projection(schema: &Record, plan: &Plan) -> Vec<u32> {
    let mut projection = Vec::new();
    for expr in plan.group_by.iter().chain(&plan.definition.expressions) {
        let args = match expr {
            Expr::Call { args, .. } => args.as_slice(),
            field => std::slice::from_ref(field),
        };
        for arg in args {
            if let Expr::Field { id, .. } = arg
                && !projection.contains(id)
            {
                projection.push(*id);
            }
        }
    }
    if projection.is_empty() {
        projection.extend(schema.fields.first().map(|field| field.id));
    }
    projection
}
