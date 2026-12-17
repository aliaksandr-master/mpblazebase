//! Versioned, length-delimited fingerprints for immutable view plans.

use crate::schema::{DataType, Direction, Record};
use crate::views::{Expr, Plan, UpdateMode};
use crate::{Error, Result};
use std::collections::BTreeSet;
use std::fmt::Write;

#[cfg(test)]
#[path = "fingerprint.tests.rs"]
mod tests;

// Changing a function's semantics requires bumping its version here.
const FUNCTIONS: &str = "and@1,eq@1,ge@1,gt@1,le@1,lt@1,ne@1";

const AGGREGATES: &str =
    "close@1,count@1,high@1,low@1,max@1,mean@1,min@1,open@1,sum@1,time_bucket@1";

fn registry_hash(plan: &Plan) -> blake3::Hash {
    let mut registry = blake3::Hasher::new();
    registry
        .update(b"MPBlazeBase/view-functions/v1/")
        .update(FUNCTIONS.as_bytes());
    if plan.definition.aggregate {
        registry
            .update(AGGREGATES.as_bytes())
            .update(&crate::engine::Measure::VERSION.to_le_bytes());
    }
    registry.finalize()
}

struct Encoder {
    hash: blake3::Hasher,
    remaining: usize,
}

impl Encoder {
    fn count(&mut self, length: usize) {
        self.hash.update(&(length as u64).to_le_bytes());
    }

    fn bytes(&mut self, value: &[u8]) {
        self.count(value.len());
        self.hash.update(value);
    }

    fn data_type(&mut self, ty: &DataType) {
        self.bytes(ty.name.as_bytes());
        self.count(ty.parameters.len());
        for parameter in &ty.parameters {
            self.bytes(parameter.as_bytes());
        }
    }

    fn expr(&mut self, expr: &Expr, depth: usize) -> Result<()> {
        if depth > 32 || self.remaining == 0 {
            return Err(Error::ContractMismatch);
        }
        self.remaining -= 1;
        match expr {
            Expr::Parameter(name) => {
                self.hash.update(b"P");
                self.bytes(name.as_bytes());
            }
            Expr::Field { id, data_type } => {
                self.hash.update(b"F").update(&id.to_le_bytes());
                self.data_type(data_type);
            }
            Expr::Literal { data_type, value } => {
                self.hash.update(b"L");
                self.data_type(data_type);
                self.bytes(value);
            }
            Expr::Call {
                function,
                args,
                data_type,
            } => {
                self.hash.update(b"C");
                self.bytes(function.as_bytes());
                self.data_type(data_type);
                self.count(args.len());
                for arg in args {
                    self.expr(arg, depth + 1)?;
                }
            }
        }
        Ok(())
    }
}

fn fingerprint(schema: &Record, plan: &Plan, registry: blake3::Hash) -> Result<blake3::Hash> {
    if (!plan.definition.aggregate && !plan.group_by.is_empty())
        || plan.contract_hash != schema.contract_hash
    {
        return Err(Error::ContractMismatch);
    }
    let mut encoder = Encoder {
        hash: blake3::Hasher::new(),
        remaining: 4096,
    };
    encoder
        .hash
        .update(b"MPBlazeBase/view/v1")
        .update(&schema.version.to_le_bytes());
    encoder.bytes(&schema.schema_hash);
    encoder.bytes(&plan.contract_hash);
    encoder.bytes(registry.as_bytes());
    let definition = &plan.definition;
    encoder.bytes(definition.name.as_bytes());
    let mode = match definition.update_mode {
        UpdateMode::Synchronous => 0,
        UpdateMode::Asynchronous => 1,
    };
    encoder.hash.update(&[mode, u8::from(definition.aggregate)]);
    encoder.count(plan.parameters.len());
    for parameter in &plan.parameters {
        encoder.bytes(parameter.name.as_bytes());
        encoder.data_type(&parameter.data_type);
    }
    encoder.count(definition.expressions.len());
    for expr in &definition.expressions {
        encoder.expr(expr, 1)?;
    }
    encoder.hash.update(&[u8::from(plan.filter.is_some())]);
    if let Some(filter) = &plan.filter {
        encoder.expr(filter, 1)?;
    }
    if definition.aggregate {
        encoder.count(plan.group_by.len());
        for expr in &plan.group_by {
            encoder.expr(expr, 1)?;
        }
    }
    encoder.count(plan.order.len());
    for key in &plan.order {
        let direction = match key.direction {
            Direction::Ascending => 0,
            Direction::Descending => 1,
        };
        encoder
            .hash
            .update(&key.field.to_le_bytes())
            .update(&[direction]);
    }
    Ok(encoder.hash.finalize())
}

pub(super) fn seal(schema: &Record, plan: &mut Plan) -> Result<()> {
    let registry = registry_hash(plan);
    let digest = fingerprint(schema, plan, registry)?;
    plan.view_hash = digest.as_bytes().to_vec();
    plan.functions_hash = registry.as_bytes().to_vec();
    Ok(())
}

// Only the catalog's pinned plan is trusted. The supplied tree must match
// both its advertised digest and the one sealed at catalog construction.
pub(super) fn verify(schema: &Record, plan: &Plan, expected: &Plan) -> Result<()> {
    let registry = registry_hash(plan);
    if plan.functions_hash.as_slice() != registry.as_bytes()
        || plan.view_hash != expected.view_hash
        || plan.view_hash.as_slice() != fingerprint(schema, plan, registry)?.as_bytes()
    {
        return Err(Error::ContractMismatch);
    }
    Ok(())
}

/// Called only on bounded, sealed catalog plans.
pub(super) fn explain(schema: &Record, plan: &Plan) -> String {
    fn collect(expr: &Expr, fields: &mut BTreeSet<u32>) {
        match expr {
            Expr::Field { id, .. } => {
                fields.insert(*id);
            }
            Expr::Call { args, .. } => {
                for arg in args {
                    collect(arg, fields);
                }
            }
            Expr::Literal { .. } | Expr::Parameter(_) => {}
        }
    }

    let mut fields = BTreeSet::new();
    if plan.definition.aggregate {
        fields.extend(super::binding::aggregate_projection(schema, plan));
    } else {
        for expr in &plan.definition.expressions {
            collect(expr, &mut fields);
        }
    }
    if let Some(filter) = &plan.filter {
        collect(filter, &mut fields);
    }
    // The pinned directory also reads identity, physical ordering and
    // revision columns, including for queries with a different logical order.
    fields.extend(schema.key_fields.iter().copied());
    fields.extend(schema.sort_key.iter().map(|key| key.field));
    fields.extend(schema.revision_field);
    fields.extend(plan.order.iter().map(|key| key.field));
    let mut output = format!("view={}\nrequired=", plan.definition.name);
    for (index, field) in fields.iter().enumerate() {
        if index != 0 {
            output.push(',');
        }
        let _ = write!(output, "{field}");
    }
    let _ = write!(output, "\nfunctions={FUNCTIONS}");
    if plan.definition.aggregate {
        let _ = write!(output, ",{AGGREGATES}");
    }
    for (label, digest) in [
        ("view_hash", &plan.view_hash),
        ("functions_hash", &plan.functions_hash),
        ("contract_hash", &plan.contract_hash),
    ] {
        let _ = write!(output, "\n{label}=");
        for byte in digest {
            let _ = write!(output, "{byte:02x}");
        }
    }
    output
}
