//! Runtime boundary between generated source and a pinned catalog binding.
use super::{ViewBinding, binding, fingerprint, typed};
use crate::{
    Error, Result, Value,
    codegen::Mode,
    concurrency::Snapshot,
    engine::{Row, data, metadata},
    schema::Record,
    views::{Executor, Expr, Plan},
};
use std::sync::Arc;

#[cfg(test)]
#[path = "artifact.tests.rs"]
mod tests;

/// A generated view's typed interface and candidate plan.
///
/// The catalog binding is authoritative for both the snapshot and the
/// definition. No generated expression is executed before verification.
pub struct ViewArtifact {
    schema_hash: Vec<u8>,
    signature: Vec<u8>,
    plan: Arc<Plan>,
}

impl ViewArtifact {
    /// Assemble generated constants. Validation is deferred to each use.
    #[must_use]
    pub fn new(schema_hash: Vec<u8>, signature: Vec<u8>, plan: Plan) -> Self {
        Self {
            schema_hash,
            signature,
            plan: Arc::new(plan),
        }
    }

    fn check_interface(&self, schema: &Record, plan: &Plan) -> Result<()> {
        if self.plan.definition.name != plan.definition.name
            || self.signature != typed::signature(schema, plan)?
        {
            return Err(Error::ContractMismatch);
        }
        Ok(())
    }

    fn check_compiled(&self, schema: &Record, plan: &Plan) -> Result<()> {
        if self.schema_hash != schema.schema_hash {
            return Err(Error::ContractMismatch);
        }
        fingerprint::verify(schema, &self.plan, plan)
    }

    /// Validate both public inputs and the generated tree without scanning.
    ///
    /// # Errors
    /// Rejects invalid descriptors, incompatible signatures and stale or
    /// malformed plans, including changes to the function registry.
    pub fn validate(&self, schema: &Record, plan: &Plan) -> Result<()> {
        data::validate(schema)?;
        let (physical, contract) = metadata::schema_fingerprints(schema)?;
        if schema.version == 0 || schema.schema_hash != physical || schema.contract_hash != contract
        {
            return Err(Error::ContractMismatch);
        }
        // Neither tree is trusted here. Bound both before type checking,
        // which may clone expressions to bind example parameters.
        self.check_compiled(schema, plan)?;
        fingerprint::verify(schema, plan, &self.plan)?;
        binding::validate(schema, plan)?;
        self.check_interface(schema, plan)
    }

    fn select<'a>(&self, binding: &ViewBinding<'a>, mode: Mode) -> Result<ViewBinding<'a>> {
        // The partition and catalog already validated these immutable inputs.
        let schema = binding.file.schema();
        self.check_interface(schema, binding.plan())?;
        let plan = match mode {
            Mode::Dynamic => &binding.plan,
            Mode::Compiled | Mode::Hybrid => match self.check_compiled(schema, binding.plan()) {
                Ok(()) => &self.plan,
                Err(Error::ContractMismatch) if mode == Mode::Hybrid => &binding.plan,
                Err(error) => return Err(error),
            },
        };
        Ok(ViewBinding {
            plan: Arc::clone(plan),
            ..*binding
        })
    }

    /// Read rows or aggregates using the binding's pinned snapshot.
    /// Dynamic uses the catalog plan. Hybrid falls back to it only when the
    /// generated interface still matches. Compiled requires exact dependencies.
    ///
    /// # Errors
    /// Reports incompatible views, invalid arguments and scan errors.
    pub fn read(
        &self,
        binding: &ViewBinding<'_>,
        mode: Mode,
        parameters: &[Value],
    ) -> Result<Vec<Row>> {
        self.select(binding, mode)?.read(parameters)
    }

    /// Like [`Self::read`], requiring the exact guard used to bind the view.
    ///
    /// # Errors
    /// Also rejects another snapshot, even at the same generation.
    pub fn execute(
        &self,
        binding: &ViewBinding<'_>,
        mode: Mode,
        snapshot: &impl Snapshot,
        parameters: &[Value],
    ) -> Result<Vec<Row>> {
        let selected = self.select(binding, mode)?;
        selected.execute(snapshot, selected.plan(), parameters)
    }
}

impl Drop for ViewArtifact {
    fn drop(&mut self) {
        // The public constructor can receive an arbitrarily deep rejected
        // tree. Dismantle it iteratively instead of recursing during drop.
        if let Some(plan) = Arc::get_mut(&mut self.plan) {
            let pending = &mut plan.definition.expressions;
            pending.append(&mut plan.group_by);
            pending.extend(plan.filter.take());
            while let Some(expr) = pending.pop() {
                if let Expr::Call { mut args, .. } = expr {
                    pending.append(&mut args);
                }
            }
        }
    }
}
