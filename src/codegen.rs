//! Codegen contracts.

use super::{Result, views::Plan};

/// Execution strategy.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Mode {
    Dynamic,
    Compiled,
    Hybrid,
}

/// Host integration used to invoke generation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EntryPoint {
    BuildScript,
    CommandLine,
    Macro,
}

/// Generates artifacts for ordinary and aggregate views from TOML.
pub trait Generator {
    /// # Errors
    /// Rejects invalid TOML, ambiguous expressions or missing dependencies.
    fn parse(&self, toml: &str) -> Result<Vec<Plan>>;
    /// # Errors
    /// Rejects incompatible plan dependencies or an unsupported generation target.
    fn generate(&self, views: &[Plan], entry: EntryPoint) -> Result<Vec<u8>>;
}

/// Executable compiled view and its compatibility hashes.
pub trait CompiledView {
    type Parameters;
    type Output;
    /// # Errors
    /// Rejects incompatible inputs, versions or contract dependencies.
    fn validate(&self, schema: &super::schema::Record, plan: &Plan) -> Result<()>;
    /// # Errors
    /// Reports unsupported operations, incompatible inputs or execution failures.
    fn execute(
        &self,
        snapshot: &impl super::concurrency::Snapshot,
        parameters: &Self::Parameters,
    ) -> Result<Self::Output>;
}
