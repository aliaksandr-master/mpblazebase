//! Migration contracts.

use super::{Result, schema::Record};

/// Explicit schema transition.
pub struct Plan {
    pub from: Record,
    pub to: Record,
    pub rebuild: bool,
}

/// Applies a validated migration plan.
pub trait Migrator {
    /// # Errors
    /// Rejects incompatible inputs, versions or contract dependencies.
    fn validate(&self, plan: &Plan) -> Result<()>;
    /// # Errors
    /// Rejects incompatible plans and reports failures before or during cutover.
    fn migrate(&self, plan: &Plan) -> Result<()>;
    /// # Errors
    /// Reports invalid targets, insufficient space or failed verification.
    fn rebuild(&self, plan: &Plan) -> Result<()>;
}

/// Configuration transition accompanying a schema migration.
pub struct ConfigurationPlan {
    pub from: super::config::Settings,
    pub to: super::config::Settings,
    pub schema: Plan,
}

/// Validates and executes a configuration transition.
pub trait ConfigurationMigrator {
    /// # Errors
    /// Rejects incompatible inputs, versions or contract dependencies.
    fn validate(&self, plan: &ConfigurationPlan) -> Result<()>;
    /// # Errors
    /// Rejects incompatible plans and reports failures before or during cutover.
    fn migrate(&self, plan: &ConfigurationPlan) -> Result<()>;
}
