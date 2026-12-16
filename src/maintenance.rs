//! Maintenance contracts.

use super::Result;

/// Control surface access mode.
pub enum Mode {
    ReadOnly,
    Administrative,
}

/// Diagnostic event.
pub struct Diagnostic {
    pub component: String,
    pub message: String,
}

/// Explicit maintenance control surface, usable by a CLI host.
pub trait Control {
    /// # Errors
    /// Reports authorization or metadata access failures.
    fn diagnostics(&self, mode: Mode) -> Result<Vec<Diagnostic>>;
    /// # Errors
    /// Reports unsupported platforms and conflicting host signal handlers.
    fn install_signals(&self) -> Result<()>;
}

/// Explicit command-line control operations.
pub enum Command {
    Inspect,
    Check,
    Verify,
    Analyze,
    Optimize,
    ForceSync,
    Compact,
    Defragment,
    Seal,
    Rebuild { target: std::path::PathBuf },
    Migrate { target: std::path::PathBuf },
}

/// Executes a control operation.
pub trait CommandControl {
    /// # Errors
    /// Reports unsupported operations, incompatible inputs or execution failures.
    fn execute(&self, command: Command, mode: Mode, dry_run: bool) -> Result<Vec<Diagnostic>>;
}
