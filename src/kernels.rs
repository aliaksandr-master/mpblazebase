//! Kernels contracts.

use super::Result;

/// Available execution strategy.
pub enum Mode {
    Scalar,
    Simd,
}

/// Executes a kernel over encoded columns.
pub trait Kernel {
    /// # Errors
    /// Reports unsupported operations, incompatible inputs or execution failures.
    fn execute(&self, mode: Mode, input: &[u8], output: &mut Vec<u8>) -> Result<()>;
}
