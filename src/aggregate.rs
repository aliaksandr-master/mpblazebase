//! Aggregate contracts.

use super::Result;

/// Aggregate state representation.
pub struct State {
    pub version: u64,
    pub bytes: Vec<u8>,
}

/// Aggregate operations must define their response to deletion.
pub trait Aggregate {
    type Input;
    fn initial(&self) -> State;
    fn supports_retraction(&self) -> bool;
    /// # Errors
    /// Reports incompatible state, unsupported input or overflow.
    fn accumulate(&self, state: &mut State, value: &Self::Input) -> Result<()>;
    /// # Errors
    /// Rejects incompatible state versions and reports overflow.
    fn merge(&self, target: &mut State, source: &State) -> Result<()>;
    /// # Errors
    /// Rejects unsupported retraction or an invalid prior contribution.
    fn retract(&self, state: &mut State, value: &Self::Input) -> Result<()>;
}

/// Finalizes an aggregate state into an output value.
pub trait Finalize: Aggregate {
    type Output;
    /// # Errors
    /// Reports invalid states and unrepresentable results.
    fn finalize(&self, state: &State) -> Result<Self::Output>;
}
