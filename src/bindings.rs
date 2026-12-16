//! Bindings contracts.

use super::Result;

/// Typed host request represented independently of any runtime.
pub struct Request {
    pub operation: String,
    pub payload: Vec<u8>,
}

/// Host-neutral response.
pub struct Response {
    pub payload: Vec<u8>,
}

/// Embedding boundary.
pub trait Bridge {
    /// # Errors
    /// Rejects malformed requests, unsupported host values and failed engine operations.
    fn invoke(&self, request: Request) -> Result<Response>;
}
