//! Views contracts.

use super::Result;

/// A typed expression and its registered function or field.
#[derive(Clone)]
pub enum Expr {
    Parameter(String),
    Field {
        id: super::schema::FieldId,
        data_type: super::schema::DataType,
    },
    Literal {
        data_type: super::schema::DataType,
        value: Vec<u8>,
    },
    Call {
        function: String,
        args: Vec<Expr>,
        data_type: super::schema::DataType,
    },
}

/// View evaluation policy.
#[derive(Clone)]
pub enum UpdateMode {
    Synchronous,
    Asynchronous,
}

/// A named view definition.
#[derive(Clone)]
pub struct Definition {
    pub name: String,
    pub expressions: Vec<Expr>,
    pub update_mode: UpdateMode,
    pub aggregate: bool,
}

/// Resolves typed function signatures.
pub trait Functions {
    /// # Errors
    /// Rejects unknown functions and invalid argument types.
    fn result_type(
        &self,
        name: &str,
        argument_types: &[super::schema::DataType],
    ) -> Result<super::schema::DataType>;
}

/// Named view parameter.
#[derive(Clone)]
pub struct Parameter {
    pub name: String,
    pub data_type: super::schema::DataType,
}

/// Typed view plan including grouping.
#[derive(Clone)]
pub struct Plan {
    pub definition: Definition,
    pub parameters: Vec<Parameter>,
    pub filter: Option<Expr>,
    pub group_by: Vec<Expr>,
    /// Input order and deterministic tie breakers for order-sensitive aggregates.
    pub order: Vec<super::schema::SortKey>,
    /// Includes the input order, grouping, projection and parameter types.
    pub view_hash: Vec<u8>,
    pub functions_hash: Vec<u8>,
    pub contract_hash: Vec<u8>,
}

/// Execute an ordinary or grouped plan against a pinned snapshot.
pub trait Executor {
    type Output;
    /// # Errors
    /// Reports unsupported operations, incompatible inputs or execution failures.
    fn execute(
        &self,
        snapshot: &impl super::concurrency::Snapshot,
        plan: &Plan,
        parameters: &[super::Value],
    ) -> Result<Self::Output>;
}
