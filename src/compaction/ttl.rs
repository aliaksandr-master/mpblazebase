//! TTL rules for local partitions with explicit retention support.
//!
//! ```
//! use mpblaze_base::{
//!     compaction::ttl::{Deadline, Interval, IntervalUnit, Rule},
//!     schema::DataType,
//!     views::Expr,
//! };
//! let ty = |name: &str| DataType { name: name.into(), parameters: vec![] };
//! let timestamp = DataType { name: "timestamp".into(), parameters: vec!["ns".into()] };
//! let flag = Rule::DeleteWhere(Expr::Field { id: 1, data_type: ty("bool") });
//! let combined = Expr::Call {
//!     function: "greatest".into(),
//!     args: vec![
//!         Expr::Field { id: 2, data_type: timestamp.clone() },
//!         Expr::Field { id: 3, data_type: timestamp.clone() },
//!     ],
//!     data_type: timestamp,
//! };
//! let timed = Rule::Delete {
//!     deadline: Deadline {
//!         expression: combined,
//!         interval: Some(Interval { amount: 7, unit: IntervalUnit::Day }),
//!     },
//!     filter: Some(Expr::Call {
//!         function: "and".into(),
//!         args: vec![
//!             Expr::Field { id: 4, data_type: ty("bool") },
//!             Expr::Field { id: 5, data_type: ty("bool") },
//!         ],
//!         data_type: ty("bool"),
//!     }),
//! };
//! let _rules = [flag, timed];
//! ```

use crate::{PartitionId, Result, schema::FieldId, views::Expr};
use std::num::NonZeroU64;

/// TTL deletion history and recovery contracts.
pub mod recovery;

/// Retention for recovering a named deletion.
#[derive(Clone, Copy)]
pub enum Recovery {
    /// This rule grants no recovery window; another matching rule may grant one.
    Disabled,
    /// Retain deleted data for this many fixed seconds.
    RetainFor(NonZeroU64),
}

/// Predicate or deadline selecting rows for a named deletion.
#[derive(Clone)]
pub enum DeleteSelector {
    /// Select rows for which the expression is true.
    Where(Expr),
    /// Select expired rows matching the optional predicate.
    At {
        /// Expiration expression.
        deadline: Deadline,
        /// Optional Boolean restriction; only true is eligible.
        filter: Option<Expr>,
    },
}

/// Date or timestamp expression and optional interval added to it.
#[derive(Clone)]
pub struct Deadline {
    /// Expression producing a date or timestamp.
    pub expression: Expr,
    /// Optional offset, with calendar units interpreted as calendar arithmetic.
    pub interval: Option<Interval>,
}

/// Signed interval added to a deadline expression.
#[derive(Clone, Copy)]
pub struct Interval {
    /// Number of units.
    pub amount: i64,
    /// Unit of the interval.
    pub unit: IntervalUnit,
}

/// Supported interval units.
#[derive(Clone, Copy)]
pub enum IntervalUnit {
    /// Nanoseconds.
    Nanosecond,
    /// Microseconds.
    Microsecond,
    /// Milliseconds.
    Millisecond,
    /// Seconds.
    Second,
    /// Minutes.
    Minute,
    /// Hours.
    Hour,
    /// Days.
    Day,
    /// Weeks.
    Week,
    /// Calendar months.
    Month,
    /// Calendar quarters.
    Quarter,
    /// Calendar years.
    Year,
}

/// A TTL action. A deadline is eligible when it is non-NULL and
/// less than or equal to the cutoff. NULL predicates are not eligible.
#[derive(Clone)]
#[non_exhaustive]
pub enum Rule {
    /// Delete rows for which the expression is true, without a recovery window.
    DeleteWhere(Expr),
    /// Delete expired rows without a recovery window, optionally restricted by a predicate.
    Delete {
        /// Expiration expression.
        deadline: Deadline,
        /// Optional Boolean restriction; only true is eligible.
        filter: Option<Expr>,
    },
    /// Named deletion with independently configured recovery.
    ///
    /// ```
    /// use mpblaze_base::{compaction::ttl::{DeleteSelector, Recovery, Rule},
    ///     schema::DataType, views::Expr};
    /// use std::num::NonZeroU64;
    /// let rule = Rule::NamedDelete {
    ///     name: "expired".into(),
    ///     selector: DeleteSelector::Where(Expr::Field {
    ///         id: 1, data_type: DataType { name: "bool".into(), parameters: vec![] },
    ///     }),
    ///     recovery: Recovery::RetainFor(NonZeroU64::new(30 * 24 * 60 * 60).ok_or("zero")?),
    /// };
    /// # Ok::<(), &'static str>(())
    /// ```
    NamedDelete {
        /// Stable rule name.
        name: String,
        /// Row selection.
        selector: DeleteSelector,
        /// Retention for this rule.
        recovery: Recovery,
    },
    /// Reset a column for expired rows.
    ResetColumn {
        /// Expiration expression.
        deadline: Deadline,
        /// Column to reset.
        field: FieldId,
    },
    /// Aggregate expired rows by a prefix of the primary key.
    GroupBy {
        /// Expiration expression.
        deadline: Deadline,
        /// Primary key prefix in key order.
        key_prefix: Vec<FieldId>,
        /// Target fields and their aggregate expressions.
        set: Vec<(FieldId, Expr)>,
    },
    /// Recompress expired data using the ordered codec chain.
    Recompress {
        /// Expiration expression.
        deadline: Deadline,
        /// Ordered codec chain.
        codecs: Vec<String>,
    },
    /// Move expired data to a named disk.
    ToDisk {
        /// Expiration expression.
        deadline: Deadline,
        /// Destination disk name.
        name: String,
    },
    /// Move expired data to a named volume.
    ToVolume {
        /// Expiration expression.
        deadline: Deadline,
        /// Destination volume name.
        name: String,
    },
}

/// Preview of deletion candidates for one partition and policy revision.
pub struct Preview {
    /// UTC cutoff in nanoseconds since the Unix epoch.
    pub cutoff_utc_ns: i64,
    /// Generation of the snapshot evaluated.
    pub snapshot_generation: u64,
    /// Revision of the active policy evaluated.
    pub policy_revision: u64,
    /// Number of distinct rows in the union of candidates from deletion rules.
    pub deletion_candidates: u64,
}

/// Binding of table configuration to typed TTL rules.
///
/// For example, a deadline expression can be `created_at + INTERVAL 7 YEAR`,
/// and a condition can be `addYears(created_at, 7) < now64(9)`.
/// `now64(9)` is allowed only in a predicate and denotes the single cutoff
/// used throughout a preview or compaction.
pub trait TableRules {
    /// Bind the `mpblaze.toml` TTL section without changing or executing a policy.
    /// An absent section returns `None`; `ttl = []` returns `Some(empty)` and
    /// explicitly disables TTL. Each `[[ttl]]` produces a rule in declaration order.
    /// Expressions are checked against the schema and the function registry.
    ///
    /// # Errors
    /// Reports malformed settings, invalid expressions, or incompatible schema
    /// or function signatures.
    fn bind_ttl(
        &self,
        settings: &crate::config::Settings,
        schema: &crate::schema::Record,
    ) -> Result<Option<Vec<Rule>>>;
}

/// Partition-scoped TTL policy management and preview.
pub trait Control {
    /// Return the current policy revision for a partition.
    ///
    /// # Errors
    /// Reports an unknown partition or failure to read the policy.
    fn revision(&self, id: PartitionId) -> Result<u64>;

    /// Atomically replace all rules if the revision matches; an empty list removes them.
    /// Returns the new policy revision.
    ///
    /// # Errors
    /// Reports a stale revision, invalid rules or failure to publish the policy.
    /// Returns `Conflict` for partitions managed by table rules.
    fn replace(&self, id: PartitionId, expected_revision: u64, rules: Vec<Rule>) -> Result<u64>;

    /// Preview active deletion rules against a snapshot at the supplied UTC cutoff,
    /// including rules managed by the table.
    ///
    /// # Errors
    /// Reports an unknown partition, invalid policy or failure to evaluate the snapshot.
    fn preview(&self, id: PartitionId, cutoff_utc_ns: i64) -> Result<Preview>;
}
