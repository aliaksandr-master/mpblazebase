//! Streaming operators over pinned, canonically encoded columns.
//!
//! The caller checks codec and projection compatibility before binding the slices.
//! `None` is SQL null. Empty byte strings are ordinary non-null values.
//! Row positions refer to the original inputs, including after an internal sort.
//! No operator retains emitted rows. A failed operation may have emitted a prefix.

mod batched;
mod index;
mod plan;
pub mod spec;
mod streams;

use std::sync::atomic::{AtomicBool, Ordering};

use crate::{Error, Result};
pub use batched::join_batched;
use index::Lookup;
use plan::Inputs;
pub use streams::{StreamOp, combine};

type Keys<'a> = &'a [Option<&'a [u8]>];
type Edges<'a> = &'a [(&'a [u8], &'a [u8])];

/// Which input rows survive matching. Semi and anti preserve only left positions.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum JoinKind {
    #[default]
    Inner,
    Left,
    Right,
    Full,
    Semi,
    Anti,
    /// Explicit Cartesian product, including nulls.
    Cross,
}

impl JoinKind {
    /// Whether a row can have an absent left position.
    #[must_use]
    pub const fn left_nullable(self) -> bool {
        matches!(self, Self::Right | Self::Full)
    }

    /// Whether a projected right record can be null-extended.
    /// Semi and anti have no right projection.
    #[must_use]
    pub const fn right_nullable(self) -> bool {
        matches!(self, Self::Left | Self::Full)
    }
}

/// A "one" endpoint must have unique non-null keys, even when unmatched.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Cardinality {
    #[default]
    Unconstrained,
    OneToOne,
    OneToMany,
    ManyToOne,
    /// Requires unique endpoints and a bridge with unique pairs.
    ManyToMany,
}

impl Cardinality {
    /// Apply the same declaration after exchanging the endpoints.
    #[must_use]
    pub const fn reversed(self) -> Self {
        match self {
            Self::OneToMany => Self::ManyToOne,
            Self::ManyToOne => Self::OneToMany,
            other => other,
        }
    }
}

/// Physical plan for equality probes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum JoinAlgorithm {
    #[default]
    Auto,
    /// Serial pair enumeration. Also used for explicit products.
    Nested,
    /// Build a bounded chain index over the right input.
    Hash,
    /// Merge ascending inputs or probe sorted positions in original left order.
    Sorted,
    /// Catalog-only probe of a pinned primary key index.
    Lookup,
}

/// Logical byte budget, post-filter row limit and cooperative cancellation.
#[derive(Clone, Copy, Debug)]
pub struct Limits<'a> {
    /// Includes input descriptors, all referenced key bytes and operator
    /// scratch buffers. Excludes allocator overhead and caller-owned output.
    pub memory_bytes: usize,
    /// Stop successfully once this many rows have reached the callback.
    pub max_rows: usize,
    /// Setting this flag interrupts execution with an interrupted I/O error.
    pub cancel: Option<&'a AtomicBool>,
}

impl Default for Limits<'_> {
    fn default() -> Self {
        Self {
            memory_bytes: usize::MAX,
            max_rows: usize::MAX,
            cancel: None,
        }
    }
}

impl Limits<'_> {
    fn check(self) -> Result<()> {
        if self.cancel.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
            return Err(std::io::Error::from(std::io::ErrorKind::Interrupted).into());
        }
        Ok(())
    }

    fn reserve(self, bytes: usize) -> Result<()> {
        if bytes > self.memory_bytes {
            return Err(Error::Backpressure);
        }
        Ok(())
    }
}

/// Logical semantics and physical constraints for one traversal.
#[derive(Clone, Copy, Debug, Default)]
pub struct JoinOptions<'a> {
    pub kind: JoinKind,
    pub cardinality: Cardinality,
    pub algorithm: JoinAlgorithm,
    pub limits: Limits<'a>,
}

/// Original input positions. An absent position denotes an unprojected
/// or null-extended side, distinct from a present row with a null key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JoinedRow {
    pub left: Option<usize>,
    pub right: Option<usize>,
}

/// Physical choice without exposing any key material.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JoinPlan {
    pub algorithm: JoinAlgorithm,
    /// Logical peak including validation and execution.
    pub memory_bytes: usize,
    pub reason: &'static str,
}

/// Plan and number of successful callback invocations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JoinStats {
    pub plan: JoinPlan,
    pub rows: usize,
}

/// Inspect the plan without allocating the indexes or checking uniqueness.
///
/// # Errors
/// Returns an error on incompatible options, cancellation or insufficient memory.
pub fn explain_join(left: Keys<'_>, right: Keys<'_>, options: JoinOptions<'_>) -> Result<JoinPlan> {
    Inputs {
        left,
        right,
        bridge: None,
    }
    .plan(options)
}

/// Stream equal, non-null pairs or an explicitly requested Cartesian product.
/// Left positions advance first as the outer loop, followed by unmatched
/// right rows. Matches within a left row follow the original right order.
///
/// # Errors
/// Returns the errors of [`join_filtered`].
pub fn join(
    left: Keys<'_>,
    right: Keys<'_>,
    options: JoinOptions<'_>,
    emit: impl FnMut(JoinedRow) -> Result<()>,
) -> Result<JoinStats> {
    join_filtered(left, right, options, |_, _| Ok(true), |_| Ok(true), emit)
}

/// Apply `on` to candidate pairs before deciding if either side is unmatched.
/// Then apply `filter` (SQL `WHERE`) to projected rows before counting them.
///
/// # Errors
/// Reports incompatible options, duplicate unique keys, cancellation,
/// insufficient memory and any error returned by a callback.
pub fn join_filtered(
    left: Keys<'_>,
    right: Keys<'_>,
    options: JoinOptions<'_>,
    on: impl FnMut(usize, usize) -> Result<bool>,
    filter: impl FnMut(JoinedRow) -> Result<bool>,
    emit: impl FnMut(JoinedRow) -> Result<()>,
) -> Result<JoinStats> {
    execute(
        Inputs {
            left,
            right,
            bridge: None,
        },
        options,
        on,
        filter,
        emit,
    )
}

/// Traverse a unique-pair bridge in edge order. For reverse traversal swap
/// the endpoint columns and swap the fields of each edge. Dangling edges
/// create no matches. Requires [`Cardinality::ManyToMany`].
///
/// # Errors
/// Reports duplicate pairs or endpoint keys, incompatible options, cancellation,
/// insufficient memory and any error returned by the callback.
pub fn join_bridge(
    left: Keys<'_>,
    right: Keys<'_>,
    bridge: Edges<'_>,
    options: JoinOptions<'_>,
    emit: impl FnMut(JoinedRow) -> Result<()>,
) -> Result<JoinStats> {
    execute(
        Inputs {
            left,
            right,
            bridge: Some(bridge),
        },
        options,
        |_, _| Ok(true),
        |_| Ok(true),
        emit,
    )
}

struct Output<'a, F> {
    limits: Limits<'a>,
    emit: F,
    rows: usize,
}

impl<'a, F: FnMut(JoinedRow) -> Result<()>> Output<'a, F> {
    fn new(limits: Limits<'a>, emit: F) -> Self {
        Self {
            limits,
            emit,
            rows: 0,
        }
    }

    fn full(&self) -> bool {
        self.rows == self.limits.max_rows
    }

    fn push(&mut self, row: JoinedRow) -> Result<()> {
        self.limits.check()?;
        (self.emit)(row)?;
        self.rows += 1;
        Ok(())
    }
}

fn execute(
    inputs: Inputs<'_>,
    options: JoinOptions<'_>,
    mut on: impl FnMut(usize, usize) -> Result<bool>,
    mut filter: impl FnMut(JoinedRow) -> Result<bool>,
    emit: impl FnMut(JoinedRow) -> Result<()>,
) -> Result<JoinStats> {
    let plan = inputs.plan(options)?;
    inputs.validate(options)?;
    let JoinOptions { kind, limits, .. } = options;
    let mut output = Output::new(limits, emit);
    let mut seen = if kind.left_nullable() {
        vec![false; inputs.right.len()]
    } else {
        Vec::new()
    };
    let ordered = plan.algorithm == JoinAlgorithm::Sorted && inputs.left.is_sorted();
    let mut right = Lookup::build(
        inputs.right.len(),
        |i| inputs.right[i],
        plan.algorithm,
        limits,
        ordered && inputs.bridge.is_none(),
    )?;
    let mut bridge = inputs
        .bridge
        .map(|edges| {
            Lookup::build(
                edges.len(),
                |i| Some(edges[i].0),
                plan.algorithm,
                limits,
                ordered,
            )
        })
        .transpose()?;
    for (i, &key) in inputs.left.iter().enumerate() {
        if output.full() {
            break;
        }
        limits.check()?;
        let mut matched = false;
        let mut probe = |j| {
            if !on(i, j)? {
                return Ok(false);
            }
            matched = true;
            if matches!(kind, JoinKind::Semi | JoinKind::Anti) {
                return Ok(true);
            }
            if kind.left_nullable() {
                seen[j] = true;
            }
            let row = JoinedRow {
                left: Some(i),
                right: Some(j),
            };
            if filter(row)? {
                output.push(row)?;
            }
            Ok(output.full())
        };
        if kind == JoinKind::Cross {
            for j in 0..inputs.right.len() {
                limits.check()?;
                if probe(j)? {
                    break;
                }
            }
        } else if let Some(key) = key {
            if let (Some(index), Some(edges)) = (&mut bridge, inputs.bridge) {
                index.visit(key, |edge| right.visit(edges[edge].1, &mut probe))?;
            } else {
                right.visit(key, probe)?;
            }
        }
        if (matched && kind == JoinKind::Semi)
            || (!matched && (kind.right_nullable() || kind == JoinKind::Anti))
        {
            let row = JoinedRow {
                left: Some(i),
                right: None,
            };
            if filter(row)? {
                output.push(row)?;
            }
        }
    }
    for (j, matched) in seen.into_iter().enumerate() {
        if output.full() {
            break;
        }
        limits.check()?;
        let row = JoinedRow {
            left: None,
            right: Some(j),
        };
        if !matched && filter(row)? {
            output.push(row)?;
        }
    }
    Ok(JoinStats {
        plan,
        rows: output.rows,
    })
}

#[cfg(test)]
#[path = "relations.tests.rs"]
mod tests;
