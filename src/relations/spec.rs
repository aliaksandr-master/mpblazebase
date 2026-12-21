//! Strict declarations for binary relationships and generated catalog calls.

use toml_edit::Document;

use super::{Cardinality, Error, JoinAlgorithm, JoinKind, JoinOptions, Limits, Result};
use crate::config::MAX_CONFIG_BYTES;

pub(crate) fn validate_name(name: &str) -> Result<()> {
    if name.len() > 128
        || !matches!(
            name.as_bytes().first(),
            Some(b'a'..=b'z' | b'A'..=b'Z' | b'_')
        )
        || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
    {
        return Err(Error::InvalidSchema);
    }
    Ok(())
}

/// A named relationship, independent of the catalog's current placement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Link {
    pub left: String,
    pub right: String,
    pub kind: JoinKind,
    pub cardinality: Cardinality,
    pub algorithm: JoinAlgorithm,
}

impl Link {
    /// Parse a flat TOML document. Require `left` and `right` identifiers.
    /// Optional values are case-sensitive:
    ///
    /// - `kind`: `inner` (default), `left`, `right`, `full`, `semi`, `anti`, `cross`.
    /// - `cardinality`: `unconstrained` (default), `1:1`, `1:N`, `N:1`, `N:M`.
    /// - `algorithm`: `auto` (default), `nested`, `hash`, `sorted`, `lookup`.
    ///
    /// # Errors
    /// Rejects oversized or malformed TOML, unknown fields, invalid identifiers,
    /// unsupported values and incompatible product options.
    pub fn parse(input: &str) -> Result<Self> {
        if input.len() > MAX_CONFIG_BYTES {
            return Err(Error::Unsupported);
        }
        let doc = Document::parse(input).map_err(|_| Error::InvalidSchema)?;
        let mut link = Self {
            left: String::new(),
            right: String::new(),
            kind: JoinKind::default(),
            cardinality: Cardinality::default(),
            algorithm: JoinAlgorithm::default(),
        };
        for (name, value) in doc.as_table() {
            let text = value.as_str().ok_or(Error::InvalidSchema)?;
            match name {
                "left" => text.clone_into(&mut link.left),
                "right" => text.clone_into(&mut link.right),
                "kind" => {
                    link.kind = match text {
                        "inner" => JoinKind::Inner,
                        "left" => JoinKind::Left,
                        "right" => JoinKind::Right,
                        "full" => JoinKind::Full,
                        "semi" => JoinKind::Semi,
                        "anti" => JoinKind::Anti,
                        "cross" => JoinKind::Cross,
                        _ => return Err(Error::InvalidSchema),
                    }
                }
                "cardinality" => {
                    link.cardinality = match text {
                        "unconstrained" => Cardinality::Unconstrained,
                        "1:1" => Cardinality::OneToOne,
                        "1:N" => Cardinality::OneToMany,
                        "N:1" => Cardinality::ManyToOne,
                        "N:M" => Cardinality::ManyToMany,
                        _ => return Err(Error::InvalidSchema),
                    }
                }
                "algorithm" => {
                    link.algorithm = match text {
                        "auto" => JoinAlgorithm::Auto,
                        "nested" => JoinAlgorithm::Nested,
                        "hash" => JoinAlgorithm::Hash,
                        "sorted" => JoinAlgorithm::Sorted,
                        "lookup" => JoinAlgorithm::Lookup,
                        _ => return Err(Error::InvalidSchema),
                    }
                }
                _ => return Err(Error::InvalidSchema),
            }
        }
        link.validate()?;
        Ok(link)
    }

    /// Check direct Rust declarations with the same rules as parsed input.
    ///
    /// # Errors
    /// Rejects invalid endpoint names or an incompatible Cartesian product.
    pub fn validate(&self) -> Result<()> {
        validate_name(&self.left)?;
        validate_name(&self.right)?;
        self.options().validate_product()
    }

    /// Bind the declaration with unrestricted, uncancelled execution defaults.
    #[must_use]
    pub fn options(&self) -> JoinOptions<'static> {
        JoinOptions {
            kind: self.kind,
            cardinality: self.cardinality,
            algorithm: self.algorithm,
            limits: Limits::default(),
        }
    }

    /// Reverse traversal while preserving the original outer endpoint.
    ///
    /// # Errors
    /// Invalid declarations fail validation. Semi and anti project only one
    /// side, so reversing those kinds cannot preserve their result shape.
    pub fn reversed(&self) -> Result<Self> {
        self.validate()?;
        let kind = match self.kind {
            JoinKind::Left => JoinKind::Right,
            JoinKind::Right => JoinKind::Left,
            JoinKind::Semi | JoinKind::Anti => return Err(Error::Unsupported),
            other => other,
        };
        Ok(Self {
            left: self.right.clone(),
            right: self.left.clone(),
            kind,
            cardinality: self.cardinality.reversed(),
            algorithm: self.algorithm,
        })
    }

    /// Generate an `execute` function with constant relationship options.
    /// Validate the catalog binding before reading any rows. No paths or
    /// runtime budgets are embedded in the generated code.
    ///
    /// # Errors
    /// Rejects invalid Rust declarations and bridges, which require an
    /// additional pinned set of edges at execution time.
    pub fn generate(&self, binding: [u8; 32]) -> Result<String> {
        self.validate()?;
        if self.cardinality == Cardinality::ManyToMany {
            return Err(Error::Unsupported);
        }
        let Self {
            left,
            right,
            kind,
            cardinality,
            algorithm,
        } = self;
        Ok(format!(
            r"/// Execute a pre-bound relationship.
///
/// # Errors
/// Returns an error if the catalog binding has changed or execution fails.
pub fn execute(
    catalog: &::mpblaze_base::catalog::Catalog<'_>,
    limits: ::mpblaze_base::relations::Limits<'_>,
    emit: impl FnMut(
        Option<&::mpblaze_base::catalog::Record>,
        Option<&::mpblaze_base::catalog::Record>,
    ) -> ::mpblaze_base::Result<()>,
) -> ::mpblaze_base::Result<::mpblaze_base::relations::JoinStats> {{
    use ::mpblaze_base::relations::{{Cardinality, JoinAlgorithm, JoinKind, spec::Link}};

    let link = Link {{
        left: {left:?}.to_owned(),
        right: {right:?}.to_owned(),
        kind: JoinKind::{kind:?},
        cardinality: Cardinality::{cardinality:?},
        algorithm: JoinAlgorithm::{algorithm:?},
    }};
    if catalog.binding(&link)? != {binding:?} {{
        return Err(::mpblaze_base::Error::ContractMismatch);
    }}
    catalog.execute(&link, limits, emit)
}}
"
        ))
    }
}

#[cfg(test)]
#[path = "spec.tests.rs"]
mod tests;
