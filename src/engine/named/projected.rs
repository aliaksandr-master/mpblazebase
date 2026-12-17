//! Retain a catalog's original schema across a checked nullable extension.
use super::{Guard, Partition, ViewBinding, ViewCatalog};
use crate::{Error, Result, schema::Record};

#[cfg(test)]
#[path = "projected.tests.rs"]
mod tests;

/// A catalog checked once against one immutable partition descriptor.
/// Create a new projection after switching to another partition.
pub struct ProjectedCatalog<'a> {
    catalog: &'a ViewCatalog,
    file: &'a Partition,
}

// Both descriptors have passed file validation. In particular, IDs and
// names are unique, so retaining the full prefix also proves fresh IDs.
fn compatible(original: &Record, current: &Record) -> bool {
    let Some(added) = current.fields.strip_prefix(original.fields.as_slice()) else {
        return false;
    };
    if added.is_empty() {
        return original == current;
    }
    current.version > original.version
        && current.name == original.name
        && current.contract_hash == original.contract_hash
        && current.key_fields == original.key_fields
        && current.sort_key == original.sort_key
        && current.revision_field == original.revision_field
        && added
            .iter()
            .all(|field| field.nullable && field.historical_default.is_none())
}

impl ViewCatalog {
    /// Allow an exact schema or a newer version with only trailing nullable
    /// fields. Plans and generated signatures keep their original fingerprints.
    /// The catalog can still reload definitions against its original fields.
    ///
    /// # Errors
    /// Returns [`Error::ContractMismatch`] for any other schema or contract.
    pub fn projected<'a>(&'a self, file: &'a Partition) -> Result<ProjectedCatalog<'a>> {
        if !compatible(&self.schema, file.schema()) {
            return Err(Error::ContractMismatch);
        }
        Ok(ProjectedCatalog {
            catalog: self,
            file,
        })
    }
}

impl<'a> ProjectedCatalog<'a> {
    /// Pin the current plan to a snapshot of the checked file. A later
    /// catalog reload affects only future bindings.
    ///
    /// # Errors
    /// Rejects foreign guards, unknown names and an unavailable catalog.
    pub fn bind<'b>(&self, name: &str, guard: &'b Guard<'b>) -> Result<ViewBinding<'b>>
    where
        'a: 'b,
    {
        self.file.check_guard(guard)?;
        self.catalog
            .pin(name, self.file, guard, &self.catalog.schema)
    }
}
