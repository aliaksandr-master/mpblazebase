//! Strict typed documents over a versioned key-value store.
//!
//! Key bytes are independent of document fields. Preserve the supplied JSON
//! for export and migration, and build typed projections from validated data.
//! Index selection is per handle and does not change durable schema identity.
//!
//! ```
//! use mpblaze_base::doc::{Collection, Field, Schema, Type, Value};
//!
//! # fn main() -> mpblaze_base::Result<()> {
//! let root = tempfile::tempdir()?;
//! let schema = Schema::new(1, vec![
//!     Field::required("active", Type::Bool),
//!     Field::optional("meta", Type::Object(vec![
//!         Field::required("title", Type::String).nullable(),
//!     ])),
//! ])?;
//! let mut docs = Collection::open(root.path(), schema, &["active"])?;
//! docs.put(b"a", br#"{"active":true,"meta":{"title":null}}"#)?;
//! assert_eq!(docs.filter("active", &Value::Bool(true))?, vec![b"a".to_vec()]);
//! assert_eq!(docs.project(b"a", "meta.title")?, Some(&Value::Null));
//! # Ok(())
//! # }
//! ```

mod json;
mod schema;

pub use schema::{Field, Schema, Type};
pub use serde_json::Value;

use crate::{
    Error, Key, Result,
    kv::{Change, Store},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};

type Index = BTreeMap<String, BTreeSet<Key>>;

/// An exclusively opened collection with in-memory typed rows and path indexes.
pub struct Collection {
    store: Store,
    schema: Schema,
    rows: BTreeMap<Key, Value>,
    indexes: BTreeMap<String, Index>,
}

impl Collection {
    /// Open a directory, checking schema identity and rebuilding scalar indexes.
    ///
    /// # Errors
    /// Invalid or duplicate paths, schema mismatch, corrupt data or storage errors.
    pub fn open(path: impl AsRef<Path>, schema: Schema, indexes: &[&str]) -> Result<Self> {
        let mut paths = BTreeMap::new();
        for &name in indexes {
            if !schema.field_type(name)?.scalar()
                || paths.insert(name.to_owned(), Index::new()).is_some()
            {
                return Err(Error::InvalidSchema);
            }
        }
        let store = Store::open_bound(path, &schema.descriptor())?;
        let mut rows = BTreeMap::new();
        for (key, bytes) in store.iter() {
            let row = schema.parse(bytes).map_err(|_| Error::Corrupt)?;
            update(&mut paths, key, &row, true);
            rows.insert(key.to_vec(), row);
        }
        Ok(Self {
            store,
            schema,
            rows,
            indexes: paths,
        })
    }

    /// The backing store is read-only through this handle.
    #[must_use]
    pub fn store(&self) -> &Store {
        &self.store
    }

    /// The active schema.
    #[must_use]
    pub fn schema(&self) -> &Schema {
        &self.schema
    }

    /// Copy the current snapshot to an empty destination in one batch.
    /// A higher version can relax presence or nullability, and add optional
    /// fields. The original directory remains usable with the prior schema.
    ///
    /// # Errors
    /// Rejects incompatible changes, nonempty targets, and storage failures,
    /// including snapshots above the single-batch limit.
    pub fn migrate(
        &self,
        path: impl AsRef<Path>,
        schema: Schema,
        indexes: &[&str],
    ) -> Result<Self> {
        if !schema.extends(&self.schema) {
            return Err(Error::ContractMismatch);
        }
        let mut target = Self::open(path, schema, indexes)?;
        if !target.rows.is_empty() {
            return Err(Error::Conflict);
        }
        if !self.rows.is_empty() {
            let changes: Vec<_> = self
                .store
                .iter()
                .map(|(key, bytes)| Change::Put(key, bytes))
                .collect();
            target.write(&changes)?;
        }
        Ok(target)
    }

    /// Store one checked document.
    ///
    /// # Errors
    /// See [`Self::write`].
    pub fn put(&mut self, key: &[u8], json: &[u8]) -> Result<u64> {
        self.write(&[Change::Put(key, json)])
    }

    /// Remove a document from the store and all indexes.
    ///
    /// # Errors
    /// See [`Self::write`].
    pub fn delete(&mut self, key: &[u8]) -> Result<u64> {
        self.write(&[Change::Delete(key)])
    }

    /// Decode the whole batch before submitting a single durable write.
    ///
    /// # Errors
    /// Rejects invalid keys and documents. Propagates storage errors. Reopen
    /// to reconcile an unknown outcome before depending on its visibility.
    pub fn write(&mut self, changes: &[Change<'_>]) -> Result<u64> {
        crate::kv::validate(changes)?;
        let mut prepared = Vec::with_capacity(changes.len());
        for change in changes {
            prepared.push(match *change {
                Change::Put(key, bytes) => (key, Some(self.schema.parse(bytes)?)),
                Change::Delete(key) => (key, None),
            });
        }
        let version = self.store.write(changes)?;
        for (key, row) in prepared {
            if let Some(previous) = self.rows.remove(key) {
                update(&mut self.indexes, key, &previous, false);
            }
            if let Some(row) = row {
                update(&mut self.indexes, key, &row, true);
                self.rows.insert(key.to_vec(), row);
            }
        }
        Ok(version)
    }

    /// Borrow the typed document by its binary key.
    #[must_use]
    pub fn get(&self, key: &[u8]) -> Option<&Value> {
        self.rows.get(key)
    }

    /// Project a dotted path, e.g. venues.0.code. Missing records, omitted
    /// members and out-of-range offsets return None. Null leaves are explicit.
    ///
    /// # Errors
    /// Returns an error for an invalid path even when the key is absent.
    pub fn project(&self, key: &[u8], path: &str) -> Result<Option<&Value>> {
        self.schema.field_type(path)?;
        Ok(self.get(key).and_then(|row| project(row, path)))
    }

    /// Return all matching keys in ascending binary order. A scalar path uses
    /// its index if configured, otherwise a typed scan with identical semantics.
    ///
    /// # Errors
    /// Rejects invalid paths, compound fields and incompatible scalar types.
    pub fn filter(&self, path: &str, value: &Value) -> Result<Vec<Key>> {
        let (kind, nullable) = self.schema.resolve(path)?;
        if !kind.scalar() {
            return Err(Error::InvalidSchema);
        }
        let needle = kind
            .coerce(value.clone(), nullable)
            .ok_or(Error::InvalidSchema)?;
        if let Some(index) = self.indexes.get(path) {
            return Ok(index
                .get(&needle.to_string())
                .into_iter()
                .flatten()
                .cloned()
                .collect());
        }
        Ok(self
            .rows
            .iter()
            .filter(|(_, row)| project(row, path) == Some(&needle))
            .map(|(key, _)| key.clone())
            .collect())
    }

    pub(super) fn strings(&self, path: &str) -> Result<impl Iterator<Item = (&[u8], &str)>> {
        if self.schema.field_type(path)? != &Type::String {
            return Err(Error::InvalidSchema);
        }
        Ok(self
            .rows
            .iter()
            .filter_map(move |(key, row)| Some((key.as_slice(), project(row, path)?.as_str()?))))
    }
}

fn project<'a>(row: &'a Value, path: &str) -> Option<&'a Value> {
    path.split('.').try_fold(row, |value, step| match value {
        Value::Array(values) => values.get(step.parse::<usize>().ok()?),
        _ => value.get(step),
    })
}

fn update(indexes: &mut BTreeMap<String, Index>, key: &[u8], row: &Value, insert: bool) {
    for (path, index) in indexes {
        let Some(value) = project(row, path) else {
            continue;
        };
        let term = value.to_string();
        if insert {
            index.entry(term).or_default().insert(key.to_vec());
        } else if let Some(keys) = index.get_mut(&term) {
            keys.remove(key);
            if keys.is_empty() {
                index.remove(&term);
            }
        }
    }
}

#[cfg(test)]
#[path = "doc.tests.rs"]
mod tests;
