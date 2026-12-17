//! Typed reads and query planning.
use super::{Result, mutation::Range, schema::FieldId, views::Expr};

/// Logical output order, independent of optional physical indexes.
#[non_exhaustive]
#[derive(Clone)]
pub enum Order {
    Ascending,
    Descending,
    /// Explicit nonempty sort list. Resolve visibility before applying a limit.
    By(Vec<super::schema::SortKey>),
}

/// Logical query.
#[derive(Clone)]
pub struct Query {
    pub range: Option<Range>,
    pub filter: Option<Expr>,
    pub projection: Vec<FieldId>,
    pub order: Order,
    pub limit: Option<usize>,
    /// Advisory access path. Ignoring it must preserve the logical order.
    pub index: Option<String>,
}

/// A visible record and the token for a conditional modification.
pub struct Versioned<T> {
    pub row: T,
    pub version: super::mutation::Version,
}

/// Snapshot-bound reader.
pub trait Reader: super::concurrency::Snapshots {
    type Row;
    /// Return the winning row and its full version. Missing and deleted keys yield None.
    ///
    /// # Errors
    /// Rejects foreign snapshots, invalid keys and unreadable pages.
    fn get(
        &self,
        snapshot: &Self::Guard<'_>,
        key: &super::Key,
    ) -> Result<Option<Versioned<Self::Row>>>;
    type Rows<'a>: Iterator<Item = Result<Self::Row>>
    where
        Self: 'a;
    /// # Errors
    /// Rejects foreign snapshots, invalid fields or incompatible predicates before scanning.
    fn read<'a>(&'a self, snapshot: &'a Self::Guard<'a>, query: &Query) -> Result<Self::Rows<'a>>;
}

/// Runtime-neutral asynchronous row stream.
pub trait AsyncRows {
    type Row;
    fn poll_next(
        self: core::pin::Pin<&mut Self>,
        cx: &mut core::task::Context<'_>,
    ) -> core::task::Poll<Option<Result<Self::Row>>>;
}

/// Asynchronous reader tied to its source and snapshot.
pub trait AsyncReader: super::concurrency::Snapshots {
    type Row;
    type Lookup<'a>: core::future::Future<Output = Result<Option<Versioned<Self::Row>>>> + 'a
    where
        Self: 'a;
    fn get<'a>(&'a self, snapshot: &'a Self::Guard<'a>, key: &'a super::Key) -> Self::Lookup<'a>;
    type Rows<'a>: AsyncRows<Row = Self::Row>
    where
        Self: 'a;
    /// # Errors
    /// Rejects foreign snapshots, invalid fields or incompatible predicates before scanning.
    fn read<'a>(&'a self, snapshot: &'a Self::Guard<'a>, query: &Query) -> Result<Self::Rows<'a>>;
}

/// Open partition access.
pub trait OpenPartition: Reader + super::write::Writer {}

/// Sealed read-only partition access.
pub trait SealedPartition: Reader {}

/// Typed table partitions.
pub trait Table {
    type Open: OpenPartition;
    type Sealed: SealedPartition;
    /// Create an empty partition at the validated route for this key.
    ///
    /// # Errors
    /// Rejects invalid routes, existing files and conflicting table or partition identities.
    fn create_partition(&self, key: &super::Key) -> Result<Self::Open>;
    /// # Errors
    /// Rejects missing, sealing or sealed partitions and conflicting ownership.
    fn open_partition(&self, id: super::PartitionId) -> Result<Self::Open>;
    /// # Errors
    /// Rejects missing partitions or an unverified seal.
    fn sealed_partition(&self, id: super::PartitionId) -> Result<Self::Sealed>;
}

/// Opens or creates a table with an explicit configuration.
pub trait TableFactory {
    type Table: Table;
    /// # Errors
    /// Rejects unsupported profiles, invalid identities and inaccessible storage.
    fn open(&self, settings: &super::config::Settings) -> Result<Self::Table>;
    /// # Errors
    /// Reports existing paths, invalid settings or failed initialization.
    fn create(&self, settings: &super::config::Settings) -> Result<Self::Table>;
}
