//! Storage contracts.

use super::Result;

/// Durability and access profile selected by an application.
pub struct Profile {
    pub name: String,
    pub access: Access,
    pub read_only: bool,
}

/// File operations required by storage implementations.
pub trait File {
    /// # Errors
    /// Reports range and I/O failures. A short read is possible.
    fn read_at(&self, offset: u64, buffer: &mut [u8]) -> Result<usize>;
    /// # Errors
    /// Reports incomplete writes, insufficient space or lost ownership.
    fn write_at(&self, offset: u64, bytes: &[u8]) -> Result<()>;
    /// # Errors
    /// Rejects unsafe truncation and reports allocation or I/O errors.
    fn set_len(&self, length: u64) -> Result<()>;
    /// # Errors
    /// Reports failure to persist the requested data boundary.
    fn sync_data(&self) -> Result<()>;
    /// # Errors
    /// Reports failure to persist data or required metadata.
    fn sync_all(&self) -> Result<()>;
}

/// Filesystem operations used by the engine.
pub trait Filesystem {
    type File: File;
    /// # Errors
    /// Rejects unsupported profiles, invalid identities and inaccessible storage.
    fn open(&self, path: &str, profile: &Profile) -> Result<Self::File>;
}

/// Storage access mode.
pub enum Access {
    Auto,
    Positioned,
    Mmap,
    Direct,
}

/// Filesystem capabilities advertised before selecting a profile.
pub enum Capability {
    CoordinatedWrites,
    DurablePublication,
    Positioned,
    Mmap,
    Direct,
    SyncData,
    SyncAll,
}

/// Qualified operations for one storage location.
pub type Capabilities = Vec<Capability>;

/// File creation and capability discovery.
pub trait FilesystemFactory: Filesystem {
    /// # Errors
    /// Reports inaccessible paths and failed capability probes.
    fn capabilities(&self, path: &str) -> Result<Capabilities>;
    /// # Errors
    /// Reports unsupported or failed directory synchronization.
    fn sync_parent(&self, path: &str) -> Result<()>;
    /// # Errors
    /// Reports existing paths, invalid settings or failed initialization.
    fn create(&self, path: &str, profile: &Profile) -> Result<Self::File>;
}
