//! Layout contracts.

/// Address and integrity information for a data block.
#[derive(Clone)]
pub struct Block {
    pub offset: u64,
    pub length: u64,
    pub checksum: Vec<u8>,
}

/// Root of a copy-on-write partition generation.
pub struct Root {
    pub generation: u64,
    pub blocks: Vec<Block>,
    pub checksum: Vec<u8>,
}

/// Validates storage metadata and block bytes.
pub trait Integrity {
    fn verify(&self, block: &Block, bytes: &[u8]) -> bool;
}

/// Root metadata bound to schema and persisted contract.
pub struct RootMetadata {
    pub root: Root,
    pub schema_hash: Vec<u8>,
    pub contract_hash: Vec<u8>,
    pub state: super::partition::State,
    pub table_id: [u8; 16],
    pub partition_id: super::PartitionId,
    pub content_hash: Option<Vec<u8>>,
    pub commit_seq: super::CommitSeq,
    pub pages: Vec<Block>,
    pub indexes: Vec<Block>,
}
