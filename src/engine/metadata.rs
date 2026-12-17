use super::data;
use crate::{
    Error, Result,
    accelerators::{
        Compression, FeatureRequirement, FileMode, FileOptions, FileProfile, IngestOrder,
        InsertOptions, RetryPolicy,
    },
    commit::SyncPolicy,
    maintenance::Diagnostic,
    schema::Record,
    storage::{Access, Profile},
    write::{Batch, Durability, Ordering},
};
mod wire;

pub(super) const FORMAT_MAJOR: u16 = 2;
const GROUPED_PAGES: FeatureRequirement = FeatureRequirement {
    id: 0x4d50_4732,
    version: 1,
};
const JOURNAL: FeatureRequirement = FeatureRequirement {
    id: 0x4d50_5131,
    version: 1,
};

pub(super) fn grouped(schema: &Record) -> bool {
    schema.fields.iter().any(|field| {
        !field.codecs.is_empty() && !matches!(&field.codecs[..], [codec] if codec == "raw")
    })
}

impl FileOptions {
    /// Select raw append-only storage with strict barriers on a local filesystem.
    #[must_use]
    pub fn append_only(table_id: [u8; 16], partition: u64, schema: Record) -> Self {
        Self {
            table_id,
            partition,
            schema,
            mode: FileMode::AppendOnly,
            storage: Profile {
                name: "local".into(),
                access: Access::Positioned,
                read_only: false,
            },
            sync: SyncPolicy::Strict,
            compression: Compression::Uncompressed,
            profile: FileProfile {
                format_major: FORMAT_MAJOR,
                format_minor: 0,
                required_readers: Vec::new(),
                required_writers: Vec::new(),
                optional: Vec::new(),
            },
        }
    }

    /// Opt in to grouped pages for creation or reopen. This pins version 1
    /// of the MPG2 feature for both readers and writers, even when individual
    /// pages fall back to raw bytes. Existing files are never upgraded.
    ///
    /// For fixed-width fields, list a nonempty subset of `lz4`, `delta-lz4`,
    /// `sparse` in that order. Only `i64`, `u64` and nanosecond timestamps
    /// support `delta-lz4`. Leave other lists empty or use just `raw`.
    ///
    /// # Errors
    /// Rejects incompatible profiles and invalid schemas, including schemas
    /// without any non-raw candidate. On error the options remain unchanged.
    pub fn enable_page_codecs(&mut self) -> Result<()> {
        let mut profile = self.profile.clone();
        for required in [&mut profile.required_readers, &mut profile.required_writers] {
            if !required.contains(&GROUPED_PAGES) {
                required.push(GROUPED_PAGES);
            }
        }
        self.profile = Header::from_options(self, profile, &Compression::SchemaCodecs)?.profile;
        self.compression = Compression::SchemaCodecs;
        Ok(())
    }
}

impl<T> Batch<T> {
    /// Submit an ordered batch without retry deduplication.
    #[must_use]
    pub const fn durable(operations: Vec<T>) -> Self {
        Self {
            operations,
            retry_id: None,
            ordering: Ordering::Ordered,
            durability: Durability::Durable,
        }
    }
}

impl Default for InsertOptions {
    fn default() -> Self {
        Self {
            order: IngestOrder::General,
            reorder: None,
            retry: RetryPolicy::Disabled,
            layout: Vec::new(),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Header {
    pub(super) table_id: [u8; 16],
    pub(super) partition: u64,
    pub(super) schema: Record,
    pub(super) profile: FileProfile,
}

impl Header {
    pub(super) fn journal(&self) -> bool {
        self.profile.required_readers == [JOURNAL]
    }

    fn layout(&self) -> u16 {
        u16::from(grouped(&self.schema)) | (u16::from(self.journal()) << 1)
    }

    pub(super) fn buffered(options: &FileOptions) -> Result<Self> {
        let mut header = Self::requested(options)?;
        if options.storage.read_only || grouped(&header.schema) {
            return Err(Error::Unsupported);
        }
        header.profile.required_readers.push(JOURNAL);
        header.profile.required_writers.push(JOURNAL);
        Ok(header)
    }

    // Both headers already passed the directional feature and format checks.
    // Optional features remain those of the file, even for an older caller.
    pub(super) fn matches_contract(&self, expected: &Self) -> bool {
        self.table_id == expected.table_id
            && self.partition == expected.partition
            && self.schema == expected.schema
    }

    pub(super) fn requested(options: &FileOptions) -> Result<Self> {
        Self::from_options(options, options.profile.clone(), &options.compression)
    }

    fn from_options(
        options: &FileOptions,
        profile: FileProfile,
        compression: &Compression,
    ) -> Result<Self> {
        if !matches!(options.mode, FileMode::AppendOnly)
            || matches!(compression, Compression::SchemaCodecs) != grouped(&options.schema)
            || !matches!(options.sync, SyncPolicy::Strict)
            || !matches!(options.storage.access, Access::Auto | Access::Positioned)
            || options.storage.name != "local"
        {
            return Err(Error::Unsupported);
        }
        let mut header = Self {
            table_id: options.table_id,
            partition: options.partition,
            schema: options.schema.clone(),
            profile,
        };
        header.validate(options.storage.read_only, false)?;
        Ok(header)
    }

    fn validate(&mut self, read_only: bool, persisted: bool) -> Result<()> {
        let required: &[FeatureRequirement] = if grouped(&self.schema) {
            &[GROUPED_PAGES]
        } else if persisted && self.journal() {
            &[JOURNAL]
        } else {
            &[]
        };
        if self.profile.format_major != FORMAT_MAJOR
            || self.profile.format_minor != 0
            || self.profile.required_readers != required
            || (!read_only && self.profile.required_writers != required)
            || (persisted
                && required
                    .iter()
                    .any(|f| !self.profile.required_writers.contains(f)))
        {
            return Err(Error::Unsupported);
        }
        let schema = &mut self.schema;
        data::validate(schema)?;
        if schema.version == 0 {
            return Err(Error::InvalidSchema);
        }
        let (physical, contract) = wire::fingerprints(schema)?;
        if ((persisted || !schema.schema_hash.is_empty()) && schema.schema_hash != physical)
            || ((persisted || !schema.contract_hash.is_empty()) && schema.contract_hash != contract)
        {
            return Err(Error::ContractMismatch);
        }
        schema.schema_hash = physical;
        schema.contract_hash = contract;
        Ok(())
    }

    pub(super) fn encode(&self) -> Result<Vec<u8>> {
        wire::encode(self)
    }

    pub(super) fn decode(bytes: &[u8], read_only: bool) -> Result<Self> {
        let mut header = wire::decode(bytes)?;
        header
            .validate(read_only, true)
            .map_err(|error| match error {
                Error::Unsupported => Error::Unsupported,
                _ => Error::Corrupt,
            })?;
        Ok(header)
    }

    pub(super) fn diagnostics(&self, generation: u64, rows: usize) -> Vec<Diagnostic> {
        let mut output = vec![
            Diagnostic {
                component: "file".into(),
                message: format!(
                    "partition={} generation={generation} state=OPEN rows={rows} table={:032x} format={FORMAT_MAJOR}.0 mode=append-only",
                    self.partition,
                    u128::from_be_bytes(self.table_id),
                ),
            },
            Diagnostic {
                component: "storage".into(),
                message: if self.journal() {
                    "Positioned (local MPQ1 journal, raw pages), read-only".into()
                } else if grouped(&self.schema) {
                    "Positioned (local MPG2 grouped pages, SchemaCodecs v1), read-only".into()
                } else {
                    "Positioned (local raw profile), read-only".into()
                },
            },
            Diagnostic {
                component: "schema".into(),
                message: format!("{:?}", self.schema),
            },
        ];
        for feature in &self.profile.optional {
            output.push(Diagnostic {
                component: "optional".into(),
                message: format!("ignored id={} version={}", feature.id, feature.version),
            });
        }
        output
    }
}
