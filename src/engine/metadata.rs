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
#[cfg(test)]
#[path = "metadata.tests.rs"]
mod tests;
mod wire;

pub(super) fn schema_fingerprints(schema: &Record) -> Result<(Vec<u8>, Vec<u8>)> {
    wire::fingerprints(schema)
}

pub(super) const FORMAT_MAJOR: u16 = 2;
const GROUPED_PAGES: FeatureRequirement = FeatureRequirement {
    id: 0x4d50_4732,
    version: 1,
};
const DICTIONARY_PAGES: FeatureRequirement = FeatureRequirement {
    id: 0x4d50_4431,
    version: 1,
};
// Keep MPG2 bit 0 and require bit 5 before older readers parse column flags.
const DICTIONARY_LAYOUT: u16 = 1 | (1 << 5);
const JOURNAL: FeatureRequirement = FeatureRequirement {
    id: 0x4d50_5131,
    version: 1,
};
const COMPACTION: FeatureRequirement = FeatureRequirement {
    id: 0x4d50_4331,
    version: 1,
};
const SEALING: FeatureRequirement = FeatureRequirement {
    id: 0x4d50_5331,
    version: 1,
};
const VERSIONED: FeatureRequirement = FeatureRequirement {
    id: 0x4d50_5631,
    version: 1,
};
const MUTATIONS: FeatureRequirement = FeatureRequirement {
    id: 0x4d50_4d31,
    version: 1,
};
const TTL: FeatureRequirement = FeatureRequirement {
    id: 0x4d50_5431,
    version: 1,
};
const TABLE_TTL: FeatureRequirement = FeatureRequirement {
    id: 0x4d50_5731,
    version: 1,
};

fn require_versioned(profile: &mut FileProfile) {
    profile.required_readers.push(VERSIONED);
    profile.required_writers.push(VERSIONED);
}

pub(super) fn grouped(schema: &Record) -> bool {
    schema.fields.iter().any(|field| {
        !field.codecs.is_empty() && !matches!(&field.codecs[..], [codec] if codec == "raw")
    })
}

pub(super) fn dictionary(schema: &Record) -> bool {
    schema.fields.iter().any(|field| {
        field
            .codecs
            .iter()
            .any(|codec| codec == data::DICTIONARY_NAME)
    })
}

fn page_features(schema: &Record) -> &'static [FeatureRequirement] {
    if dictionary(schema) {
        &[GROUPED_PAGES, DICTIONARY_PAGES]
    } else {
        &[GROUPED_PAGES]
    }
}

impl FileOptions {
    pub(in crate::engine) fn enable_table_ttl(&mut self) -> Result<()> {
        let mut profile = self.profile.clone();
        for feature in [COMPACTION, TTL, TABLE_TTL] {
            if !profile.required_readers.contains(&feature) {
                profile.required_readers.push(feature.clone());
                profile.required_writers.push(feature);
            }
        }
        self.profile = Header::from_options(self, profile, &self.compression)?.profile;
        Ok(())
    }

    /// Enable durable TTL policy and recovery metadata on a raw compactable file.
    ///
    /// # Errors
    /// Rejects incompatible profiles without changing these options.
    pub fn enable_ttl(&mut self) -> Result<()> {
        let mut profile = self.profile.clone();
        for feature in [COMPACTION, TTL] {
            if !profile.required_readers.contains(&feature) {
                profile.required_readers.push(feature.clone());
                profile.required_writers.push(feature);
            }
        }
        self.profile = Header::from_options(self, profile, &self.compression)?.profile;
        Ok(())
    }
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

    /// Select key replacement using the maximum `(revision, commit_seq, op_index)`.
    /// Creation and reopen require a nonempty key and an explicit, non-nullable
    /// `u64` revision field outside the key. Existing files retain their mode.
    #[must_use]
    pub fn versioned(table_id: [u8; 16], partition: u64, schema: Record) -> Self {
        let mut options = Self::append_only(table_id, partition, schema);
        options.mode = FileMode::Versioned;
        require_versioned(&mut options.profile);
        options
    }

    /// Select strict, raw versioned storage with conditional mutations and
    /// deletion barriers. Both readers and writers must opt in on reopen.
    /// Existing replacement-only files cannot be upgraded in place.
    #[must_use]
    pub fn mutable(table_id: [u8; 16], partition: u64, schema: Record) -> Self {
        let mut options = Self::versioned(table_id, partition, schema);
        options.profile.required_readers.push(MUTATIONS);
        options.profile.required_writers.push(MUTATIONS);
        options
    }

    /// Reserve a second address range inside a new strict local file.
    /// Use the same options on reopen. Only raw append-only and mutation
    /// profiles can opt in. Existing files are never converted.
    ///
    /// # Errors
    /// Rejects unsupported layouts and invalid contracts before changing
    /// the options or creating a file.
    pub fn enable_compaction(&mut self) -> Result<()> {
        let mut profile = self.profile.clone();
        if !profile.required_readers.contains(&COMPACTION) {
            profile.required_readers.push(COMPACTION);
            profile.required_writers.push(COMPACTION);
        }
        self.profile = Header::from_options(self, profile, &self.compression)?.profile;
        Ok(())
    }

    /// Create or reopen a sealable raw partition. This also enables
    /// compaction. Use the same options for the entire file lifetime.
    ///
    /// # Errors
    /// Rejects unsupported storage, schemas or feature combinations.
    pub fn enable_sealing(&mut self) -> Result<()> {
        let mut profile = self.profile.clone();
        for requirement in [COMPACTION, SEALING] {
            if !profile.required_readers.contains(&requirement) {
                profile.required_readers.push(requirement.clone());
                profile.required_writers.push(requirement);
            }
        }
        self.profile = Header::from_options(self, profile, &self.compression)?.profile;
        Ok(())
    }

    /// Opt in to grouped pages for creation or reopen. This pins version 1
    /// of the MPG2 feature for both readers and writers, even when individual
    /// pages fall back to raw bytes. Existing files are never upgraded.
    ///
    /// For fixed-width fields, list a nonempty subset of `lz4`, `delta-lz4`,
    /// `sparse`, `dictionary` in that order. Only `i64`, `u64` and nanosecond
    /// timestamps support `delta-lz4`. Only `u64` supports `dictionary`, which
    /// also requires MPD1 v1. Leave other lists empty or use just `raw`.
    ///
    /// # Errors
    /// Rejects incompatible profiles and invalid schemas, including schemas
    /// without any non-raw candidate. On error the options remain unchanged.
    pub fn enable_page_codecs(&mut self) -> Result<()> {
        let mut profile = self.profile.clone();
        for required in [&mut profile.required_readers, &mut profile.required_writers] {
            for feature in page_features(&self.schema) {
                if required.contains(feature) {
                    continue;
                }
                let position = required
                    .iter()
                    .position(|f| f == &VERSIONED)
                    .unwrap_or(required.len());
                required.insert(position, feature.clone());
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
    pub(super) fn table_ttl(&self) -> bool {
        self.profile.required_readers.contains(&TABLE_TTL)
    }

    pub(super) fn ttl(&self) -> bool {
        self.profile.required_readers.contains(&TTL)
    }
    pub(super) fn journal(&self) -> bool {
        self.profile.required_readers.first() == Some(&JOURNAL)
    }

    pub(super) fn mutations(&self) -> bool {
        self.profile.required_readers.contains(&MUTATIONS)
    }

    pub(super) fn compactable(&self) -> bool {
        self.profile.required_readers.contains(&COMPACTION)
    }

    pub(super) fn sealable(&self) -> bool {
        self.profile.required_readers.contains(&SEALING)
    }

    fn layout(&self) -> u16 {
        if dictionary(&self.schema) {
            return DICTIONARY_LAYOUT;
        }
        u16::from(grouped(&self.schema))
            | (u16::from(self.journal()) << 1)
            | (u16::from(self.mutations()) << 2)
            | (u16::from(self.compactable()) << 3)
            | (u16::from(self.sealable()) << 4)
            | (u16::from(self.ttl()) << 6)
            | (u16::from(self.table_ttl()) << 7)
    }

    pub(super) fn buffered(options: &FileOptions) -> Result<Self> {
        let mut header = Self::requested(options)?;
        if options.storage.read_only
            || grouped(&header.schema)
            || header.mutations()
            || header.compactable()
        {
            return Err(Error::Unsupported);
        }
        header.profile.required_readers.insert(0, JOURNAL);
        header.profile.required_writers.insert(0, JOURNAL);
        Ok(header)
    }

    // Both headers already passed the directional feature and format checks.
    // Optional features remain those of the file, even for an older caller.
    pub(super) fn matches_contract(&self, expected: &Self) -> bool {
        self.table_id == expected.table_id
            && self.partition == expected.partition
            && self.schema == expected.schema
            && self.mutations() == expected.mutations()
            && self.compactable() == expected.compactable()
            && self.sealable() == expected.sealable()
            && self.ttl() == expected.ttl()
            && self.table_ttl() == expected.table_ttl()
    }

    pub(super) fn requested(options: &FileOptions) -> Result<Self> {
        Self::from_options(options, options.profile.clone(), &options.compression)
    }

    fn from_options(
        options: &FileOptions,
        mut profile: FileProfile,
        compression: &Compression,
    ) -> Result<Self> {
        let versioned = matches!(options.mode, FileMode::Versioned);
        if versioned != options.schema.revision_field.is_some()
            || matches!(compression, Compression::SchemaCodecs) != grouped(&options.schema)
            || !matches!(options.sync, SyncPolicy::Strict)
            || !matches!(options.storage.access, Access::Auto | Access::Positioned)
            || options.storage.name != "local"
        {
            return Err(Error::Unsupported);
        }
        // A caller can opt in by setting mode on ordinary options. Never
        // complete a partial (or incompatible) explicit feature declaration.
        if versioned
            && !profile
                .required_readers
                .iter()
                .chain(&profile.required_writers)
                .any(|f| f.id == VERSIONED.id || f.id == MUTATIONS.id)
        {
            require_versioned(&mut profile);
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
        let layout: &[FeatureRequirement] = if grouped(&self.schema) {
            page_features(&self.schema)
        } else if persisted && self.journal() {
            &[JOURNAL]
        } else {
            &[]
        };
        let readers = &self.profile.required_readers;
        let writers = &self.profile.required_writers;
        let mode: &[FeatureRequirement] = match (
            self.schema.revision_field,
            self.mutations(),
            self.compactable(),
        ) {
            (None, false, true)
                if layout.is_empty() && self.ttl() && self.table_ttl() && !self.sealable() =>
            {
                &[COMPACTION, TTL, TABLE_TTL]
            }
            (Some(_), true, true)
                if layout.is_empty() && self.ttl() && self.table_ttl() && !self.sealable() =>
            {
                &[VERSIONED, MUTATIONS, COMPACTION, TTL, TABLE_TTL]
            }
            (None, false, true) if layout.is_empty() && self.ttl() && !self.sealable() => {
                &[COMPACTION, TTL]
            }
            (Some(_), true, true) if layout.is_empty() && self.ttl() && !self.sealable() => {
                &[VERSIONED, MUTATIONS, COMPACTION, TTL]
            }
            (None, false, true) if layout.is_empty() && self.sealable() => &[COMPACTION, SEALING],
            (Some(_), true, true) if layout.is_empty() && self.sealable() => {
                &[VERSIONED, MUTATIONS, COMPACTION, SEALING]
            }
            (None, false, true) if layout.is_empty() => &[COMPACTION],
            (Some(_), true, true) if layout.is_empty() => &[VERSIONED, MUTATIONS, COMPACTION],
            (Some(_), true, false) if layout.is_empty() => &[VERSIONED, MUTATIONS],
            (Some(_), false, false) => &[VERSIONED],
            (None, false, false) => &[],
            _ => return Err(Error::Unsupported),
        };
        if self.profile.format_major != FORMAT_MAJOR
            || self.profile.format_minor != 0
            || readers.strip_prefix(layout) != Some(mode)
            || (!read_only && writers != readers)
            || (writers.contains(&SEALING) && !self.sealable())
            || (writers.contains(&COMPACTION) && !self.compactable())
            || (writers.contains(&MUTATIONS) && !self.mutations())
            || (persisted && readers.iter().any(|f| !writers.contains(f)))
        {
            return Err(Error::Unsupported);
        }
        let schema = &mut self.schema;
        data::validate(schema)?;
        if schema.version == 0 {
            return Err(Error::InvalidSchema);
        }
        let (physical, contract) = schema_fingerprints(schema)?;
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

    pub(super) fn diagnostics(&self, generation: u64, rows: usize, state: &str) -> Vec<Diagnostic> {
        let mode = self.schema.revision_field.map_or_else(
            || "append-only".to_owned(),
            |id| format!("versioned revision_field={id} rule=max(revision,commit_seq,op_index)"),
        );
        let mut output = vec![
            Diagnostic {
                component: "file".into(),
                message: format!(
                    "partition={} generation={generation} state={state} rows={rows} table={:032x} format={FORMAT_MAJOR}.0 mode={mode}",
                    self.partition,
                    u128::from_be_bytes(self.table_id),
                ),
            },
            Diagnostic {
                component: "storage".into(),
                message: if self.journal() {
                    "Positioned (local MPQ1 journal, raw pages), read-only".into()
                } else if self.sealable() {
                    "Positioned (local MPS1 archive, raw pages), read-only".into()
                } else if self.compactable() {
                    "Positioned (local MPC1 compaction, raw pages), read-only".into()
                } else if self.mutations() {
                    "Positioned (local MPM1 mutations, raw pages), read-only".into()
                } else if dictionary(&self.schema) {
                    "Positioned (local MPG2 grouped pages, MPD1 dictionary v1), read-only".into()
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
