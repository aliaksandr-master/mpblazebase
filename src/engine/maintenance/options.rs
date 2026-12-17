use crate::{
    Error, Result,
    accelerators::{CompactionStrategy, RewriteBudget},
    compaction::Policy,
    config::MAX_CONFIG_BYTES,
};
use std::num::{NonZeroU32, NonZeroUsize};
use toml_edit::{DocumentMut, Item, Table};

/// One maintenance request. Limits apply independently of writer admission.
pub struct CompactionOptions {
    /// Manual disables scheduling, while explicit requests remain available.
    pub policy: Policy,
    pub strategy: CompactionStrategy,
    pub budget: RewriteBudget,
    /// Maximum logical size of the selected input run set.
    pub max_input_bytes: usize,
    /// Limit on the estimated scratch space for one merge.
    pub max_scratch_bytes: usize,
}

impl Default for CompactionOptions {
    fn default() -> Self {
        Self {
            policy: Policy::Manual,
            strategy: CompactionStrategy::Automatic,
            budget: RewriteBudget {
                max_output_bytes: NonZeroUsize::new(65 * 1024 * 1024).unwrap_or(NonZeroUsize::MIN),
                max_amplification_milli: NonZeroU32::new(128_000).unwrap_or(NonZeroU32::MIN),
            },
            max_input_bytes: 128 * 1024 * 1024,
            max_scratch_bytes: 1024 * 1024 * 1024,
        }
    }
}

fn limit(table: &mut Table, key: &str, fallback: usize) -> Result<usize> {
    let Some(value) = table.remove(key) else {
        return Ok(fallback);
    };
    value
        .as_integer()
        .and_then(|n| usize::try_from(n).ok())
        .filter(|&n| n > 0)
        .ok_or(Error::InvalidSchema)
}

impl CompactionOptions {
    /// Parse a standalone owner document containing only a `[compaction]`
    /// table. Require `policy = "manual"` or `policy = "automatic"`.
    ///
    /// # Errors
    /// Rejects unknown properties, invalid limits and oversized documents.
    pub fn from_toml(input: &str) -> Result<Self> {
        if input.len() > MAX_CONFIG_BYTES {
            return Err(Error::Unsupported);
        }
        let mut doc = input
            .parse::<DocumentMut>()
            .map_err(|_| Error::InvalidSchema)?;
        let mut table = doc
            .remove("compaction")
            .and_then(|t| t.into_table().ok())
            .ok_or(Error::InvalidSchema)?;
        let policy = match table.remove("policy").as_ref().and_then(Item::as_str) {
            Some("automatic") => Policy::Automatic,
            Some("manual") => Policy::Manual,
            _ => return Err(Error::InvalidSchema),
        };
        let defaults = Self::default();
        let max_input_bytes = limit(&mut table, "max_input_bytes", defaults.max_input_bytes)?;
        let max_scratch_bytes = limit(&mut table, "max_scratch_bytes", defaults.max_scratch_bytes)?;
        let output = limit(
            &mut table,
            "max_output_bytes",
            defaults.budget.max_output_bytes.get(),
        )?;
        let ratio = limit(
            &mut table,
            "max_amplification_milli",
            defaults.budget.max_amplification_milli.get() as usize,
        )?;
        let pass = limit(&mut table, "fields_per_pass", 0)?;
        if !doc.is_empty() || !table.is_empty() {
            return Err(Error::Unsupported);
        }
        Ok(Self {
            policy,
            max_input_bytes,
            max_scratch_bytes,
            strategy: NonZeroUsize::new(pass)
                .map_or(CompactionStrategy::Automatic, |fields_per_pass| {
                    CompactionStrategy::Vertical { fields_per_pass }
                }),
            budget: RewriteBudget {
                max_output_bytes: NonZeroUsize::new(output).ok_or(Error::InvalidSchema)?,
                max_amplification_milli: u32::try_from(ratio)
                    .ok()
                    .and_then(NonZeroU32::new)
                    .ok_or(Error::InvalidSchema)?,
            },
        })
    }
}
