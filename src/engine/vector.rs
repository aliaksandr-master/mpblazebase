//! Signed 64-bit comparisons shared by byte kernels and nullable scans.

use super::Cell;
use crate::{
    Error, Result,
    kernels::{Kernel, Mode},
};

#[cfg(test)]
#[path = "vector.tests.rs"]
mod tests;

pub(super) const MIN_VECTOR_ROWS: usize = 16;

type Word = [u8; size_of::<i64>()];

/// Compare packed little-endian `i64` prices against an exclusive lower bound.
///
/// [`Kernel::execute`] appends one byte per price, 1 for a match and 0 otherwise.
/// A partial price returns [`Error::ContractMismatch`]. [`Mode::Simd`] requires
/// little-endian `AArch64` with NEON and otherwise returns [`Error::Unsupported`].
/// Neither error changes the output.
#[derive(Debug, Clone, Copy)]
pub struct PriceFilter {
    threshold: i64,
}

impl PriceFilter {
    /// Select prices strictly greater than `threshold`.
    #[must_use]
    pub const fn new(threshold: i64) -> Self {
        Self { threshold }
    }

    fn apply(self, mode: &Mode, input: &[u8], output: &mut Vec<u8>, simd: bool) -> Result<()> {
        if matches!(mode, Mode::Simd) && !simd {
            return Err(Error::Unsupported);
        }
        let (words, tail) = input.as_chunks::<{ size_of::<i64>() }>();
        if !tail.is_empty() {
            return Err(Error::ContractMismatch);
        }
        output
            .try_reserve(words.len())
            .map_err(|_| Error::Backpressure)?;
        match mode {
            Mode::Scalar => output.extend(
                words
                    .iter()
                    .map(|&word| u8::from(i64::from_le_bytes(word) > self.threshold)),
            ),
            Mode::Simd => {
                compare_blocks(words, self.threshold, output);
            }
        }
        Ok(())
    }
}

impl Kernel for PriceFilter {
    fn execute(&self, mode: Mode, input: &[u8], output: &mut Vec<u8>) -> Result<()> {
        self.apply(&mode, input, output, available())
    }
}

pub(super) fn available() -> bool {
    #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
    {
        std::arch::is_aarch64_feature_detected!("neon")
    }
    #[cfg(not(all(target_arch = "aarch64", target_endian = "little")))]
    {
        false
    }
}

// Keep the full loop in one symbol so release builds can be checked for
// vector instructions. Byte arrays require no alignment, even for the tail.
#[inline(never)]
fn compare_blocks(words: &[Word], threshold: i64, output: &mut Vec<u8>) {
    output.extend(
        words
            .iter()
            .map(|&word| u8::from(i64::from_le_bytes(word) > threshold)),
    );
}

fn price(cell: &Cell) -> Result<i64> {
    match cell {
        Cell::I64(value) => Ok(*value),
        // No signed threshold is smaller than MIN, so NULL never matches.
        Cell::Null => Ok(i64::MIN),
        _ => Err(Error::ContractMismatch),
    }
}

// The scan planner supplies the result of its per-batch availability probe.
pub(super) fn greater(values: &[Cell], threshold: i64, enable: bool) -> Result<Vec<bool>> {
    const BLOCK: usize = 128;
    if !enable {
        return values
            .iter()
            .map(|cell| Ok(price(cell)? > threshold))
            .collect();
    }
    let mut result = Vec::with_capacity(values.len());
    let mut words = [[0; size_of::<i64>()]; BLOCK];
    let mut mask = Vec::with_capacity(BLOCK);
    for cells in values.chunks(BLOCK) {
        for (word, cell) in words.iter_mut().zip(cells) {
            *word = price(cell)?.to_le_bytes();
        }
        mask.clear();
        compare_blocks(&words[..cells.len()], threshold, &mut mask);
        result.extend(mask.iter().map(|&byte| byte != 0));
    }
    Ok(result)
}
