//! Exact reductions over visible, filtered rows.
use super::Cell;
use crate::{
    Error, Result,
    aggregate::{Aggregate, Finalize, State},
};
use zerocopy::{
    FromBytes, Immutable, IntoBytes,
    little_endian::{U64, U128},
};

/// Operation tags in version 1 of the partial state.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum Metric {
    /// Count non-null samples. Use a constant non-null input for COUNT(*).
    Count = 1,
    /// Total coefficient at the input scale.
    Sum = 2,
    /// Arithmetic mean with six extra decimal places, rounded half to even.
    Mean = 3,
    /// Smallest non-null coefficient.
    Min = 4,
    /// Largest non-null coefficient.
    Max = 5,
    /// First non-null coefficient in the specified order.
    Open = 6,
    /// Last non-null coefficient in the specified order.
    Close = 7,
}

/// Input to a reduction. Assign ordinals before splitting the ordered stream.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Sample {
    /// Signed coefficient at the measure's scale. All operations ignore nulls.
    pub value: Option<i128>,
    /// Unique position in the complete order, including all tie breakers.
    pub ordinal: u64,
}

/// Merge only disjoint subsets of the same group, snapshot and query.
/// The caller supplies known prior contributions for retraction. The state
/// checks arithmetic feasibility but does not record individual members.
/// COUNT returns U64. Other measures return I128, or Null on empty input.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Measure {
    metric: Metric,
    scale: u8,
}

// Keep both signs until finalization. Each magnitude and the count grow
// monotonically on merge, so no partitioning can hide an overflow.
#[derive(Default, FromBytes, IntoBytes, Immutable)]
#[repr(C)]
struct Partial {
    metric: u8,
    scale: u8,
    count: U64,
    positive: U128,
    negative: U128,
    ordinal: U64,
}

impl Partial {
    fn feasible(&self, count: u64) -> bool {
        let minimum = self.positive.get().div_ceil(i128::MAX.cast_unsigned())
            + self.negative.get().div_ceil(i128::MIN.unsigned_abs());
        minimum <= u128::from(count)
    }

    fn side(&mut self, value: i128) -> &mut U128 {
        if value < 0 {
            &mut self.negative
        } else {
            &mut self.positive
        }
    }

    fn coefficient(&self, mean: bool) -> Result<i128> {
        let (p, n) = (self.positive.get(), self.negative.get());
        let mut magnitude = p.abs_diff(n);
        if mean {
            magnitude = scaled_mean(magnitude, self.count.get())?;
        }
        if n > p && magnitude == i128::MIN.unsigned_abs() {
            return Ok(i128::MIN);
        }
        let signed = i128::try_from(magnitude).map_err(|_| Error::OutOfSpace)?;
        Ok(if n > p { -signed } else { signed })
    }
}

const EXTRA_DIGITS: u8 = 6;

fn scaled_mean(magnitude: u128, count: u64) -> Result<u128> {
    // Scale only the remainder (strictly smaller than a nonzero u64).
    // The integral part times FACTOR is even, so only the tail affects ties.
    const FACTOR: u128 = 10_u128.pow(EXTRA_DIGITS as u32);
    let count = u128::from(count);
    let fraction = (magnitude % count) * FACTOR;
    let tail = fraction / count;
    let twice = 2 * (fraction % count);
    let up = twice > count || (twice == count && tail % 2 == 1);
    (magnitude / count)
        .checked_mul(FACTOR)
        .and_then(|whole| whole.checked_add(tail + u128::from(up)))
        .ok_or(Error::OutOfSpace)
}

impl Measure {
    pub(crate) const VERSION: u64 = 1;

    /// Use zero scale for integers.
    ///
    /// # Errors
    /// Rejects input or result scales above 38.
    pub fn new(metric: Metric, scale: u8) -> Result<Self> {
        if scale > 38 || (metric == Metric::Mean && scale > 38 - EXTRA_DIGITS) {
            return Err(Error::Unsupported);
        }
        Ok(Self { metric, scale })
    }

    fn empty(self) -> Partial {
        Partial {
            metric: self.metric as u8,
            scale: self.scale,
            ..Partial::default()
        }
    }

    fn decode(self, state: &State) -> Result<Partial> {
        if state.version != Self::VERSION {
            return Err(Error::ContractMismatch);
        }
        let part = Partial::read_from_bytes(&state.bytes).map_err(|_| Error::Corrupt)?;
        if part.metric != self.metric as u8 || part.scale != self.scale {
            return Err(Error::ContractMismatch);
        }
        let ordered = matches!(self.metric, Metric::Open | Metric::Close);
        if (!ordered || part.count.get() == 0) && part.ordinal.get() != 0 {
            return Err(Error::Corrupt);
        }
        let valid = match self.metric {
            Metric::Count => part.positive.get() == 0 && part.negative.get() == 0,
            Metric::Sum | Metric::Mean => part.feasible(part.count.get()),
            // A nonempty extrema state holds exactly one candidate.
            _ => part.feasible(part.count.get().min(1)),
        };
        if !valid {
            return Err(Error::Corrupt);
        }
        Ok(part)
    }

    fn combine(self, target: &mut State, right: &Partial) -> Result<()> {
        let mut left = self.decode(target)?;
        if right.count.get() == 0 {
            return Ok(());
        }
        let count = left
            .count
            .get()
            .checked_add(right.count.get())
            .ok_or(Error::OutOfSpace)?;
        match self.metric {
            Metric::Count => {}
            Metric::Sum | Metric::Mean => {
                left.positive = left
                    .positive
                    .get()
                    .checked_add(right.positive.get())
                    .ok_or(Error::OutOfSpace)?
                    .into();
                left.negative = left
                    .negative
                    .get()
                    .checked_add(right.negative.get())
                    .ok_or(Error::OutOfSpace)?
                    .into();
            }
            _ if left.count.get() == 0 || self.choose_right(&left, right)? => {
                left.positive = right.positive;
                left.negative = right.negative;
                left.ordinal = right.ordinal;
            }
            _ => {}
        }
        left.count = count.into();
        target.bytes.copy_from_slice(left.as_bytes());
        Ok(())
    }

    fn choose_right(self, left: &Partial, right: &Partial) -> Result<bool> {
        let a = left.coefficient(false)?;
        let b = right.coefficient(false)?;
        let (first, second) = (left.ordinal.get(), right.ordinal.get());
        match self.metric {
            Metric::Min => Ok(b < a),
            Metric::Max => Ok(b > a),
            _ if first == second && a != b => Err(Error::Conflict),
            Metric::Open => Ok(second < first),
            _ => Ok(second > first),
        }
    }
}

impl Aggregate for Measure {
    type Input = Sample;

    fn initial(&self) -> State {
        State {
            version: Self::VERSION,
            bytes: self.empty().as_bytes().to_vec(),
        }
    }

    fn supports_retraction(&self) -> bool {
        matches!(self.metric, Metric::Count | Metric::Sum | Metric::Mean)
    }

    fn accumulate(&self, state: &mut State, sample: &Sample) -> Result<()> {
        let mut part = self.empty();
        if let Some(value) = sample.value {
            part.count = 1.into();
            if self.metric != Metric::Count {
                *part.side(value) = value.unsigned_abs().into();
            }
            if matches!(self.metric, Metric::Open | Metric::Close) {
                part.ordinal = sample.ordinal.into();
            }
        }
        self.combine(state, &part)
    }

    fn merge(&self, target: &mut State, source: &State) -> Result<()> {
        self.combine(target, &self.decode(source)?)
    }

    fn retract(&self, state: &mut State, sample: &Sample) -> Result<()> {
        if !self.supports_retraction() {
            return Err(Error::Unsupported);
        }
        let mut part = self.decode(state)?;
        let Some(value) = sample.value else {
            return Ok(());
        };
        part.count = part
            .count
            .get()
            .checked_sub(1)
            .ok_or(Error::Conflict)?
            .into();
        if self.metric != Metric::Count {
            let side = part.side(value);
            *side = side
                .get()
                .checked_sub(value.unsigned_abs())
                .ok_or(Error::Conflict)?
                .into();
            if !part.feasible(part.count.get()) {
                return Err(Error::Conflict);
            }
        }
        state.bytes.copy_from_slice(part.as_bytes());
        Ok(())
    }
}

impl Finalize for Measure {
    type Output = Cell;

    fn finalize(&self, state: &State) -> Result<Cell> {
        let part = self.decode(state)?;
        match self.metric {
            Metric::Count => Ok(Cell::U64(part.count.get())),
            _ if part.count.get() == 0 => Ok(Cell::Null),
            _ => part
                .coefficient(self.metric == Metric::Mean)
                .map(Cell::I128),
        }
    }
}

#[cfg(test)]
#[path = "reduction.tests.rs"]
mod tests;
