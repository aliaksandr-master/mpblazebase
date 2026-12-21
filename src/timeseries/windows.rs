use super::{Error, Result, Series, Tick};
use std::{cmp::Reverse, collections::BinaryHeap, iter};

/// Missing intervals never imply a zero price or a forward-filled observation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Gaps {
    /// Omit empty windows and jump to the next observation.
    Skip,
    /// Yield every interval, including leading and trailing empty windows.
    Emit,
}

/// An OHLCV reduction over at least one observation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Candle {
    pub open: i64,
    pub high: i64,
    pub low: i64,
    pub close: i64,
    pub volume: u128,
    pub count: u64,
}

impl Candle {
    pub(super) fn new(tick: Tick) -> Self {
        Self {
            open: tick.price_ticks,
            high: tick.price_ticks,
            low: tick.price_ticks,
            close: tick.price_ticks,
            volume: u128::from(tick.volume),
            count: 1,
        }
    }

    fn include(&mut self, tick: Tick) {
        self.high = self.high.max(tick.price_ticks);
        self.low = self.low.min(tick.price_ticks);
        self.close = tick.price_ticks;
        // Every live tick occupies a distinct record in this address space.
        // Even u64::MAX lots per record fit in the widened accumulator.
        self.volume += u128::from(tick.volume);
        self.count += 1;
    }
}

/// Actual half-open coverage of a UTC-aligned window, clipped to the query.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Window {
    pub start_ns: i64,
    pub end_ns: i64,
    pub candle: Option<Candle>,
}

/// Borrow the shards selected for one query. Each shard supplies its own
/// snapshot. Include all relevant days, including prior days for ASOF.
/// An empty set is an empty source.
#[derive(Clone, Copy)]
pub struct SeriesSet<'a>(pub &'a [&'a Series]);

impl<'a> SeriesSet<'a> {
    /// Merge `[start_ns, end_ns)` by (timestamp, sequence), keeping one
    /// candidate per shard. A duplicated identity terminates the stream with
    /// [`Error::Conflict`]. Discard the partial result in that case.
    pub fn range(
        self,
        id: u64,
        start_ns: i64,
        end_ns: i64,
    ) -> impl Iterator<Item = Result<Tick>> + 'a {
        let mut inputs: Vec<_> = self
            .0
            .iter()
            .map(|file| file.range(id, start_ns, end_ns))
            .collect();
        let mut heap: BinaryHeap<_> = inputs
            .iter_mut()
            .enumerate()
            .filter_map(|(slot, input)| input.next().map(|tick| Reverse((tick, slot))))
            .collect();
        iter::from_fn(move || {
            let Reverse((tick, slot)) = heap.pop()?;
            if heap.peek().is_some_and(|Reverse((other, _))| {
                (tick.event_ns, tick.sequence) == (other.event_ns, other.sequence)
            }) {
                heap.clear();
                return Some(Err(Error::Conflict));
            }
            if let Some(next) = inputs[slot].next() {
                heap.push(Reverse((next, slot)));
            }
            Some(Ok(tick))
        })
    }

    /// Probe all selected shards for the latest eligible observation.
    ///
    /// # Errors
    /// Returns [`Error::Conflict`] if the winning identity occurs in multiple shards.
    pub fn asof(self, id: u64, at_ns: i64, tolerance_ns: Option<u64>) -> Result<Option<Tick>> {
        let mut best: Option<Tick> = None;
        let mut duplicate = false;
        for tick in self
            .0
            .iter()
            .filter_map(|file| file.asof(id, at_ns, tolerance_ns))
        {
            let position = (tick.event_ns, tick.sequence);
            let previous = best.map(|t| (t.event_ns, t.sequence));
            if Some(position) > previous {
                best = Some(tick);
                duplicate = false;
            } else if Some(position) == previous {
                duplicate = true;
            }
        }
        if duplicate {
            Err(Error::Conflict)
        } else {
            Ok(best)
        }
    }

    /// Left ASOF join in input order. Repeated and unmatched rows retain
    /// their positions. An ambiguous winner returns an error for that row.
    pub fn asof_join(
        self,
        left: impl IntoIterator<Item = Tick>,
        tolerance_ns: Option<u64>,
    ) -> impl Iterator<Item = Result<(Tick, Option<Tick>)>> {
        left.into_iter().map(move |tick| {
            Ok((
                tick,
                self.asof(tick.instrument_id, tick.event_ns, tolerance_ns)?,
            ))
        })
    }

    /// Downsample a half-open range into windows aligned to Unix epoch
    /// multiples of `width_ns`. Each call folds the current raw data, so late
    /// corrections and expiry apply without a separate refresh. No synthetic
    /// data is inserted. Even dense gap output is lazy.
    ///
    /// # Errors
    /// Rejects a nonpositive width. A duplicate identity in the selected
    /// range fails the stream. Discard partial results in that case.
    pub fn windows(
        self,
        id: u64,
        start_ns: i64,
        end_ns: i64,
        width_ns: i64,
        gaps: Gaps,
    ) -> Result<impl Iterator<Item = Result<Window>> + 'a> {
        if width_ns <= 0 {
            return Err(Error::ContractMismatch);
        }
        let mut ticks = self.range(id, start_ns, end_ns).peekable();
        let mut start = start_ns;
        Ok(iter::from_fn(move || {
            if start >= end_ns {
                return None;
            }
            if gaps == Gaps::Skip
                && let Ok(tick) = ticks.peek()?
            {
                let ns = tick.event_ns;
                start = start.max(ns.saturating_sub(ns.rem_euclid(width_ns)));
            }
            let end = start
                .saturating_add(width_ns - start.rem_euclid(width_ns))
                .min(end_ns);
            let mut candle: Option<Candle> = None;
            while let Some(row) =
                ticks.next_if(|item| !item.as_ref().is_ok_and(|t| t.event_ns >= end))
            {
                match row {
                    Ok(tick) => match &mut candle {
                        Some(bar) => bar.include(tick),
                        None => candle = Some(Candle::new(tick)),
                    },
                    Err(error) => {
                        start = end_ns;
                        return Some(Err(error));
                    }
                }
            }
            let window = Window {
                start_ns: start,
                end_ns: end,
                candle,
            };
            start = end;
            Some(Ok(window))
        }))
    }
}
