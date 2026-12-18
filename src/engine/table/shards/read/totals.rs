//! One OHLCV state per file. Only pagination requires an ordered row merge.
use super::{
    Cell, Error, FieldId, Position, Result, ShardQuery, ShardReadStats, ShardWork, ShardedTable,
    bounded::Output,
};
use crate::{
    aggregate::{Aggregate, Finalize, State},
    engine::{Measure, Metric, Sample},
    schema::Record,
};

#[cfg(test)]
#[path = "totals.tests.rs"]
mod tests;

/// One bar over all matching rows, after any global offset and limit.
/// Prices and volume retain their respective input scales as integer coefficients.
#[derive(Debug)]
pub struct ShardOhlcv {
    /// Matching rows, including rows with null prices or volumes.
    pub rows: u64,
    /// Number of non-null prices.
    pub prices: u64,
    /// First non-null price in query order.
    pub open: Option<i128>,
    /// Greatest non-null price.
    pub high: Option<i128>,
    /// Smallest non-null price.
    pub low: Option<i128>,
    /// Last non-null price in query order.
    pub close: Option<i128>,
    /// Sum of non-null volumes, or None if there were none.
    pub volume: Option<i128>,
    pub stats: ShardReadStats,
    /// One partial per open file, zero for the ordered fallback.
    pub partial_count: usize,
    /// Inline partials (including order keys and vector headers) plus used sum
    /// payload bytes. Excludes spare capacity, allocator and coordinator overhead.
    pub partial_bytes: usize,
    /// A global offset or limit required merging rows before aggregation.
    pub ordered_fallback: bool,
}

fn column(schema: &Record, id: FieldId) -> Result<(usize, u8)> {
    let (index, field) = schema
        .fields
        .iter()
        .enumerate()
        .find(|(_, f)| f.id == id)
        .ok_or(Error::InvalidSchema)?;
    let ty = &field.data_type;
    let scale = match (ty.name.as_str(), ty.parameters.as_slice()) {
        ("i8" | "i16" | "i32" | "i64" | "i128" | "u8" | "u16" | "u32" | "u64" | "u128", []) => 0,
        ("decimal", [scale]) => scale.parse().map_err(|_| Error::InvalidSchema)?,
        _ => return Err(Error::Unsupported),
    };
    Ok((index, scale))
}

fn coefficient(cell: &Cell) -> Result<Option<i128>> {
    Ok(Some(match cell {
        Cell::Null => return Ok(None),
        Cell::I8(v) => i128::from(*v),
        Cell::I16(v) => i128::from(*v),
        Cell::I32(v) => i128::from(*v),
        Cell::I64(v) => i128::from(*v),
        Cell::I128(v) => *v,
        Cell::U8(v) => i128::from(*v),
        Cell::U16(v) => i128::from(*v),
        Cell::U32(v) => i128::from(*v),
        Cell::U64(v) => i128::from(*v),
        Cell::U128(v) => i128::try_from(*v).map_err(|_| Error::OutOfSpace)?,
        _ => return Err(Error::Unsupported),
    }))
}

// P is a full Position for unordered files or the final rank for paginated rows.
struct Prices<P> {
    open: (P, i128),
    close: (P, i128),
    high: i128,
    low: i128,
}

struct Totals<P> {
    rows: u64,
    prices: u64,
    range: Option<Prices<P>>,
    sum: Measure,
    volume: State,
}

impl<P: Ord + Copy> Totals<P> {
    fn new(sum: Measure) -> Self {
        Self {
            rows: 0,
            prices: 0,
            range: None,
            sum,
            volume: sum.initial(),
        }
    }

    fn include(&mut self, values: Prices<P>) {
        if let Some(range) = &mut self.range {
            range.open = range.open.min(values.open);
            range.close = range.close.max(values.close);
            range.high = range.high.max(values.high);
            range.low = range.low.min(values.low);
        } else {
            self.range = Some(values);
        }
    }

    fn add(&mut self, position: P, price: &Cell, volume: &Cell) -> Result<()> {
        // Both counters are bounded by the query's one-million-cell ceiling.
        self.rows += 1;
        if let Some(value) = coefficient(price)? {
            self.prices += 1;
            self.include(Prices {
                open: (position, value),
                close: (position, value),
                high: value,
                low: value,
            });
        }
        self.sum.accumulate(
            &mut self.volume,
            &Sample {
                value: coefficient(volume)?,
                ordinal: 0,
            },
        )
    }

    fn merge(&mut self, partial: Self) -> Result<()> {
        self.rows += partial.rows;
        self.prices += partial.prices;
        if let Some(range) = partial.range {
            self.include(range);
        }
        self.sum.merge(&mut self.volume, &partial.volume)
    }

    fn finish(&self, stats: ShardReadStats, partials: Option<usize>) -> Result<ShardOhlcv> {
        let partial_count = partials.unwrap_or_default();
        Ok(ShardOhlcv {
            rows: self.rows,
            prices: self.prices,
            open: self.range.as_ref().map(|r| r.open.1),
            high: self.range.as_ref().map(|r| r.high),
            low: self.range.as_ref().map(|r| r.low),
            close: self.range.as_ref().map(|r| r.close.1),
            volume: coefficient(&self.sum.finalize(&self.volume)?)?,
            stats,
            partial_count,
            // Every sum state uses the same fixed-size payload as the final one.
            partial_bytes: partial_count * (size_of::<Self>() + self.volume.bytes.len()),
            ordered_fallback: partials.is_none(),
        })
    }
}

impl ShardedTable {
    /// Reduce integer and fixed-scale decimal fields over selected append-only files.
    /// Both fields accept signed and unsigned 8 to 128-bit integers representable
    /// as i128, or decimal coefficients at the schema scale. Nulls are independent.
    /// Timestamp direction affects open and close. Ties use ascending route and
    /// physical position in both directions. Pagination uses [`Self::read`] first.
    ///
    /// # Errors
    /// Rejects unknown fields, unsupported types and failed or cancelled reads.
    /// Returns [`Error::OutOfSpace`] if an input or the net volume exceeds i128,
    /// or either the positive or negative volume magnitude exceeds u128.
    pub fn ohlcv(&self, query: &ShardQuery, price: FieldId, volume: FieldId) -> Result<ShardOhlcv> {
        self.reduce(query, price, volume, None)
    }

    /// Reduce a fixed-width query under shared admission. Each active file
    /// contributes a partial state. Pagination instead folds the ordered
    /// stream directly, without retaining its output rows.
    ///
    /// # Errors
    /// As for [`Self::ohlcv`] and [`Self::read_bounded`].
    pub fn ohlcv_bounded(
        &self,
        query: &ShardQuery,
        price: FieldId,
        volume: FieldId,
        work: &ShardWork<'_>,
    ) -> Result<ShardOhlcv> {
        self.check_fixed()?;
        self.reduce(query, price, volume, Some(work))
    }

    fn reduce(
        &self,
        query: &ShardQuery,
        price: FieldId,
        volume: FieldId,
        work: Option<&ShardWork<'_>>,
    ) -> Result<ShardOhlcv> {
        let schema = &self.slots[0].1.definition.schema;
        let (price, _) = column(schema, price)?;
        let (volume, scale) = column(schema, volume)?;
        let sum = Measure::new(Metric::Sum, scale)?;
        if query.offset != 0 || query.limit.is_some() {
            let mut total = Totals::new(sum);
            if let Some(work) = work {
                let stats = self.ordered(
                    query,
                    work,
                    Output::Bar(&mut |rank, row| total.add(rank, &row[price], &row[volume])),
                )?;
                return total.finish(stats, None);
            }
            let selected = self.read(query)?;
            for (rank, row) in selected.rows.iter().enumerate() {
                if rank.is_multiple_of(super::CHECK_INTERVAL) {
                    query.check()?;
                }
                total.add(rank, &row[price], &row[volume])?;
            }
            query.check()?;
            return total.finish(selected.stats, None);
        }
        self.with_sources(query, work.is_some(), |sources, stats| {
            // Charge partials, return slots and the coordinator's sum, including
            // their fixed-size state payloads, until the final fold completes.
            let _reservation = work
                .map(|work| {
                    work.reserve(
                        query,
                        sources,
                        stats.workers,
                        (stats.opened + 1) * (2 * size_of::<Totals<Position>>() + 512),
                    )
                })
                .transpose()?;
            let partials = Self::collect_files(query, sources, |source| {
                let mut partial = Totals::<Position>::new(sum);
                source.visit(query, |position, row| {
                    partial.add(position, &row.cell(price)?, &row.cell(volume)?)
                })?;
                Ok(partial)
            })?;
            let mut total = Totals::new(sum);
            let count = partials.len();
            for partial in partials {
                query.check()?;
                total.merge(partial)?;
            }
            query.check()?;
            total.finish(stats, Some(count))
        })
    }
}
