//! Validate input outside the writer lock. Only the boundary depends on
//! concurrent publications, so check it against the root we will extend.
use super::{
    Cell, Header, Row, State, checked_prefix,
    data::{self, ColumnPlan, FrameBatch},
};
use crate::{
    Error, Result,
    accelerators::{ColumnarBatch, IngestOrder},
    schema::Record,
};
use std::cmp::Ordering;

pub(super) enum Submission {
    General,
    Presorted,
    OrderedAppend { first: Row, last: Row },
}

impl Submission {
    pub(super) fn validate(
        schema: &Record,
        plan: &ColumnPlan<'_>,
        order: IngestOrder,
    ) -> Result<Self> {
        if order == IngestOrder::General {
            return Ok(Self::General);
        }
        if schema.sort_key.is_empty() {
            return Err(Error::Unsupported);
        }
        let keys = data::sort_indices(schema);
        let mut last = Vec::with_capacity(keys.len());
        for batch in &plan.fragments {
            FrameBatch::verify_order(batch, &keys, &mut last)?;
        }
        if order == IngestOrder::Presorted {
            return Ok(Self::Presorted);
        }
        let mut first = Vec::with_capacity(keys.len());
        read_key(&plan.fragments[0], &keys, 0, &mut first)?;
        Ok(Self::OrderedAppend { first, last })
    }

    // The returned maximum becomes valid only on successful publication.
    // General and presorted input may overlap an earlier, higher run.
    pub(super) fn check_boundary(
        self,
        header: &Header,
        state: &mut State,
    ) -> Result<(IngestOrder, Option<Row>)> {
        match self {
            Self::General => Ok((IngestOrder::General, None)),
            Self::Presorted => Ok((IngestOrder::Presorted, None)),
            Self::OrderedAppend { first, last } => {
                if state.usage.rows > 0 && state.maximum.is_none() {
                    state.maximum = Some(recover_maximum(header, state)?);
                }
                if let Some(maximum) = &state.maximum
                    && !compare_keys(maximum, &first).is_lt()
                {
                    return Err(Error::ContractMismatch);
                }
                Ok((IngestOrder::OrderedAppend, Some(last)))
            }
        }
    }
}

pub(super) fn compare_keys(left: &[Cell], right: &[Cell]) -> Ordering {
    left.iter()
        .zip(right)
        .map(|(a, b)| data::compare(a, b))
        .find(|ord| !ord.is_eq())
        .unwrap_or(Ordering::Equal)
}

fn read_key(batch: &ColumnarBatch<'_>, keys: &[usize], row: usize, out: &mut Row) -> Result<()> {
    out.clear();
    for &index in keys {
        let column = &batch.columns[index];
        out.push(
            if column.validity.is_none_or(|mask| data::present(mask, row)) {
                data::cell(&column.values, row)?
            } else {
                Cell::Null
            },
        );
    }
    Ok(())
}

// Use bounded frame storage and retain just two keys. Do not populate the
// cache until the entire committed prefix, including its counters, checks out.
fn recover_maximum(header: &Header, state: &State) -> Result<Row> {
    let keys = data::sort_indices(&header.schema);
    let mut maximum = Vec::with_capacity(keys.len());
    let mut current = Vec::with_capacity(keys.len());
    let mut frame = FrameBatch::default();
    checked_prefix(&state.disk, header, |payload| {
        let flat = super::grouped::flat(&header.schema, payload)?;
        let rows = frame.load(&header.schema, &flat)?;
        while !frame.exhausted() {
            let batch = frame.batch(&flat)?.data;
            for row in 0..batch.rows {
                read_key(&batch, &keys, row, &mut current)?;
                if maximum.is_empty() || compare_keys(&current, &maximum).is_gt() {
                    std::mem::swap(&mut current, &mut maximum);
                }
            }
        }
        Ok(rows)
    })?;
    Ok(maximum)
}

#[cfg(test)]
#[path = "ordered.tests.rs"]
mod tests;
