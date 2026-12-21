use super::plan::{charge, input_bytes};
use super::{Error, JoinedRow, Keys, Limits, Output, Result};

/// Binary operators on rows projected to the same canonical representation.
/// Set operations are distinct and compare nulls as equal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamOp {
    /// Append the second stream, preserving source order and duplicates.
    Concat,
    /// Merge verified ascending inputs (nulls first), taking left ties first.
    MergeSorted,
    Union,
    Intersect,
    Except,
}

/// Emit exactly one original position per row. Set operators use the first
/// representative, preferring left rows, in ascending encoded key order.
///
/// # Errors
/// Returns an error for an unordered merge, insufficient memory,
/// cancellation or a failed callback.
pub fn combine(
    left: Keys<'_>,
    right: Keys<'_>,
    operation: StreamOp,
    limits: Limits<'_>,
    emit: impl FnMut(JoinedRow) -> Result<()>,
) -> Result<usize> {
    let bytes = input_bytes(left, right, limits)?;
    let mut output = Output::new(limits, emit);
    let total = left.len() + right.len();
    let row = |i| JoinedRow {
        left: (i < left.len()).then_some(i),
        right: i.checked_sub(left.len()),
    };
    match operation {
        StreamOp::Concat => {
            for i in 0..total.min(limits.max_rows) {
                output.push(row(i))?;
            }
        }
        StreamOp::MergeSorted => {
            if !left.is_sorted() || !right.is_sorted() {
                return Err(Error::ContractMismatch);
            }
            let (mut i, mut j) = (0, 0);
            while !output.full() && (i < left.len() || j < right.len()) {
                if j == right.len() || (i < left.len() && left[i] <= right[j]) {
                    output.push(row(i))?;
                    i += 1;
                } else {
                    output.push(row(left.len() + j))?;
                    j += 1;
                }
            }
        }
        StreamOp::Union | StreamOp::Intersect | StreamOp::Except => {
            limits.reserve(charge(bytes, total * size_of::<usize>())?)?;
            let key = |i| {
                if i < left.len() {
                    left[i]
                } else {
                    right[i - left.len()]
                }
            };
            let mut order: Vec<_> = (0..total).collect();
            order.sort_unstable_by_key(|&i| (key(i), i));
            let mut start = 0;
            while !output.full() && start < total {
                let first = order[start];
                let mut end = start + 1;
                limits.check()?;
                while end < total && key(first) == key(order[end]) {
                    limits.check()?;
                    end += 1;
                }
                let in_left = first < left.len();
                let in_right = order[end - 1] >= left.len();
                if operation == StreamOp::Union
                    || (in_left && (in_right == (operation == StreamOp::Intersect)))
                {
                    output.push(row(first))?;
                }
                start = end;
            }
        }
    }
    Ok(output.rows)
}
