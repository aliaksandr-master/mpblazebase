//! Ordered pages from independently pinned append-only files.
use super::{Error, Position, Result, Row, ShardQuery, ShardReadStats, ShardedTable};
use std::{
    cmp::Reverse,
    collections::{BinaryHeap, binary_heap::PeekMut},
};

#[cfg(test)]
#[path = "merge.tests.rs"]
mod tests;

/// One complete page and the work performed to produce it.
#[derive(Debug)]
pub struct ShardRows {
    /// Full records in query order, including repeated keys.
    pub rows: Vec<Row>,
    /// File selection, scan and merge counts before global pagination.
    pub stats: ShardReadStats,
}

type Run = Vec<(Position, Row)>;

impl ShardedTable {
    /// Read matching rows in timestamp order across the requested UTC days.
    /// Equal timestamps always use ascending shard and physical row order.
    /// The offset and limit apply once, across all files. Each file has its
    /// own snapshot. There is no cross-file snapshot.
    ///
    /// # Errors
    /// Invalid queries, budget excess, cancellation and selected-file errors
    /// fail the whole request, including queries with a zero limit.
    pub fn read(&self, query: &ShardQuery) -> Result<ShardRows> {
        let end = match query.limit {
            None => usize::MAX,
            Some(0) => 0,
            Some(limit) => query.offset.saturating_add(limit),
        };
        let (mut runs, mut stats) = self.sorted_runs(query, end)?;
        stats.merge_rows = runs.iter().map(Vec::len).sum();
        let count = stats.merge_rows.min(end).saturating_sub(query.offset);
        let mut rows = Vec::with_capacity(count);
        merge(&mut runs, query, end, |row| rows.push(row))?;
        Ok(ShardRows { rows, stats })
    }

    fn sorted_runs(&self, query: &ShardQuery, end: usize) -> Result<(Vec<Run>, ShardReadStats)> {
        self.map_files(query, |source| {
            let mut run = Run::new();
            source.visit(query, |position, row| {
                if end != 0 {
                    run.push((position, row.owned()?));
                }
                Ok(())
            })?;
            query.check()?;
            // A file's (end + 1)th row cannot contribute to this page.
            if run.len() > end {
                run.select_nth_unstable_by_key(end, |entry| entry.0);
                run.truncate(end);
            }
            // Store the earliest row last so each heap step moves it out.
            run.sort_unstable_by_key(|entry| Reverse(entry.0));
            Ok(run)
        })
    }
}

fn merge(
    runs: &mut [Run],
    query: &ShardQuery,
    end: usize,
    mut emit: impl FnMut(Row),
) -> Result<()> {
    let mut heads = BinaryHeap::with_capacity(runs.len());
    for (index, run) in runs.iter().enumerate() {
        if let Some((position, _)) = run.last() {
            heads.push(Reverse((*position, index)));
        }
    }
    for rank in 0..end {
        let Some(mut head) = heads.peek_mut() else {
            break;
        };
        if rank.is_multiple_of(super::CHECK_INTERVAL) {
            query.check()?;
        }
        let Reverse((_, index)) = *head;
        let run = &mut runs[index];
        let (_, row) = run.pop().ok_or(Error::Corrupt)?;
        if rank >= query.offset {
            emit(row);
        }
        if let Some((position, _)) = run.last() {
            *head = Reverse((*position, index));
        } else {
            PeekMut::pop(head);
        }
    }
    query.check()
}
