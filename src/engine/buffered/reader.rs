use super::Buffered;
use crate::{
    Error, Key, Result,
    accelerators::{ColumnarReader, IndexedReader, LookupResult, MultiGet, ScanHint, ScanIndexes},
    concurrency::Snapshots,
    engine::{Cursor, Guard, Partition, Row, Rows},
    query::{AsyncReader, AsyncRows, OpenPartition, Query, Reader, Versioned},
};
use futures_channel::oneshot;
use std::{
    future::Future,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
    thread,
};

impl OpenPartition for Buffered {}

impl Snapshots for Buffered {
    type Guard<'a> = Guard<'a>;

    fn snapshot(&self) -> Result<Guard<'_>> {
        self.file.snapshot()
    }
}

impl Reader for Buffered {
    type Row = Row;
    type Rows<'a> = Rows;

    fn get(&self, guard: &Guard<'_>, key: &Key) -> Result<Option<Versioned<Row>>> {
        self.file.get(guard, key)
    }

    fn read<'a>(&'a self, guard: &'a Guard<'a>, query: &Query) -> Result<Rows> {
        self.file.read(guard, query)
    }
}

impl ColumnarReader for Buffered {
    type Cursor<'a> = Cursor<'a>;
    fn scan_batches<'a>(
        &'a self,
        guard: &'a Guard<'a>,
        query: &Query,
        hints: &[ScanHint],
    ) -> Result<Cursor<'a>> {
        self.file.scan_batches(guard, query, hints)
    }
}

impl IndexedReader for Buffered {
    fn indexes(&self, guard: &Guard<'_>) -> Result<ScanIndexes> {
        self.file.indexes(guard)
    }
}

impl MultiGet for Buffered {
    fn multi_get(&self, guard: &Guard<'_>, keys: &[Key]) -> Result<Vec<LookupResult<Row>>> {
        self.file.multi_get(guard, keys)
    }
}

struct Slot(Arc<AtomicBool>);

impl Drop for Slot {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

impl Buffered {
    // At most one blocking read per handle. A dropped receiver never blocks
    // publication or starts a second worker while the first is still reading.
    fn dispatch<T: Send + 'static>(
        &self,
        guard: &Guard<'_>,
        read: impl FnOnce(&Partition, &Guard<'_>) -> Result<T> + Send + 'static,
    ) -> Result<oneshot::Receiver<Result<T>>> {
        self.reading
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .map_err(|_| Error::Backpressure)?;
        let slot = Slot(Arc::clone(&self.reading));
        let file = Arc::clone(&self.file);
        let pin = guard.for_worker();
        let (send, receive) = oneshot::channel();
        thread::Builder::new()
            .name("mpblaze-read".into())
            .spawn(move || {
                let result = read(&file, &pin(&file));
                drop(file);
                drop(slot);
                let _ = send.send(result);
            })?;
        Ok(receive)
    }
}

/// A strict snapshot scan with filesystem work delegated to the read worker.
pub enum Scan {
    Waiting(oneshot::Receiver<Result<Rows>>),
    Ready(Rows),
    Finished,
}

impl AsyncRows for Scan {
    type Row = Row;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Row>>> {
        loop {
            match &mut *self {
                Self::Waiting(rx) => {
                    let result = std::task::ready!(Pin::new(rx).poll(cx));
                    match result.unwrap_or(Err(Error::UnknownOutcome)) {
                        Ok(rows) => *self = Self::Ready(rows),
                        Err(error) => {
                            *self = Self::Finished;
                            return Poll::Ready(Some(Err(error)));
                        }
                    }
                }
                Self::Ready(rows) => return Poll::Ready(rows.next()),
                Self::Finished => return Poll::Ready(None),
            }
        }
    }
}

type Lookup = Result<Option<Versioned<Row>>>;

impl AsyncReader for Buffered {
    type Row = Row;
    type Lookup<'a> = Pin<Box<dyn Future<Output = Lookup> + Send + 'a>>;
    type Rows<'a> = Scan;

    fn get<'a>(&'a self, guard: &'a Guard<'a>, key: &'a Key) -> Self::Lookup<'a> {
        let request = self.file.check_guard(guard).and_then(|()| {
            let key = key.clone();
            self.dispatch(guard, move |file, snapshot| file.get(snapshot, &key))
        });
        Box::pin(async move { request?.await.unwrap_or(Err(Error::UnknownOutcome)) })
    }

    fn read<'a>(&'a self, guard: &'a Guard<'a>, query: &Query) -> Result<Scan> {
        self.file.validate_query(guard, query)?;
        let query = query.clone();
        self.dispatch(guard, move |file, snapshot| file.read(snapshot, &query))
            .map(Scan::Waiting)
    }
}

#[cfg(test)]
#[path = "reader.tests.rs"]
mod tests;
