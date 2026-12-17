use crate::common::trade;
use mpblaze_base::{
    engine::{QueueOptions, Row},
    write::{Batch, Durability, Ordering},
};
use std::{
    future::Future,
    pin::pin,
    sync::Arc,
    task::{Context, Poll, Wake, Waker},
    thread,
    time::{Duration, Instant},
};

pub(super) const WINDOW: Duration = Duration::from_secs(60);

pub(super) fn config() -> QueueOptions {
    QueueOptions {
        retention: Some(WINDOW),
        max_delay: WINDOW,
        reorder: true,
        ..QueueOptions::default()
    }
}

pub(super) fn batch(id: u8, durability: Durability) -> Batch<Row> {
    Batch {
        retry_id: Some([id; 16]),
        ordering: Ordering::Unordered,
        operations: vec![trade(id.into(), 99)],
        durability,
    }
}

struct Notify(thread::Thread);
impl Wake for Notify {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

pub(super) fn wait<T>(future: impl Future<Output = T>) -> T {
    let waker = Waker::from(Arc::new(Notify(thread::current())));
    let mut cx = Context::from_waker(&waker);
    let mut pending = pin!(future);
    let start = Instant::now();
    loop {
        if let Poll::Ready(value) = pending.as_mut().poll(&mut cx) {
            return value;
        }
        let remaining = Duration::from_secs(10).saturating_sub(start.elapsed());
        assert!(!remaining.is_zero(), "missing wakeup");
        thread::park_timeout(remaining);
    }
}
