use super::*;
use crate::engine::{QueueOptions, tests::trades};
use std::task::Waker;

#[test]
fn cancellation_does_not_release_a_running_worker() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let owner = Buffered::create(
        &dir.path().join("read"),
        &trades::options(),
        QueueOptions::default(),
    )?;
    let guard = owner.snapshot()?;
    let lock = owner.file.state()?;
    let query = Query::all(owner.schema());
    let mut rows = AsyncReader::read(&owner, &guard, &query)?;
    let mut cx = Context::from_waker(Waker::noop());
    assert!(Pin::new(&mut rows).poll_next(&mut cx).is_pending());
    drop(rows);
    assert!(matches!(
        AsyncReader::read(&owner, &guard, &query),
        Err(Error::Backpressure)
    ));
    drop(lock);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while owner.reading.load(Ordering::Acquire) {
        assert!(std::time::Instant::now() < deadline);
        thread::yield_now();
    }
    Ok(())
}
