use super::*;
use std::time::{Duration, Instant};

const TIMEOUT: Duration = Duration::from_secs(5);

fn jobs(count: usize, bytes: usize) -> Vec<Job> {
    (0..count)
        .map(|index| Job {
            bytes,
            sequential: index != 0,
        })
        .collect()
}

fn wait_until(ready: impl Fn() -> bool) {
    let started = Instant::now();
    while !ready() {
        assert!(started.elapsed() < TIMEOUT);
        thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn empty_and_invalid_plans_start_no_work() -> Result<()> {
    fn send_sync<T: Send + Sync>() {}
    send_sync::<Pipeline<std::cell::Cell<u8>>>();
    for (count, bytes, workers) in [(1, 0, 1), (0, 1, 0), (1, 1, 0)] {
        assert!(matches!(
            Pipeline::new(jobs(count, bytes), workers, 1, |_, _, _| Ok(())),
            Err(Error::ContractMismatch)
        ));
    }
    let pin = Arc::new(());
    let guard = pin.clone();
    let mut scan = Pipeline::new(Vec::new(), 8, 1, move |_, _, _| Ok(guard.clone()))?;
    assert_eq!(Arc::strong_count(&pin), 1);
    assert_eq!(scan.metrics().workers, 0);
    assert!(scan.next()?.is_none());
    assert!(!scan.metrics().cancelled);
    Ok(())
}

#[test]
fn a_stalled_consumer_holds_one_of_two_upcoming_pages() -> Result<()> {
    const PAGE: usize = 8192;
    let (sent, received) = mpsc::channel();
    let received = Mutex::new(received);
    let pin = Arc::new(());
    let guard = pin.clone();
    let mut scan = Pipeline::new(jobs(10, PAGE), usize::MAX, 12288, move |i, _, bytes| {
        assert!(Arc::strong_count(&guard) > 1);
        bytes.store(1024 + i, Ordering::Relaxed);
        if i == 0 {
            // The first task cannot complete until the second has read.
            received.lock().unwrap().recv_timeout(TIMEOUT).unwrap();
        } else if i == 1 {
            sent.send(()).unwrap();
        }
        Ok(i)
    })?;
    assert_eq!(scan.next()?, Some(0));
    assert_eq!(scan.metrics().workers, 8);
    assert_eq!(scan.metrics().prefetched_bytes, 1025);
    assert_eq!(scan.metrics().useful_bytes, 0);
    assert_eq!(scan.submitted, 2);
    for i in 1..10 {
        assert_eq!(scan.next()?, Some(i));
        assert_eq!(scan.submitted, (i + 2).min(10));
        assert_eq!(scan.metrics().peak_prefetch_bytes, PAGE);
    }
    assert_eq!(Arc::strong_count(&pin), 1);
    let metrics = scan.metrics();
    assert_eq!(metrics.completed, 10);
    assert_eq!(metrics.prefetch_requests, 9);
    assert!(metrics.prefetch_hits <= 9);
    assert_eq!(metrics.useful_bytes, 9 * 1024 + 45);
    assert_eq!(metrics.prefetched_bytes, metrics.useful_bytes);
    assert_eq!(metrics.wasted_bytes, 0);
    assert!(!metrics.cancelled);
    assert_eq!(scan.next()?, None);
    Ok(())
}

#[test]
fn no_speculation_when_a_page_exceeds_the_budget() -> Result<()> {
    for budget in [0, usize::MAX - 1, usize::MAX] {
        let mut scan = Pipeline::new(jobs(4, usize::MAX), 3, budget, |i, _, bytes| {
            bytes.store(usize::MAX, Ordering::Relaxed);
            Ok(i)
        })?;
        let speculative = budget == usize::MAX;
        assert_eq!(scan.submitted, 0);
        for i in 0..4 {
            assert_eq!(scan.next()?, Some(i));
            assert_eq!(scan.submitted, (i + 1 + usize::from(speculative)).min(4));
        }
        let metrics = scan.metrics();
        assert_eq!(
            metrics.peak_prefetch_bytes,
            if speculative { budget } else { 0 }
        );
        assert_eq!(metrics.useful_bytes, metrics.peak_prefetch_bytes);
        assert_eq!(metrics.prefetch_requests, if speculative { 3 } else { 0 });
    }
    Ok(())
}

#[test]
fn a_ready_response_counts_as_a_hit_and_a_seek_stops_lookahead() -> Result<()> {
    let mut plan = jobs(6, 8);
    plan[3].sequential = false;
    let mut scan = Pipeline::new(plan, 6, 48, |i, _, _| Ok(i))?;
    assert_eq!(scan.next()?, Some(0));
    assert_eq!(scan.next()?, Some(1));
    // Close this worker's input after submission. Once it finishes, the
    // response is definitely ready, independent of OS scheduling.
    scan.workers[2].request = None;
    wait_until(|| scan.workers[2].handle.is_finished());
    let hits = scan.metrics().prefetch_hits;
    assert_eq!(scan.next()?, Some(2));
    assert_eq!(scan.metrics().prefetch_hits, hits + 1);
    assert_eq!(scan.submitted, 3);
    assert_eq!(scan.window, 3);
    assert_eq!(scan.next()?, Some(3));
    assert_eq!(scan.window, 1);
    assert_eq!(scan.next()?, Some(4));
    assert_eq!(scan.next()?, Some(5));
    assert_eq!(scan.metrics().prefetch_requests, 4);
    Ok(())
}

#[test]
fn cancel_and_drop_wait_for_active_reads_and_release_pins() -> Result<()> {
    for explicit in [false, true] {
        let started = Arc::new(AtomicBool::new(false));
        let entered = started.clone();
        let pin = Arc::new(());
        let guard = pin.clone();
        let mut scan = Pipeline::new(jobs(8, 256), 2, 256, move |i, stop, bytes| {
            if i != 0 {
                bytes.store(111, Ordering::Relaxed);
                entered.store(true, Ordering::Release);
                wait_until(|| stop.load(Ordering::Acquire));
                bytes.fetch_add(7, Ordering::Relaxed);
            }
            Ok(guard.clone())
        })?;
        assert!(scan.next()?.is_some());
        wait_until(|| started.load(Ordering::Acquire));
        assert_eq!(scan.metrics().prefetched_bytes, 111);
        if explicit {
            scan.cancel();
            scan.cancel();
            assert_eq!(scan.next()?, None);
            let metrics = scan.metrics();
            assert!(metrics.cancelled);
            assert_eq!(metrics.completed, 1);
            assert_eq!(metrics.wasted_bytes, 118);
            assert_eq!(metrics.prefetched_bytes, 118);
            assert_eq!(metrics.useful_bytes, 0);
            assert_eq!(metrics.prefetch_requests, 0);
        } else {
            drop(scan);
        }
        assert_eq!(Arc::strong_count(&pin), 1);
    }
    Ok(())
}

#[test]
fn errors_and_panics_arrive_in_order_and_stop_the_scan() -> Result<()> {
    for panic in [false, true] {
        let pin = Arc::new(());
        let guard = pin.clone();
        let mut scan = Pipeline::new(jobs(8, 256), 2, 256, move |i, _, bytes| {
            if i == 1 {
                bytes.store(99, Ordering::Relaxed);
                assert!(!panic, "injected worker panic");
                return Err(Error::Corrupt);
            }
            Ok(guard.clone())
        })?;
        assert!(scan.next()?.is_some());
        let error = scan.next().unwrap_err();
        if panic {
            assert!(matches!(error, Error::UnknownOutcome));
        } else {
            assert!(matches!(error, Error::Corrupt));
        }
        assert_eq!(Arc::strong_count(&pin), 1);
        assert_eq!(scan.next()?, None);
        assert_eq!(scan.metrics().wasted_bytes, 99);
        assert_eq!(scan.metrics().completed, 1);
        assert!(scan.metrics().cancelled);
    }
    Ok(())
}

#[test]
fn one_worker_can_prefetch_after_delivering_a_job() -> Result<()> {
    let mut scan = Pipeline::new(jobs(4, 1), 1, 4, |i, _, _| Ok(i))?;
    for i in 0..4 {
        assert_eq!(scan.next()?, Some(i));
        assert_eq!(scan.submitted, (i + 2).min(4));
    }
    assert_eq!(scan.metrics().workers, 1);
    assert_eq!(scan.metrics().prefetch_requests, 3);
    assert_eq!(scan.metrics().peak_prefetch_bytes, 1);
    Ok(())
}
