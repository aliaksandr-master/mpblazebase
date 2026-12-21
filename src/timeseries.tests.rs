use super::*;
use tempfile::tempdir;

fn point(id: u64, event_ns: i64, sequence: u64, price_ticks: i64, volume: u64) -> Tick {
    Tick {
        instrument_id: id,
        event_ns,
        sequence,
        price_ticks,
        volume,
    }
}

#[test]
fn tuple_order_and_age_span_the_integer_domain() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("all");
    let mut series = Series::open(&path)?;
    let first = point(0, i64::MIN, 0, i64::MIN, u64::MAX);
    let before = point(u64::MAX, -1, u64::MAX, -1, 0);
    let epoch = point(u64::MAX, 0, 0, 0, 1);
    let tie = point(u64::MAX, 0, 1, 1, 2);
    let last = point(u64::MAX, i64::MAX, u64::MAX, i64::MAX, u64::MAX);
    assert_eq!(series.upsert_batch(&[last, tie, epoch, first, before])?, 1);
    drop(series);
    let series = Series::open(&path)?;
    assert_eq!(series.store().len(), 5);
    assert!(series.iter().eq([first, before, epoch, tie, last]));
    assert!(series.instrument(0).eq([first]));
    assert!(
        series
            .instrument(u64::MAX)
            .rev()
            .eq([last, tie, epoch, before])
    );
    assert!(series.range(u64::MAX, -1, 0).eq([before]));
    assert!(series.range(u64::MAX, 0, i64::MAX).eq([epoch, tie]));
    assert!(series.range(0, 0, -1).next().is_none());
    assert_eq!(series.asof(0, i64::MAX, Some(u64::MAX)), Some(first));
    assert_eq!(series.asof(0, i64::MAX, Some(u64::MAX - 1)), None);
    assert_eq!(series.asof(u64::MAX, i64::MAX, Some(0)), Some(last));
    assert_eq!(series.asof(u64::MAX, 0, None), Some(tie));
    assert_eq!(series.asof(u64::MAX, -2, None), None);
    assert_eq!(series.asof(1, i64::MAX, None), None);
    Ok(())
}

#[test]
fn a_bad_batch_cannot_change_a_bound_shard() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("previous");
    assert!(matches!(
        Series::open_day(&path, i64::MIN),
        Err(Error::ContractMismatch)
    ));
    assert!(!path.exists());
    let mut series = Series::open_day(&path, -1)?;
    let valid = point(1, -DAY_NS, 1, 8, 2);
    let other = point(1, 0, 0, 9, 3);
    assert!(matches!(
        series.upsert_batch(&[valid, other]),
        Err(Error::ContractMismatch)
    ));
    assert!(matches!(
        series.upsert_batch(&[]),
        Err(Error::ContractMismatch)
    ));
    assert!(matches!(
        series.upsert_batch(&[valid, valid]),
        Err(Error::Conflict)
    ));
    assert!(matches!(
        series.upsert_batch(&vec![valid; MAX_BATCH + 1]),
        Err(Error::Backpressure)
    ));
    assert_eq!(series.revision(), 0);
    assert_eq!(series.instrument(1).count(), 0);
    series.upsert_batch(&[valid])?;
    drop(series);
    assert!(Series::open_day(&path, 0).is_err());
    assert!(Series::open(&path).is_err());
    assert!(Store::open(&path).is_err());
    assert!(Series::open_day(&path, -1)?.instrument(1).eq([valid]));
    Ok(())
}

#[test]
fn malformed_records_never_reach_a_cursor() -> Result<()> {
    let dir = tempdir()?;
    let mut descriptor = PROFILE.to_vec();
    descriptor.extend_from_slice(&0_i64.to_be_bytes());
    let (key, value) = point(1, -1, 0, 1, 1).encode();
    for (name, k, v) in [
        ("key", &key[..23], &value[..]),
        ("value", &key[..], &value[..15]),
        ("wrong-day", &key[..], &value[..]),
    ] {
        let path = dir.path().join(name);
        Store::open_bound(&path, &descriptor)?.put(k, v)?;
        assert!(matches!(Series::open_day(&path, 0), Err(Error::Corrupt)));
    }
    Ok(())
}

#[test]
fn midnight_merge_rolls_up_the_visible_order_after_correction_and_expiry() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("today-a");
    let mut yesterday = Series::open_day(dir.path().join("yesterday"), -1)?;
    let mut a = Series::open_day(&path, 0)?;
    let mut b = Series::open_day(dir.path().join("today-b"), 0)?;
    let prior = point(7, -1, 8, 30, 2);
    let first = point(7, 0, 2, 6, u64::MAX);
    let second = point(7, 0, 3, 10, 4);
    let third = point(7, 1, 0, -2, 1);
    let last = point(7, 2, 0, 4, 3);
    let other = point(8, 0, 2, 4, 5);
    yesterday.upsert_batch(&[prior])?;
    a.upsert_batch(&[last, other, third, first])?;
    b.upsert_batch(&[second])?;
    let files = [&b, &yesterday, &a];
    let all = SeriesSet(&files);
    let raw = all.range(7, -4, 3).collect::<Result<Vec<_>>>()?;
    assert_eq!(raw, [prior, first, second, third, last]);
    let bars = all
        .windows(7, -4, 4, 5, Gaps::Skip)?
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(
        bars,
        [
            Window {
                start_ns: -4,
                end_ns: 0,
                candle: Some(Candle::new(prior))
            },
            Window {
                start_ns: 0,
                end_ns: 4,
                candle: Some(Candle {
                    open: 6,
                    high: 10,
                    low: -2,
                    close: 4,
                    volume: u128::from(u64::MAX) + 8,
                    count: 4,
                })
            },
        ]
    );
    assert_eq!(all.asof(7, 0, Some(0))?, Some(second));
    let fixed = point(7, 1, 0, 13, 9);
    a.upsert_batch(&[fixed])?;
    assert!(a.delete(7, 2, 0)?);
    assert!(!a.delete(7, 2, 0)?);
    assert_eq!(a.expire_before(7, 1, NonZeroUsize::MIN)?, 1);
    assert_eq!(a.expire_before(7, 1, NonZeroUsize::MAX)?, 0);
    assert_eq!(a.revision(), 4);
    a.compact()?;
    drop(a);
    let reopened = Series::open_day(&path, 0)?;
    assert_eq!(reopened.revision(), 4);
    assert!(reopened.instrument(8).eq([other]));
    let files = [&reopened, &b, &yesterday];
    let all = SeriesSet(&files);
    assert_eq!(
        all.range(7, 0, 5).collect::<Result<Vec<_>>>()?,
        [second, fixed]
    );
    let bars = all
        .windows(7, 0, 5, 5, Gaps::Emit)?
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(
        bars,
        [Window {
            start_ns: 0,
            end_ns: 5,
            candle: Some(Candle {
                open: 10,
                high: 13,
                low: 10,
                close: 13,
                volume: 13,
                count: 2,
            })
        }]
    );
    Ok(())
}

#[test]
fn asof_join_matches_serial_reference_in_left_order() -> Result<()> {
    let dir = tempdir()?;
    let mut a = Series::open(dir.path().join("a"))?;
    let mut b = Series::open(dir.path().join("b"))?;
    let right = [
        point(1, 0, 4, 10, 2),
        point(2, 8, 1, 20, 1),
        point(1, -2, 9, 30, 0),
        point(1, 0, 1, 40, 4),
    ];
    a.upsert_batch(&right[..2])?;
    b.upsert_batch(&right[2..])?;
    let left = [
        point(1, 1, 0, 0, 0),
        point(1, -3, 0, 0, 0),
        point(2, 8, 0, 0, 0),
        point(1, 1, 0, 0, 0),
        point(1, 0, 0, 0, 0),
        point(3, 5, 0, 0, 0),
    ];
    for limit in [None, Some(0), Some(1)] {
        let expected = left.map(|l| {
            let winner = right
                .iter()
                .copied()
                .filter(|r| {
                    l.instrument_id == r.instrument_id
                        && l.event_ns >= r.event_ns
                        && limit.is_none_or(|ns| l.event_ns.abs_diff(r.event_ns) <= ns)
                })
                .max_by_key(|r| (r.event_ns, r.sequence));
            (l, winner)
        });
        for files in [[&a, &b], [&b, &a]] {
            let joined = SeriesSet(&files)
                .asof_join(left, limit)
                .collect::<Result<Vec<_>>>()?;
            assert_eq!(joined, expected);
        }
    }
    Ok(())
}

#[test]
fn ambiguity_is_an_error_and_never_chooses_by_price() -> Result<()> {
    let dir = tempdir()?;
    let mut a = Series::open(dir.path().join("a"))?;
    let mut b = Series::open(dir.path().join("b"))?;
    let mut c = Series::open(dir.path().join("c"))?;
    let old = point(1, 0, 2, 10, 2);
    let new = point(1, 0, 3, 15, 8);
    a.upsert_batch(&[old])?;
    b.upsert_batch(&[Tick {
        price_ticks: 12,
        ..old
    }])?;
    c.upsert_batch(&[new])?;
    assert_eq!(SeriesSet(&[&a, &b, &c]).asof(1, 0, None)?, Some(new));
    let files = [&a, &b];
    let set = SeriesSet(&files);
    assert!(matches!(set.asof(1, 0, None), Err(Error::Conflict)));
    let unmatched = point(2, 0, 0, 0, 0);
    let mut joined = set.asof_join([old, unmatched], None);
    assert!(matches!(joined.next(), Some(Err(Error::Conflict))));
    assert_eq!(joined.next().transpose()?, Some((unmatched, None)));
    assert!(joined.next().is_none());
    let mut rows = set.range(1, -1, 1);
    assert!(matches!(rows.next(), Some(Err(Error::Conflict))));
    assert!(rows.next().is_none());
    let mut windows = set.windows(1, 0, 5, 1, Gaps::Skip)?;
    assert!(matches!(windows.next(), Some(Err(Error::Conflict))));
    assert!(windows.next().is_none());
    Ok(())
}

#[test]
fn failed_checkpoint_blocks_deletes_until_reconciliation() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("series");
    let moved = dir.path().join("moved");
    let mut series = Series::open(&path)?;
    let tick = point(4, -1, 3, 10, 5);
    series.upsert_batch(&[tick])?;
    std::fs::rename(&path, &moved)?;
    assert!(series.compact().is_err());
    std::fs::rename(&moved, &path)?;
    assert!(matches!(
        series.delete(4, -1, 3),
        Err(Error::UnknownOutcome)
    ));
    assert!(matches!(
        series.expire_before(4, 0, NonZeroUsize::MAX),
        Err(Error::UnknownOutcome)
    ));
    assert_eq!(series.revision(), 1);
    assert!(series.iter().eq([tick]));
    drop(series);
    let mut recovered = Series::open(&path)?;
    assert!(recovered.iter().eq([tick]));
    assert!(recovered.delete(4, -1, 3)?);
    assert_eq!(recovered.revision(), 2);
    Ok(())
}

#[test]
fn dense_and_sparse_windows_clip_at_both_ends() -> Result<()> {
    let dir = tempdir()?;
    let mut series = Series::open(dir.path().join("sparse"))?;
    let first = point(5, i64::MIN, 1, -1, 1);
    let last = point(5, i64::MAX - 1, 1, 1, 1);
    let center = point(5, -1, 2, 0, 0);
    series.upsert_batch(&[last, center, first])?;
    let files = [&series];
    let set = SeriesSet(&files);
    assert!(set.windows(5, 0, 5, 0, Gaps::Skip).is_err());
    let dense = set
        .windows(5, -3, 3, 2, Gaps::Emit)?
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(
        dense,
        [
            Window {
                start_ns: -3,
                end_ns: -2,
                candle: None
            },
            Window {
                start_ns: -2,
                end_ns: 0,
                candle: Some(Candle::new(center))
            },
            Window {
                start_ns: 0,
                end_ns: 2,
                candle: None
            },
            Window {
                start_ns: 2,
                end_ns: 3,
                candle: None
            },
        ]
    );
    let sparse = set
        .windows(5, i64::MIN, i64::MAX, 3, Gaps::Skip)?
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(
        sparse,
        [
            Window {
                start_ns: i64::MIN,
                end_ns: i64::MIN + 2,
                candle: Some(Candle::new(first))
            },
            Window {
                start_ns: -3,
                end_ns: 0,
                candle: Some(Candle::new(center))
            },
            Window {
                start_ns: i64::MAX - 1,
                end_ns: i64::MAX,
                candle: Some(Candle::new(last))
            },
        ]
    );
    assert_eq!(
        SeriesSet(&[])
            .windows(5, 0, i64::MAX, 1, Gaps::Emit)?
            .take(3)
            .count(),
        3
    );
    assert_eq!(set.windows(5, 0, 1, 1, Gaps::Skip)?.count(), 0);
    Ok(())
}

#[test]
fn merged_windows_match_a_serial_scan_through_late_writes_and_bounded_expiry() -> Result<()> {
    let dir = tempdir()?;
    let mut shards = [
        Series::open(dir.path().join("first"))?,
        Series::open(dir.path().join("second"))?,
        Series::open(dir.path().join("third"))?,
    ];
    let mut raw = Vec::new();
    for (slot, series) in (0..3_u64).zip(&mut shards) {
        let rows: Vec<_> = (-25_i64..25)
            .rev()
            .map(|t| point(4, t * 7, slot, t * t - 10, t.unsigned_abs()))
            .collect();
        series.upsert_batch(&rows)?;
        raw.extend(rows);
    }
    let correction = point(4, 7, 1, -999, u64::MAX);
    for stage in 0..3 {
        if stage == 1 {
            shards[1].upsert_batch(&[correction])?;
            raw.retain(|t| !(t.event_ns == 7 && t.sequence == 1));
            raw.push(correction);
        }
        if stage == 2 {
            for series in &mut shards {
                assert_eq!(series.expire_before(4, 0, NonZeroUsize::MIN)?, 1);
                assert_eq!(series.expire_before(4, 0, NonZeroUsize::MAX)?, 24);
            }
            raw.retain(|t| t.event_ns >= 0);
        }
        raw.sort_unstable_by_key(|t| (t.event_ns, t.sequence));
        let files = [&shards[2], &shards[0], &shards[1]];
        let set = SeriesSet(&files);
        for width in [1, 3, 7, 18, DAY_NS, i64::MAX] {
            let dense = set
                .windows(4, -93, 141, width, Gaps::Emit)?
                .collect::<Result<Vec<_>>>()?;
            let sparse = set
                .windows(4, -93, 141, width, Gaps::Skip)?
                .collect::<Result<Vec<_>>>()?;
            assert!(
                sparse
                    .iter()
                    .eq(dense.iter().filter(|w| w.candle.is_some()))
            );
            let mut cursor = -93;
            for window in dense {
                assert_eq!(window.start_ns, cursor);
                assert!(window.start_ns < window.end_ns);
                assert_eq!(
                    cursor.div_euclid(width),
                    (window.end_ns - 1).div_euclid(width)
                );
                let rows: Vec<_> = raw
                    .iter()
                    .filter(|t| (cursor..window.end_ns).contains(&t.event_ns))
                    .collect();
                cursor = window.end_ns;
                let Some(bar) = window.candle else {
                    assert_eq!(rows, Vec::<&Tick>::new());
                    continue;
                };
                assert_eq!(Some(bar.open), rows.first().map(|t| t.price_ticks));
                assert_eq!(Some(bar.close), rows.last().map(|t| t.price_ticks));
                assert_eq!(Some(bar.low), rows.iter().map(|t| t.price_ticks).min());
                assert_eq!(Some(bar.high), rows.iter().map(|t| t.price_ticks).max());
                assert_eq!(
                    bar.volume,
                    rows.iter().map(|t| u128::from(t.volume)).sum::<u128>()
                );
                assert_eq!(bar.count, rows.len() as u64);
            }
            assert_eq!(cursor, 141);
        }
    }
    Ok(())
}
