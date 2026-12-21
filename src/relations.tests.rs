use super::*;
use std::io::ErrorKind;

const A: Option<&[u8]> = Some(b"a");
const B: Option<&[u8]> = Some(b"b");
const C: Option<&[u8]> = Some(b"c");
const ALGORITHMS: [JoinAlgorithm; 4] = [
    JoinAlgorithm::Nested,
    JoinAlgorithm::Hash,
    JoinAlgorithm::Sorted,
    JoinAlgorithm::Auto,
];

fn pair(left: usize, right: usize) -> JoinedRow {
    JoinedRow {
        left: Some(left),
        right: Some(right),
    }
}

fn l(row: usize) -> JoinedRow {
    JoinedRow {
        left: Some(row),
        right: None,
    }
}

fn r(row: usize) -> JoinedRow {
    JoinedRow {
        left: None,
        right: Some(row),
    }
}

fn oracle(left: Keys<'_>, right: Keys<'_>, kind: JoinKind) -> Vec<JoinedRow> {
    let matches = |a: Option<&[u8]>, b| kind == JoinKind::Cross || (a.is_some() && a == b);
    let mut rows = Vec::new();
    for (i, &a) in left.iter().enumerate() {
        let hits: Vec<_> = right
            .iter()
            .enumerate()
            .filter(|&(_, &b)| matches(a, b))
            .map(|(j, _)| pair(i, j))
            .collect();
        match kind {
            JoinKind::Anti | JoinKind::Left | JoinKind::Full if hits.is_empty() => rows.push(l(i)),
            JoinKind::Semi if !hits.is_empty() => rows.push(l(i)),
            JoinKind::Anti | JoinKind::Semi => {}
            _ => rows.extend(hits),
        }
    }
    if matches!(kind, JoinKind::Right | JoinKind::Full) {
        for (j, &b) in right.iter().enumerate() {
            if !left.iter().any(|&a| matches(a, b)) {
                rows.push(r(j));
            }
        }
    }
    rows
}

#[test]
fn plans_match_serial_pairs_in_both_directions() -> Result<()> {
    let inputs: &[Keys<'_>] = &[
        &[],
        &[None],
        &[None, A, A, B],
        &[B, A, A, None, A, C],
        &[Some(b""), Some(b"a\0"), None, B],
    ];
    for &left in inputs {
        for &right in inputs {
            for kind in [
                JoinKind::Inner,
                JoinKind::Left,
                JoinKind::Right,
                JoinKind::Full,
                JoinKind::Semi,
                JoinKind::Anti,
                JoinKind::Cross,
            ] {
                let expected = oracle(left, right, kind);
                for algorithm in ALGORITHMS {
                    if kind == JoinKind::Cross
                        && matches!(algorithm, JoinAlgorithm::Hash | JoinAlgorithm::Sorted)
                    {
                        continue;
                    }
                    for max_rows in [0, 1, 3, usize::MAX] {
                        let options = JoinOptions {
                            kind,
                            algorithm,
                            limits: Limits {
                                max_rows,
                                ..Limits::default()
                            },
                            ..JoinOptions::default()
                        };
                        let mut rows = Vec::new();
                        let stats = join(left, right, options, |row| {
                            rows.push(row);
                            Ok(())
                        })?;
                        assert_eq!(rows, expected[..expected.len().min(max_rows)]);
                        assert_eq!(rows.len(), stats.rows);
                        assert_eq!(stats.plan, explain_join(left, right, options)?);
                    }
                }
            }
        }
    }
    Ok(())
}

#[test]
fn uniqueness_is_checked_before_limit_even_without_a_match() -> Result<()> {
    use Cardinality::{ManyToOne, OneToMany, OneToOne};
    assert_eq!(OneToMany.reversed(), ManyToOne);
    assert_eq!(ManyToOne.reversed(), OneToMany);
    assert_eq!(OneToOne.reversed(), OneToOne);
    for cardinality in [OneToMany, OneToOne, ManyToOne] {
        let options = JoinOptions {
            cardinality,
            limits: Limits {
                max_rows: 0,
                ..Limits::default()
            },
            ..JoinOptions::default()
        };
        let check =
            |left: Keys<'_>, right: Keys<'_>| join(left, right, options, |_| Err(Error::Corrupt));
        assert_eq!(check(&[A, None, None], &[B, None, None])?.rows, 0);
        assert_eq!(
            matches!(check(&[B, A, B], &[C]), Err(Error::Conflict)),
            cardinality != ManyToOne
        );
        assert_eq!(
            matches!(check(&[C], &[B, A, B]), Err(Error::Conflict)),
            cardinality != OneToMany
        );
    }
    Ok(())
}

#[test]
fn on_controls_matching_and_where_only_controls_output() -> Result<()> {
    for algorithm in ALGORITHMS {
        let options = JoinOptions {
            kind: JoinKind::Full,
            algorithm,
            ..JoinOptions::default()
        };
        let mut rows = Vec::new();
        let stats = join_filtered(
            &[A, B, C],
            &[B, A, A],
            options,
            |i, j| Ok(i == 0 && j == 2),
            |row| Ok(row != pair(0, 2) && row != l(2)),
            |row| {
                rows.push(row);
                Ok(())
            },
        )?;
        assert_eq!(rows, [l(1), r(0), r(1)]);
        assert_eq!(stats.rows, 3);

        let mut limited = options;
        limited.limits.max_rows = 1;
        let stats = join_filtered(
            &[B],
            &[B, B],
            limited,
            |_, _| Ok(true),
            |row| Ok(row != pair(0, 0)),
            |row| {
                assert_eq!(row, pair(0, 1));
                Ok(())
            },
        )?;
        assert_eq!(stats.rows, 1);
    }
    Ok(())
}

#[test]
fn bridge_follows_both_keys_and_preserves_edge_order() -> Result<()> {
    let edges: Edges<'_> = &[
        (b"b", b"x"),
        (b"a", b"y"),
        (b"a", b"x"),
        (b"a", b"d"),
        (b"d", b"z"),
    ];
    let reversed: Vec<_> = edges.iter().map(|&(a, b)| (b, a)).collect();
    let left = &[A, B, C, None];
    let right: Keys<'_> = &[Some(b"x"), Some(b"y"), Some(b"z")];
    for algorithm in ALGORITHMS {
        let mut options = JoinOptions {
            kind: JoinKind::Full,
            cardinality: Cardinality::ManyToMany,
            algorithm,
            ..JoinOptions::default()
        };
        let mut rows = Vec::new();
        let stats = join_bridge(left, right, edges, options, |row| {
            rows.push(row);
            Ok(())
        })?;
        assert_eq!(rows, [pair(0, 1), pair(0, 0), pair(1, 0), l(2), l(3), r(2)]);
        assert_eq!(stats.rows, 6);
        rows.clear();
        join_bridge(right, left, &reversed, options, |row| {
            rows.push(row);
            Ok(())
        })?;
        assert_eq!(rows, [pair(0, 1), pair(0, 0), pair(1, 0), l(2), r(2), r(3)]);
        options.kind = JoinKind::Semi;
        rows.clear();
        join_bridge(left, right, edges, options, |row| {
            rows.push(row);
            Ok(())
        })?;
        assert_eq!(rows, [l(0), l(1)]);
        options.kind = JoinKind::Inner;
        options.limits.max_rows = 1;
        let stats = join_bridge(left, right, edges, options, |row| {
            assert_eq!(row, pair(0, 1));
            Ok(())
        })?;
        assert_eq!(stats.rows, 1);
        assert!(matches!(
            join_bridge(left, right, &[edges[0], edges[0]], options, |_| Ok(())),
            Err(Error::Conflict)
        ));
        assert!(matches!(
            join_bridge(&[A, A], right, edges, options, |_| Ok(())),
            Err(Error::Conflict)
        ));
        assert!(matches!(
            join(left, right, options, |_| Ok(())),
            Err(Error::ContractMismatch)
        ));
    }
    let options = JoinOptions::default();
    assert!(matches!(
        join_bridge(left, right, edges, options, |_| Ok(())),
        Err(Error::ContractMismatch)
    ));
    Ok(())
}

#[test]
fn planner_accounts_for_both_sides_and_chooses_a_fitting_index() -> Result<()> {
    let left = &[A, B, None];
    let right = &[B, B, A];
    let bytes = size_of_val(left) + size_of_val(right) + 5;
    let positions = right.len() * size_of::<usize>();
    let mut options = JoinOptions::default();
    for (scratch, algorithm) in [
        (positions * 2, JoinAlgorithm::Hash),
        (positions, JoinAlgorithm::Sorted),
        (0, JoinAlgorithm::Nested),
    ] {
        options.limits.memory_bytes = bytes + scratch;
        let stats = join(left, right, options, |_| Ok(()))?;
        assert_eq!(stats.plan.algorithm, algorithm);
        assert_eq!(stats.plan.memory_bytes, bytes + scratch);
        assert_eq!(stats.rows, 3);
    }
    options.kind = JoinKind::Right;
    assert!(matches!(
        explain_join(left, right, options),
        Err(Error::Backpressure)
    ));
    options.kind = JoinKind::Inner;
    options.algorithm = JoinAlgorithm::Hash;
    assert!(matches!(
        join(left, right, options, |_| Ok(())),
        Err(Error::Backpressure)
    ));
    options.kind = JoinKind::Cross;
    assert!(matches!(
        join(left, right, options, |_| Ok(())),
        Err(Error::ContractMismatch)
    ));
    options = JoinOptions::default();
    options.limits.memory_bytes = bytes - 1;
    assert!(matches!(
        join(left, right, options, |_| Ok(())),
        Err(Error::Backpressure)
    ));
    assert!(matches!(
        plan::charge(usize::MAX, 1),
        Err(Error::Backpressure)
    ));
    Ok(())
}

#[test]
fn cancellation_and_errors_propagate_during_expansion() {
    for algorithm in ALGORITHMS {
        let cancelled = AtomicBool::new(false);
        let options = JoinOptions {
            algorithm,
            limits: Limits {
                cancel: Some(&cancelled),
                ..Limits::default()
            },
            ..JoinOptions::default()
        };
        let mut count = 0;
        let result = join(&[A; 200], &[A; 700], options, |_| {
            count += 1;
            if count == 50_123 {
                cancelled.store(true, Ordering::Relaxed);
            }
            Ok(())
        });
        assert!(matches!(result, Err(Error::Io(e)) if e.kind() == ErrorKind::Interrupted));
        assert_eq!(count, 50_123);
        assert!(matches!(
            join(&[], &[], options, |_| Ok(())),
            Err(Error::Io(_))
        ));
        cancelled.store(false, Ordering::Relaxed);
        assert!(matches!(
            join(&[A], &[A], options, |_| Err(Error::Corrupt)),
            Err(Error::Corrupt)
        ));
        assert!(matches!(
            join_filtered(
                &[A],
                &[A],
                options,
                |_, _| Err(Error::StaleOwner),
                |_| Ok(true),
                |_| Ok(())
            ),
            Err(Error::StaleOwner)
        ));
        assert!(matches!(
            join_filtered(
                &[A],
                &[A],
                options,
                |_, _| Ok(true),
                |_| Err(Error::InvalidSnapshot),
                |_| Ok(())
            ),
            Err(Error::InvalidSnapshot)
        ));
    }
}

#[test]
fn stream_operations_preserve_provenance_and_null_membership() -> Result<()> {
    let left = &[None, A, A, B];
    let right = &[None, None, A, C];
    for (operation, expected) in [
        (
            StreamOp::Concat,
            vec![l(0), l(1), l(2), l(3), r(0), r(1), r(2), r(3)],
        ),
        (
            StreamOp::MergeSorted,
            vec![l(0), r(0), r(1), l(1), l(2), r(2), l(3), r(3)],
        ),
        (StreamOp::Union, vec![l(0), l(1), l(3), r(3)]),
        (StreamOp::Intersect, vec![l(0), l(1)]),
        (StreamOp::Except, vec![l(3)]),
    ] {
        for max_rows in [0, 1, 4, 9] {
            let limits = Limits {
                max_rows,
                ..Limits::default()
            };
            let mut rows = Vec::new();
            let count = combine(left, right, operation, limits, |row| {
                rows.push(row);
                Ok(())
            })?;
            assert_eq!(rows, expected[..max_rows.min(expected.len())]);
            assert_eq!(count, rows.len());
        }
        assert_eq!(
            combine(&[], &[], operation, Limits::default(), |_| Err(
                Error::Corrupt
            ))?,
            0
        );
        assert!(matches!(
            combine(left, right, operation, Limits::default(), |_| Err(
                Error::Sealed
            )),
            Err(Error::Sealed)
        ));
    }
    let mut rows = Vec::new();
    combine(
        &[C, A, None, C],
        &[B, None],
        StreamOp::Union,
        Limits::default(),
        |row| {
            rows.push(row);
            Ok(())
        },
    )?;
    assert_eq!(rows, [l(2), l(1), r(0), l(0)]);
    let limits = Limits {
        memory_bytes: size_of_val(left) + size_of_val(right) + 5,
        ..Limits::default()
    };
    assert!(matches!(
        combine(left, right, StreamOp::Union, limits, |_| Ok(())),
        Err(Error::Backpressure)
    ));
    assert_eq!(
        combine(left, right, StreamOp::MergeSorted, limits, |_| Ok(()))?,
        8
    );
    for (a, b) in [(&[A, None], &[B, C]), (&[A, B], &[C, B])] {
        assert!(matches!(
            combine(a, b, StreamOp::MergeSorted, limits, |_| Err(Error::Sealed)),
            Err(Error::ContractMismatch)
        ));
    }
    Ok(())
}

#[derive(PartialEq)]
enum ProbeFailure {
    None,
    BeforeStart,
    Lookup,
    InvalidHit,
    CancelLookup,
    CancelConsumer,
    Consumer,
}

#[test]
fn batched_probes_preserve_slots_and_propagate_failures() -> Result<()> {
    use ProbeFailure as Failure;
    let left = &[A, B, None, A, C, A, None];
    let right = &[B, A];
    let run = |kind, batch, max_rows, memory_bytes, fail: Failure, rows: &mut Vec<JoinedRow>| {
        let flag = AtomicBool::new(fail == Failure::BeforeStart);
        let limits = Limits {
            max_rows,
            memory_bytes,
            cancel: Some(&flag),
        };
        join_batched(
            left,
            kind,
            limits,
            batch,
            |keys, slots| {
                assert_eq!(keys.len(), slots.len());
                assert!(keys.len() <= batch);
                if fail == Failure::Lookup {
                    return Err(Error::Corrupt);
                }
                if fail == Failure::CancelLookup {
                    flag.store(true, Ordering::Relaxed);
                }
                for (key, slot) in keys.iter().zip(slots) {
                    assert!(slot.is_none());
                    *slot = if fail == Failure::InvalidHit {
                        Some(0)
                    } else {
                        right.iter().position(|k| k == key)
                    };
                }
                Ok(())
            },
            |row| {
                if fail == Failure::Consumer {
                    return Err(Error::Sealed);
                }
                if fail == Failure::CancelConsumer {
                    flag.store(true, Ordering::Relaxed);
                }
                rows.push(row);
                Ok(())
            },
        )
    };
    for kind in [
        JoinKind::Inner,
        JoinKind::Left,
        JoinKind::Semi,
        JoinKind::Anti,
    ] {
        let expected = oracle(left, right, kind);
        for max_rows in [0, 1, 3, 10] {
            for batch in [1, 2, 4, 100] {
                let mut rows = Vec::new();
                let count = run(kind, batch, max_rows, usize::MAX, Failure::None, &mut rows)?;
                assert_eq!(rows, expected[..max_rows.min(expected.len())]);
                assert_eq!(count, rows.len());
            }
        }
    }
    for (kind, batch) in [
        (JoinKind::Left, 0),
        (JoinKind::Full, 1),
        (JoinKind::Cross, 1),
        (JoinKind::Right, 1),
    ] {
        assert!(matches!(
            run(kind, batch, 10, usize::MAX, Failure::None, &mut Vec::new()),
            Err(Error::ContractMismatch)
        ));
    }
    let mut rows = Vec::new();
    let mut probe = |fail| run(JoinKind::Left, 1, 10, usize::MAX, fail, &mut rows);
    assert!(matches!(probe(Failure::Lookup), Err(Error::Corrupt)));
    assert!(matches!(probe(Failure::Consumer), Err(Error::Sealed)));
    assert!(matches!(probe(Failure::BeforeStart), Err(Error::Io(_))));
    assert!(matches!(probe(Failure::CancelLookup), Err(Error::Io(_))));
    assert!(matches!(probe(Failure::CancelConsumer), Err(Error::Io(_))));
    assert!(matches!(
        probe(Failure::InvalidHit),
        Err(Error::ContractMismatch)
    ));
    assert_eq!(rows, [pair(0, 1), pair(0, 0), pair(1, 0)]);
    assert!(matches!(
        run(
            JoinKind::Left,
            1,
            10,
            size_of_val(left) + 5,
            Failure::None,
            &mut rows
        ),
        Err(Error::Backpressure)
    ));
    Ok(())
}

#[test]
fn cancellation_boundary_is_before_the_next_row_or_probe() {
    let flag = AtomicBool::new(true);
    let limits = Limits {
        cancel: Some(&flag),
        ..Limits::default()
    };
    let kind = JoinKind::Left;
    let cancel = || {
        flag.store(true, Ordering::Relaxed);
        Ok(())
    };
    let resume = || flag.store(false, Ordering::Relaxed);
    assert!(matches!(
        combine(&[], &[], StreamOp::Concat, limits, |_| Ok(())),
        Err(Error::Io(_))
    ));
    resume();
    let mut options = JoinOptions {
        kind,
        limits,
        ..JoinOptions::default()
    };
    assert!(matches!(
        join(&[A, B], &[], options, |_| cancel()),
        Err(Error::Io(_))
    ));
    resume();
    options.kind = JoinKind::Cross;
    assert!(matches!(
        join(&[A], &[A, B], options, |_| cancel()),
        Err(Error::Io(_))
    ));
    resume();
    options.kind = JoinKind::Right;
    assert!(matches!(
        join(&[], &[A, B], options, |_| cancel()),
        Err(Error::Io(_))
    ));
    resume();
    assert!(matches!(
        join_filtered(
            &[],
            &[A],
            options,
            |_, _| Ok(true),
            |_| {
                cancel()?;
                Ok(true)
            },
            |_| Err(Error::Sealed)
        ),
        Err(Error::Io(_))
    ));
    for op in [StreamOp::Union, StreamOp::Concat, StreamOp::MergeSorted] {
        resume();
        assert!(matches!(
            combine(&[A], &[B], op, limits, |_| cancel()),
            Err(Error::Io(_))
        ));
    }
}

#[test]
fn callbacks_can_abort_unmatched_rows_products_and_bridge_probes() {
    for kind in [
        JoinKind::Left,
        JoinKind::Right,
        JoinKind::Full,
        JoinKind::Cross,
    ] {
        let options = JoinOptions {
            kind,
            ..JoinOptions::default()
        };
        assert!(matches!(
            join_filtered(
                &[A],
                &[B],
                options,
                |_, _| Ok(true),
                |_| Err(Error::StaleOwner),
                |_| Err(Error::Corrupt)
            ),
            Err(Error::StaleOwner)
        ));
        assert!(matches!(
            join(&[A], &[B], options, |_| Err(Error::Sealed)),
            Err(Error::Sealed)
        ));
    }
    let options = JoinOptions {
        cardinality: Cardinality::ManyToMany,
        ..JoinOptions::default()
    };
    assert!(matches!(
        join_bridge(&[A], &[B], &[(b"a", b"b")], options, |_| Err(
            Error::StaleOwner
        )),
        Err(Error::StaleOwner)
    ));
    assert!(matches!(
        combine(
            &[],
            &[B],
            StreamOp::MergeSorted,
            Limits::default(),
            |_| Err(Error::Corrupt)
        ),
        Err(Error::Corrupt)
    ));
}

#[test]
fn failure_at_any_join_callback_preserves_only_the_accepted_prefix() -> Result<()> {
    // Exercise every exit from both steps of the probe, including rejection
    // by ON, null extension, and post-filter rejection before a later error.
    let left = &[A, B, None];
    let right = &[B, A, C];
    let edges: Edges<'_> = &[(b"a", b"b"), (b"a", b"a"), (b"b", b"c")];
    let cancel = AtomicBool::new(false);
    for algorithm in ALGORITHMS {
        for bridge in [Some(edges), None] {
            for kind in [
                JoinKind::Inner,
                JoinKind::Left,
                JoinKind::Right,
                JoinKind::Full,
                JoinKind::Semi,
                JoinKind::Anti,
                JoinKind::Cross,
            ] {
                if kind == JoinKind::Cross
                    && (bridge.is_some()
                        || matches!(algorithm, JoinAlgorithm::Sorted | JoinAlgorithm::Hash))
                {
                    continue;
                }
                let inputs = Inputs {
                    left,
                    right,
                    bridge,
                };
                let options = JoinOptions {
                    kind,
                    algorithm,
                    cardinality: if bridge.is_some() {
                        Cardinality::ManyToMany
                    } else {
                        Cardinality::Unconstrained
                    },
                    limits: Limits {
                        cancel: Some(&cancel),
                        ..Limits::default()
                    },
                };
                let record = |fail, interrupt: bool, rows: &mut Vec<JoinedRow>| {
                    cancel.store(false, Ordering::Relaxed);
                    let calls = std::cell::Cell::new(0);
                    let step = || {
                        let n = calls.get() + 1;
                        calls.set(n);
                        if n == fail {
                            if !interrupt {
                                return Err(Error::Corrupt);
                            }
                            cancel.store(true, Ordering::Relaxed);
                        }
                        Ok(())
                    };
                    let stats = execute(
                        inputs,
                        options,
                        |i, _| {
                            step()?;
                            Ok(i != 1)
                        },
                        |row| {
                            step()?;
                            Ok(row != pair(0, 0))
                        },
                        |row| {
                            step()?;
                            rows.push(row);
                            Ok(())
                        },
                    );
                    (stats, calls.get())
                };
                let mut expected = Vec::new();
                let (stats, steps) = record(0, false, &mut expected);
                assert_eq!(stats?.rows, expected.len());
                for fail in 1..=steps {
                    let mut rows = Vec::new();
                    let (result, calls) = record(fail, false, &mut rows);
                    assert!(matches!(result, Err(Error::Corrupt)));
                    assert_eq!(calls, fail);
                    assert!(expected.starts_with(&rows));
                    rows.clear();
                    let (result, _) = record(fail, true, &mut rows);
                    assert!(matches!(result, Ok(_) | Err(Error::Io(_))));
                    assert!(expected.starts_with(&rows));
                }
            }
        }
    }
    Ok(())
}

#[test]
fn failure_boundaries_cover_both_stream_sources_and_partial_output() -> Result<()> {
    let cancel = AtomicBool::new(false);
    let left = &[A, C, C];
    let right = &[A, B];
    for operation in [
        StreamOp::Concat,
        StreamOp::MergeSorted,
        StreamOp::Union,
        StreamOp::Except,
        StreamOp::Intersect,
    ] {
        let run = |fail, interrupt: bool, memory_bytes, a: Keys<'_>, rows: &mut Vec<JoinedRow>| {
            cancel.store(false, Ordering::Relaxed);
            let limits = Limits {
                cancel: Some(&cancel),
                memory_bytes,
                ..Limits::default()
            };
            combine(a, right, operation, limits, |row| {
                if fail == rows.len() {
                    if !interrupt {
                        return Err(Error::Corrupt);
                    }
                    cancel.store(true, Ordering::Relaxed);
                }
                rows.push(row);
                Ok(())
            })
        };
        let mut expected = Vec::new();
        let count = run(usize::MAX, false, usize::MAX, left, &mut expected)?;
        for fail in 0..count {
            let mut rows = Vec::new();
            assert!(matches!(
                run(fail, false, usize::MAX, left, &mut rows),
                Err(Error::Corrupt)
            ));
            assert_eq!(rows, expected[..fail]);
            rows.clear();
            let result = run(fail, true, usize::MAX, left, &mut rows);
            assert!(matches!(result, Ok(_) | Err(Error::Io(_))));
            assert_eq!(rows, expected[..=fail]);
        }
        let mut rows = Vec::new();
        assert!(matches!(
            run(0, false, 0, left, &mut rows),
            Err(Error::Backpressure)
        ));
        if operation == StreamOp::MergeSorted {
            assert!(matches!(
                run(0, false, usize::MAX, &[C, A], &mut rows),
                Err(Error::ContractMismatch)
            ));
        } else if operation != StreamOp::Concat {
            let bytes = size_of_val(left) + size_of_val(right) + 5;
            assert!(matches!(
                run(0, false, bytes, left, &mut rows),
                Err(Error::Backpressure)
            ));
        }
        assert_eq!(rows, []);
    }
    Ok(())
}

#[test]
fn lookup_requires_an_external_index() {
    let options = JoinOptions {
        algorithm: JoinAlgorithm::Lookup,
        ..JoinOptions::default()
    };
    assert!(matches!(
        explain_join(&[A], &[A], options),
        Err(Error::Unsupported)
    ));
    assert!(matches!(
        join(&[A], &[A], options, |_| Err(Error::Corrupt)),
        Err(Error::Unsupported)
    ));
}

#[test]
fn cancellation_during_index_build_and_advance_is_observable() -> Result<()> {
    let cancel = AtomicBool::new(true);
    let limits = Limits {
        cancel: Some(&cancel),
        ..Limits::default()
    };
    let build = |algorithm, interrupt| {
        let flag = &cancel;
        Lookup::build(
            3,
            move |i| {
                if i == 2 && interrupt {
                    flag.store(true, Ordering::Relaxed);
                }
                [A, A, B][i]
            },
            algorithm,
            limits,
            true,
        )
    };
    assert!(matches!(
        build(JoinAlgorithm::Hash, false),
        Err(Error::Io(_))
    ));
    cancel.store(false, Ordering::Relaxed);
    assert!(matches!(
        build(JoinAlgorithm::Hash, true),
        Err(Error::Io(_))
    ));
    for algorithm in ALGORITHMS {
        if algorithm == JoinAlgorithm::Auto {
            continue;
        }
        cancel.store(false, Ordering::Relaxed);
        let mut index = build(algorithm, false)?;
        let mut probe = |key: &[u8], fail: bool, stop: bool| {
            index.visit(key, |_| if fail { Err(Error::Corrupt) } else { Ok(stop) })
        };
        assert!(!probe(b"a", false, false)?);
        assert!(probe(b"a", false, true)?);
        assert!(matches!(probe(b"a", true, false), Err(Error::Corrupt)));
        cancel.store(true, Ordering::Relaxed);
        assert!(matches!(probe(b"a", false, false), Err(Error::Io(_))));
        assert!(matches!(probe(b"b", false, false), Err(Error::Io(_))));
    }
    Ok(())
}
