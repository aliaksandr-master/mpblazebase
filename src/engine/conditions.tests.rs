use super::*;
use crate::{
    accelerators::FileFactory,
    concurrency::Snapshots,
    engine::{Local, tests::trades},
    schema::DataType,
    views::Expr,
    write::{Batch, Writer},
};

fn ty(name: &str) -> DataType {
    DataType {
        name: name.into(),
        parameters: vec![],
    }
}

fn call(function: &str, args: Vec<Expr>) -> Expr {
    Expr::Call {
        function: function.into(),
        args,
        data_type: ty("bool"),
    }
}

fn term(op: &str, id: u32, kind: &str, bytes: &[u8]) -> Expr {
    call(
        op,
        vec![
            Expr::Field {
                id,
                data_type: ty(kind),
            },
            Expr::Literal {
                value: bytes.to_vec(),
                data_type: ty(kind),
            },
        ],
    )
}

fn above(value: i64) -> Expr {
    term("gt", 2, "i64", &value.to_le_bytes())
}

#[test]
fn cache_tracks_coverage_and_values_on_pinned_pages() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let file = Local.create_file(&temp.path().join("day"), &trades::options())?;
    file.accept(Batch::durable(vec![
        trades::trade(1, 95),
        trades::trade(2, 98),
    ]))?;
    let old = file.snapshot()?;
    let scan = |guard: &Guard<'_>, positions: &[usize], expr: Expr| {
        let predicate = Predicate::bind(file.schema(), &expr)?;
        evaluate(guard, &predicate, positions, 1024, || {
            assert!(guard.cache.conditions.try_lock().is_ok());
            let mut reader = file
                .catalog(guard)?
                .reader(file.schema(), file.frames(guard)?);
            let rows = reader.project(positions, predicate.fields())?;
            Ok(rows.iter().map(|row| predicate.matches(row)).collect())
        })
    };
    assert_eq!(scan(&old, &[0, 1], above(100))?, (vec![false; 2], "miss"));
    file.accept(Batch::durable(vec![trades::trade(3, 110)]))?;
    let new = file.snapshot()?;
    assert_eq!(scan(&new, &[0, 1], above(100))?, (vec![false; 2], "miss"));
    assert_eq!(
        scan(&new, &[0, 1, 2], above(100))?,
        (vec![false, false, true], "evicted")
    );
    assert_eq!(
        scan(&old, &[0, 1], above(100))?,
        (vec![false; 2], "negative-hit")
    );
    assert_eq!(
        scan(&old, &[0, 1], above(96))?,
        (vec![false, true], "evicted")
    );
    assert_eq!(
        scan(&old, &[1, 0], above(96))?,
        (vec![true, false], "evicted")
    );
    assert_eq!(scan(&old, &[1, 0], above(96))?, (vec![true, false], "hit"));
    assert_eq!(
        scan(&old, &[1, 0], term("lt", 2, "i64", &96_i64.to_le_bytes()))?,
        (vec![false, true], "evicted")
    );
    Ok(())
}

#[test]
fn compact_negatives_and_exact_byte_boundaries() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let file = Local.create_file(&temp.path().join("day"), &trades::options())?;
    let guard = file.snapshot()?;
    let positive = Predicate::bind(file.schema(), &above(96))?;
    let negative = Predicate::bind(file.schema(), &above(100))?;
    let positions: Vec<_> = (0..259).collect();
    let exact = size_of::<Entry>() + positions.len();
    let run = |predicate: &Predicate, budget: usize, matched| {
        evaluate(&guard, predicate, &positions, budget, || {
            Ok(vec![matched; positions.len()])
        })
    };
    assert_eq!(run(&positive, exact, true)?.1, "miss");
    assert_eq!(run(&positive, exact, true)?.1, "hit");
    assert_eq!(run(&positive, exact - 1, true)?.1, "oversize");
    assert_eq!(run(&positive, exact, true)?.1, "miss");
    assert_eq!(run(&negative, size_of::<Entry>(), false)?.1, "evicted");
    assert_eq!(run(&negative, size_of::<Entry>(), false)?.1, "negative-hit");
    assert_eq!(run(&negative, size_of::<Entry>() - 1, false)?.1, "oversize");
    assert_eq!(run(&negative, exact, false)?.1, "miss");
    assert_eq!(
        evaluate(&guard, &negative, &[], exact, || Ok(vec![]))?.1,
        "evicted"
    );
    assert_eq!(
        evaluate(&guard, &negative, &[], exact, || panic!())?,
        (vec![], "negative-hit")
    );
    Ok(())
}

#[test]
fn incomplete_failed_or_superseded_loads_do_not_publish() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let file = Local.create_file(&temp.path().join("day"), &trades::options())?;
    let guard = file.snapshot()?;
    let predicate = Predicate::bind(file.schema(), &above(96))?;
    for bad in [vec![false], vec![true; 3]] {
        assert!(matches!(
            evaluate(&guard, &predicate, &[0, 1], 1024, || Ok(bad)),
            Err(Error::Corrupt)
        ));
    }
    assert!(matches!(
        evaluate(&guard, &predicate, &[0, 1], 1024, || Err(
            Error::InvalidSnapshot
        )),
        Err(Error::InvalidSnapshot)
    ));
    let result = evaluate(&guard, &predicate, &[0, 1], 1024, || {
        // A second caller lowers the budget while the first one is loading.
        let (_, status) = evaluate(&guard, &predicate, &[0], 1, || Ok(vec![false]))?;
        assert_eq!(status, "oversize");
        Ok(vec![false, true])
    })?;
    assert_eq!(result, (vec![false, true], "oversize"));
    let (_, status) = evaluate(&guard, &predicate, &[0, 1], 1024, || Ok(vec![false, true]))?;
    assert_eq!(status, "miss");
    Ok(())
}

#[test]
fn normalized_keys_resolve_slots_and_distinguish_typed_arguments() -> Result<()> {
    let mut schema = trades::options().schema;
    schema.fields[0].data_type = ty("i64");
    let digest = |expr| -> Result<_> { Ok(key(&Predicate::bind(&schema, &expr)?, &[3])) };
    let a = above(5);
    let b = term("gt", 1, "i64", &5_i64.to_le_bytes());
    assert_ne!(digest(a.clone())?, digest(b.clone())?);
    let flat = call("and", vec![a.clone(), b.clone(), above(7)]);
    let nested = call("and", vec![a, call("and", vec![b, above(7)])]);
    assert_eq!(digest(flat)?, digest(nested)?);
    let mut keys = std::collections::HashSet::new();
    for (kind, bytes) in [
        ("bool", &[1_u8][..]),
        ("utf8", &[1]),
        ("binary", &[1]),
        ("binary", &[]),
        ("binary", &[1, 0]),
    ] {
        schema.fields[1].data_type = ty(kind);
        let predicate = Predicate::bind(&schema, &term("eq", 2, kind, bytes))?;
        assert!(keys.insert(key(&predicate, &[3])));
    }
    let predicate = Predicate::bind(&schema, &term("eq", 2, "binary", b""))?;
    let mut positions = [0; 257];
    let first = key(&predicate, &positions);
    positions[128] = 1;
    assert_ne!(first, key(&predicate, &positions));
    Ok(())
}

#[test]
fn interrupted_cache_access_never_publishes_a_result() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let file = Local.create_file(&temp.path().join("day"), &trades::options())?;
    let guard = file.snapshot()?;
    let predicate = Predicate::bind(file.schema(), &above(10))?;
    let interrupted = evaluate(&guard, &predicate, &[0], 128, || {
        std::thread::scope(|scope| {
            assert!(
                scope
                    .spawn(|| {
                        let _guard = guard.cache.conditions.lock().unwrap();
                        panic!("interrupted cache update");
                    })
                    .join()
                    .is_err()
            );
        });
        Ok(vec![false])
    });
    assert!(matches!(interrupted, Err(Error::UnknownOutcome)));
    assert!(matches!(
        evaluate(&guard, &predicate, &[0], 128, || Ok(vec![true])),
        Err(Error::UnknownOutcome)
    ));
    Ok(())
}
