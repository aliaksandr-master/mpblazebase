use super::*;

#[test]
fn diagnostic_distinguishes_verified_stale_and_damaged_optional_slots() -> Result<()> {
    use crate::{
        engine::Inspector,
        maintenance::{Command, CommandControl, Mode},
    };
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("day");
    let inspect = || -> Result<String> {
        let inspector = Inspector::open(&path)?;
        let report = inspector.execute(Command::Check, Mode::ReadOnly, false)?;
        Ok(report
            .into_iter()
            .find(|d| d.component == "projection")
            .ok_or(Error::Corrupt)?
            .message)
    };
    let file = populate(&path)?;
    let block = file
        .build_projection(&file.snapshot()?, "price", &order())?
        .row_references;
    drop(file);
    assert!(inspect()?.contains("verified"));
    let file = Local.open_file(&path, &profile()?)?;
    file.accept(Batch::durable(vec![trades::trade(5, 70)]))?;
    drop(file);
    assert!(inspect()?.contains("stale"));
    OpenOptions::new()
        .write(true)
        .open(&path)?
        .set_len(block.offset + block.length)?;
    assert!(inspect()?.contains("invalid"));
    Ok(())
}

#[test]
fn truncation_after_catalog_construction_propagates_data_errors() -> Result<()> {
    use crate::{accelerators::ScanHint, query::Order};
    use std::num::NonZeroUsize;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("day");
    let file = populate(&path)?;
    let snapshot = file.snapshot()?;
    let block = file
        .build_projection(&snapshot, "price", &order())?
        .row_references;
    let bytes = read_record(&path, &block)?;
    let stored = file.state()?.disk.projection()?.ok_or(Error::Corrupt)?;
    let mut query = Query::all(file.schema());
    query.index = Some("price".into());
    query.limit = Some(1);
    query.order = Order::By(order().to_vec());
    assert_eq!(file.read(&snapshot, &query)?.count(), 1);
    let second = file.snapshot()?;
    let empty = file.snapshot()?;
    std::fs::OpenOptions::new()
        .write(true)
        .open(&path)?
        .set_len(0)?;
    assert!(stored.payload().is_err());
    assert!(verify(&file, &snapshot, &bytes[96..], &block).is_err());
    assert!(verify(&file, &second, &bytes[96..], &block).is_err());
    assert!(file.build_projection(&snapshot, "price", &order()).is_err());
    assert!(file.build_projection(&empty, "price", &order()).is_err());
    assert!(file.read(&snapshot, &query).is_err());
    query.order = Order::Ascending;
    query.filter = Some(crate::views::Expr::Call {
        function: "gt".into(),
        data_type: crate::schema::DataType {
            name: "bool".into(),
            parameters: vec![],
        },
        args: vec![
            crate::views::Expr::Field {
                id: 2,
                data_type: file.schema().fields[1].data_type.clone(),
            },
            crate::views::Expr::Literal {
                data_type: file.schema().fields[1].data_type.clone(),
                value: 1_i64.to_le_bytes().to_vec(),
            },
        ],
    });
    assert!(
        file.cursor(
            &snapshot,
            &query,
            &[ScanHint::ConditionCache {
                max_bytes: NonZeroUsize::MAX
            }]
        )
        .is_err()
    );
    Ok(())
}

#[test]
fn invalid_offsets_and_unavailable_owner_do_not_authorize_a_build() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = populate(&dir.path().join("day"))?;
    let guard = file.snapshot()?;
    let key = OrderKey::bind(file.schema(), &order())?;
    let mut ranks = key.ranked(&file, &guard, &[0])?;
    ranks[0].position = usize::MAX;
    assert!(matches!(
        encode(file.schema(), "p", &order(), &key, ranks),
        Err(Error::Backpressure)
    ));
    assert!(encode(file.schema(), "", &order(), &key, vec![]).is_err());
    let mut ranks = key.ranked(&file, &guard, &[1])?;
    ranks[0].values.clear();
    assert!(encode(file.schema(), "p", &order(), &key, ranks).is_err());
    std::thread::scope(|scope| {
        assert!(
            scope
                .spawn(|| {
                    let _guard = file.state.lock().unwrap();
                    panic!("simulated writer failure");
                })
                .join()
                .is_err()
        );
    });
    assert!(matches!(
        file.build_projection(&guard, "p", &order()),
        Err(Error::UnknownOutcome)
    ));
    assert_eq!(lookup(&file, &guard, "p", &order())?.1, "invalid");
    Ok(())
}

#[test]
fn a_poisoned_optional_cache_falls_back_to_the_verified_base() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = populate(&dir.path().join("day"))?;
    let guard = file.snapshot()?;
    file.build_projection(&guard, "p", &order())?;
    std::thread::scope(|scope| {
        assert!(
            scope
                .spawn(|| {
                    let _guard = guard.cache.projection.lock().unwrap();
                    panic!("simulated projection cache failure");
                })
                .join()
                .is_err()
        );
    });
    let mut query = Query::all(file.schema());
    query.index = Some("p".into());
    query.order = crate::query::Order::By(order().to_vec());
    let actual = file.read(&guard, &query)?.collect::<Result<Vec<_>>>()?;
    assert_eq!(lookup(&file, &guard, "p", &order())?.1, "invalid");
    query.index = Some("full".into());
    assert_eq!(
        actual,
        file.read(&guard, &query)?.collect::<Result<Vec<_>>>()?
    );
    Ok(())
}

#[test]
fn copied_checksum_at_a_different_offset_cannot_hit_the_cache() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("day");
    let file = populate(&path)?;
    let guard = file.snapshot()?;
    let block = file.build_projection(&guard, "p", &order())?.row_references;
    assert_eq!(lookup(&file, &guard, "p", &order())?.1, "hit");
    overwrite(
        &path,
        block.offset + 88,
        &(block.length - 96 + 1).to_le_bytes(),
    )?;
    overwrite(&path, block.offset + block.length + 1, &block.checksum)?;
    assert_eq!(lookup(&file, &guard, "p", &order())?.1, "invalid");
    Ok(())
}
