use super::*;
use crate::engine::table::DAY_NS;

fn layout(dir: &std::path::Path, policy: ShardPolicy, fields: &[FieldId]) -> Result<ShardLayout> {
    let roots = [0, 1, 2].map(|i| dir.join(i.to_string()));
    ShardLayout::with_policy(&roots, [41; 16], &schema(), 2, fields, policy)
}

fn dirs(dir: &std::path::Path) -> Result<()> {
    for slot in 0..3 {
        fs::create_dir(dir.join(slot.to_string()))?;
    }
    Ok(())
}

fn one() -> Batch<Row> {
    Batch::durable(vec![row(10, 0)])
}

#[test]
fn rejects_ambiguous_or_incomplete_policies() -> Result<()> {
    let (dir, old) = fixture()?;
    assert!(matches!(old.claim(), Err(Error::Unsupported)));
    for policy in [
        ShardPolicy::Values(vec![1, 2]),
        ShardPolicy::Values(vec![1, 2, 1]),
        ShardPolicy::Range(vec![10, 10]),
        ShardPolicy::Range(vec![10, 9]),
        ShardPolicy::Range(vec![0, 20]),
        ShardPolicy::Time(vec![1, 2]),
        ShardPolicy::Custom {
            id: [0; 16],
            resolve: |_| None,
        },
    ] {
        assert!(matches!(
            layout(dir.path(), policy, &[1]),
            Err(Error::InvalidSchema)
        ));
    }
    for (p, ids) in [
        (ShardPolicy::Time(vec![1, DAY_NS.cast_unsigned()]), vec![]),
        (ShardPolicy::Hash { seed: 9 }, vec![]),
        (ShardPolicy::Range(vec![10, 11]), vec![1, 3]),
    ] {
        assert!(matches!(
            layout(dir.path(), p, &ids),
            Err(Error::InvalidSchema)
        ));
    }
    let replacement = layout(dir.path(), ShardPolicy::Hash { seed: 1 }, &[1])?;
    assert!(matches!(
        replacement.provision(),
        Err(Error::ContractMismatch)
    ));
    assert!(matches!(replacement.open(), Err(Error::ContractMismatch)));
    old.open()?;
    Ok(())
}

#[test]
fn retry_and_writer_claim_confirm_directory_publication() -> Result<()> {
    let dir = tempfile::tempdir()?;
    dirs(dir.path())?;
    let policy = layout(dir.path(), ShardPolicy::Hash { seed: 1 }, &[1])?;
    TableRoot::fail_directory_sync(true);
    let create = policy.provision();
    let retry = policy.provision();
    let claim = policy.claim();
    TableRoot::fail_directory_sync(false);
    assert!(matches!(create, Err(Error::UnknownOutcome)));
    assert!(matches!(retry, Err(Error::UnknownOutcome)));
    assert!(matches!(claim, Err(Error::UnknownOutcome)));
    policy.provision()?;
    drop(policy.claim()?);
    Ok(())
}

#[test]
fn recovers_incomplete_provision_and_fences_old_dispatchers() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let make = |seed| layout(dir.path(), ShardPolicy::Hash { seed }, &[3, 1]);
    let policy = make(u64::MAX)?;
    fs::create_dir(&policy.settings()[0].root)?;
    assert!(policy.provision().is_err());
    for setting in &policy.settings()[1..] {
        fs::create_dir(&setting.root)?;
    }
    policy.provision()?;
    let stored = fs::read_to_string(dir.path().join("0/mpblaze.toml"))?;
    assert!(stored.contains("v2 slots 3 fields [3,1] hash 18446744073709551615"));
    assert!(matches!(
        DailyTable::load(&policy.settings()[0].root),
        Err(Error::Unsupported)
    ));
    assert!(matches!(make(0)?.open(), Err(Error::ContractMismatch)));
    let mut bypass = policy.open()?;
    assert!(matches!(
        bypass.append(one(), NonZeroUsize::MIN),
        Err(Error::StaleOwner)
    ));
    let mut writer = policy.claim()?;
    assert!(matches!(policy.claim(), Err(Error::Conflict)));
    let lease = writer.resume_after_recovery(&[0, 0, 0])?;
    assert!(matches!(
        writer.resume_after_recovery(&[0, 0, 0]),
        Err(Error::Conflict)
    ));
    for invalid in [&[0, 1][..], &[0, 8, 2]] {
        assert!(matches!(
            writer.handoff(&lease, invalid),
            Err(Error::InvalidSchema)
        ));
    }
    let route = writer.table().route(&row(10, 0))?;
    let mut retry = one();
    retry.retry_id = Some([5; 16]);
    assert!(matches!(
        writer.append(&lease, retry),
        Err(Error::Unsupported)
    ));
    assert_eq!(writer.append(&lease, one())?.remove(0).result?, 1);
    let next = writer.handoff(&lease, &[7, 1, 3])?;
    assert!(matches!(
        writer.append(&lease, one()),
        Err(Error::StaleOwner)
    ));
    assert!(matches!(
        writer.handoff(&lease, &[0; 3]),
        Err(Error::StaleOwner)
    ));
    assert_eq!(writer.table().route(&row(10, 0))?, route);
    assert_eq!(writer.append(&next, one())?.remove(0).result?, 2);
    drop(writer);
    let mut restarted = make(u64::MAX)?.claim()?;
    let stale = next.clone();
    assert!(matches!(
        restarted.append(&next, one()),
        Err(Error::StaleOwner)
    ));
    let fresh = restarted.resume_after_recovery(&[0, 1, 2])?;
    assert!(matches!(
        restarted.append(&stale, one()),
        Err(Error::StaleOwner)
    ));
    assert_eq!(restarted.append(&fresh, one())?.remove(0).result?, 3);
    let mut q = ShardQuery::new(vec![19_700_101], NonZeroUsize::MAX);
    q.equals = vec![(1, 10), (3, 7)];
    let result = restarted.table().read(&q)?;
    assert_eq!(result.stats.opened, 1);
    assert_eq!(result.rows, vec![row(10, 0); 3]);
    Ok(())
}

#[test]
fn placement_matches_queries_for_boundaries_and_negative_time() -> Result<()> {
    for (policy, keys, slots) in [
        (ShardPolicy::Range(vec![10, u64::MAX]), vec![1], [0, 1, 2]),
        (
            ShardPolicy::Values(vec![10, u64::MAX, 9]),
            vec![1],
            [2, 0, 1],
        ),
        (ShardPolicy::Time(vec![1, 10]), vec![], [2, 0, 1]),
        (
            ShardPolicy::Custom {
                id: [4; 16],
                resolve: |keys| {
                    assert_eq!(keys[0], 7);
                    Some(usize::from(keys[1] == 10))
                },
            },
            vec![3, 1],
            [0, 1, 0],
        ),
    ] {
        let dir = tempfile::tempdir()?;
        dirs(dir.path())?;
        let layout = layout(dir.path(), policy, &keys)?;
        layout.provision()?;
        let mut writer = layout.claim()?;
        let lease = writer.resume_after_recovery(&[0, 0, 1])?;
        let rows = vec![row(9, -1), row(10, 0), row(u64::MAX, 1)];
        for (r, expected) in rows.iter().zip(slots) {
            assert_eq!(writer.table().route(r)?.shard, expected);
        }
        let outcomes = writer.append(&lease, Batch::durable(rows.clone()))?;
        for outcome in outcomes {
            assert_eq!(outcome.result?, 1);
        }
        let table = layout.open()?;
        let mut query = ShardQuery::new(vec![19_700_101, 19_691_231], NonZeroUsize::MAX);
        assert_eq!(table.read(&query)?.rows, rows);
        if !keys.is_empty() {
            query.equals = keys
                .iter()
                .map(|&id| (id, if id == 3 { 7 } else { 10 }))
                .collect();
            let filtered = table.read(&query)?;
            assert_eq!(filtered.stats.candidates, 2);
            assert_eq!(filtered.rows, vec![row(10, 0)]);
        }
        assert!(table.route(&vec![Cell::Null]).is_err());
    }
    Ok(())
}

#[test]
fn no_partial_publication_on_unmapped_key() -> Result<()> {
    for policy in [
        ShardPolicy::Values(vec![10, 20, 30]),
        ShardPolicy::Custom {
            id: [5; 16],
            resolve: |k| (k[0] == 10).then_some(0),
        },
        ShardPolicy::Custom {
            id: [6; 16],
            resolve: |k| Some(if k[0] == 10 { 0 } else { 3 }),
        },
    ] {
        let dir = tempfile::tempdir()?;
        dirs(dir.path())?;
        let policy = layout(dir.path(), policy, &[1])?;
        policy.provision()?;
        let mut writer = policy.claim()?;
        let lease = writer.resume_after_recovery(&[1, 2, 3])?;
        for invalid in [row(31, 0), vec![Cell::Null, Cell::I64(0)]] {
            let input = Batch::durable(vec![row(10, 0), invalid]);
            assert!(matches!(
                writer.append(&lease, input),
                Err(Error::ContractMismatch)
            ));
            assert!(!dir.path().join("0/1970").exists());
        }
    }
    Ok(())
}

#[test]
fn ambiguous_route_fences_siblings_until_reconciliation() -> Result<()> {
    let dir = tempfile::tempdir()?;
    dirs(dir.path())?;
    let policy = layout(dir.path(), ShardPolicy::Range(vec![10, 20]), &[1])?;
    policy.provision()?;
    let mut writer = policy.claim()?;
    let lease = writer.resume_after_recovery(&[0, 1, 2])?;
    let blocker = dir.path().join("1/1970");
    fs::write(&blocker, b"blocked")?;
    let mut results = writer
        .append(&lease, Batch::durable(vec![row(9, 0), row(10, 0)]))?
        .into_iter();
    assert_eq!(results.next().unwrap().result?, 1);
    assert!(matches!(results.next().unwrap().result, Err(Error::Io(_))));
    assert!(matches!(
        writer.handoff(&lease, &[1, 1, 1]),
        Err(Error::StaleOwner)
    ));
    fs::remove_file(blocker)?;
    let q = ShardQuery::new(vec![19_700_101], NonZeroUsize::MIN);
    assert_eq!(writer.table().read(&q)?.rows, vec![row(9, 0)]);
    let fresh = writer.resume_after_recovery(&[0, 1, 2])?;
    assert_eq!(writer.append(&fresh, one())?.remove(0).result?, 1);
    assert_eq!(writer.table().read(&q)?.rows, vec![row(9, 0), row(10, 0)]);
    Ok(())
}

#[test]
fn restart_rejects_an_incompatible_maintenance_profile() -> Result<()> {
    use crate::{
        engine::{CompactionOptions, Partition},
        write::Writer,
    };
    for seal in [true, false] {
        let dir = tempfile::tempdir()?;
        dirs(dir.path())?;
        let policy = layout(dir.path(), ShardPolicy::Range(vec![10, 20]), &[1])?;
        policy.provision()?;
        let path = dir.path().join("1/1970/01/01.mpart");
        fs::create_dir_all(path.parent().unwrap())?;
        let mut options = policy.open()?.slots[1].1.definition.options(19_700_101)?;
        if seal {
            options.enable_sealing()?;
        } else {
            options.enable_compaction()?;
        }
        let file = Local.create_file(&path, &options)?;
        file.accept(one())?;
        if !seal {
            file.rewrite(&CompactionOptions::default(), false)?;
        }
        drop(file);
        if seal {
            Partition::seal_file(&path, false)?;
        }
        let before = fs::read(&path)?;
        let mut writer = policy.claim()?;
        let lease = writer.resume_after_recovery(&[0, 1, 2])?;
        assert!(writer.append(&lease, one()).is_err());
        let q = ShardQuery::new(vec![19_700_101], NonZeroUsize::MIN);
        assert!(writer.table().read(&q).is_err());
        assert_eq!(fs::read(path)?, before);
    }
    Ok(())
}

#[test]
fn rejects_broken_configs_and_releases_partial_claims() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let policy = layout(dir.path(), ShardPolicy::Range(vec![10, 20]), &[1])?;
    assert!(matches!(policy.claim(), Err(Error::Io(_))));
    dirs(dir.path())?;
    assert!(matches!(policy.open(), Err(Error::Io(_))));
    let path = dir.path().join("2/mpblaze.toml");
    fs::write(&path, [0xff])?;
    assert!(matches!(policy.provision(), Err(Error::Corrupt)));
    assert!(matches!(policy.claim(), Err(Error::Corrupt)));
    assert_eq!(fs::read(&path)?, [0xff]);
    fs::remove_file(&path)?;
    policy.provision()?;
    let last = TableRoot::open(&policy.settings()[2].root)?;
    last.directory().try_lock().unwrap();
    assert!(matches!(policy.claim(), Err(Error::Conflict)));
    drop(last);
    let mut writer = policy.claim()?;
    let lease = writer.resume_after_recovery(&[0, 1, 1])?;
    assert!(matches!(
        writer.append(&lease, Batch::durable(vec![vec![Cell::Null, Cell::I64(0)]])),
        Err(Error::ContractMismatch)
    ));
    assert!(matches!(
        writer.append(&lease, Batch::durable(vec![vec![]])),
        Err(Error::ContractMismatch)
    ));
    Ok(())
}

#[test]
fn unmapped_durable_value_is_corrupt_and_not_a_missing_result() -> Result<()> {
    use crate::write::Writer;
    let dir = tempfile::tempdir()?;
    dirs(dir.path())?;
    let policy = layout(dir.path(), ShardPolicy::Values(vec![1, 2, 3]), &[1])?;
    policy.provision()?;
    let table = policy.open()?;
    let mut q = ShardQuery::new(vec![19_700_101], NonZeroUsize::MIN);
    q.equals = vec![(1, 10)];
    assert!(matches!(table.read(&q), Err(Error::ContractMismatch)));
    let spec = table.slots[0].1.definition.options(19_700_101)?;
    let bad = dir.path().join("0/1970/01/01.mpart");
    fs::create_dir_all(bad.parent().unwrap())?;
    Local.create_file(&bad, &spec)?.accept(one())?;
    q.equals.clear();
    assert!(matches!(table.read(&q), Err(Error::Corrupt)));
    assert!(matches!(table.ohlcv(&q, 1, 3), Err(Error::Corrupt)));
    Ok(())
}
