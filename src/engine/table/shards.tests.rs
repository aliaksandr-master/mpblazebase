use super::*;
use crate::{
    accelerators::FileFactory,
    concurrency::Snapshots,
    engine::tests::trades,
    query::{Query, Reader, Table},
};
use std::fs;

#[path = "shards/policy.tests.rs"]
mod policies;

fn schema() -> Record {
    let mut schema = trades::options().schema;
    let clock = &mut schema.fields[1];
    clock.data_type.name = "timestamp".into();
    clock.data_type.parameters = vec!["ns".into()];
    schema.key_fields.push(clock.id);
    let mut venue = schema.fields[0].clone();
    venue.id = 3;
    venue.name = "venue".into();
    schema.fields.push(venue);
    schema.key_fields.push(3);
    schema
}

fn row(id: u64, ns: i64) -> Row {
    vec![Cell::U64(id), Cell::I64(ns), Cell::U64(7)]
}

fn fixture() -> Result<(tempfile::TempDir, ShardLayout)> {
    let dir = tempfile::tempdir()?;
    let paths = [0, 1, 2].map(|i| dir.path().join(i.to_string()));
    let layout = ShardLayout::new(&paths, [42; 16], &schema(), 2, &[3, 1])?;
    for settings in layout.settings() {
        fs::create_dir(&settings.root)?;
        Local.create(settings)?;
    }
    Ok((dir, layout))
}

#[test]
fn placement_and_reopen() -> Result<()> {
    let (_dir, layout) = fixture()?;
    let mut owner = layout.open()?;
    let rows: Vec<_> = (0..32).flat_map(|id| [row(id, -1), row(id, 0)]).collect();
    let mut expected = BTreeMap::<ShardRoute, Vec<Row>>::new();
    for r in &rows {
        expected.entry(owner.route(r)?).or_default().push(r.clone());
    }
    assert_eq!(expected.len(), 6);
    assert_eq!(
        (0..8)
            .map(|id| owner.slot(&row(id, 0)).unwrap())
            .collect::<Vec<_>>(),
        [2, 0, 1, 0, 2, 1, 2, 2]
    );
    assert_eq!(
        owner
            .slots
            .iter()
            .map(|(_, a)| u128::from_be_bytes(a.definition.table_id))
            .collect::<Vec<_>>(),
        [
            0x91ba_6c64_d4e9_a701_233a_40d5_9ea2_868f,
            0xa779_e155_aa92_e4a1_aaf1_fd59_07ec_085b,
            0x1e04_4d4e_b8ef_0866_5c13_7083_6e78_841f,
        ]
    );
    for workers in [1, 2, 64] {
        let answers = owner.append(
            Batch::durable(rows.clone()),
            NonZeroUsize::new(workers).unwrap(),
        )?;
        assert_eq!(answers.len(), 6);
        for (answer, route) in answers.into_iter().zip(expected.keys()) {
            assert_eq!(answer.route, *route);
            answer.result?;
        }
    }
    drop(owner);
    let reopened = layout.open()?;
    for (route, group) in expected {
        let file = reopened.slots[route.shard]
            .0
            .open_partition(route.partition)?;
        let guard = file.snapshot()?;
        let actual = file
            .read(&guard, &Query::all(file.schema()))?
            .collect::<Result<Vec<_>>>()?;
        assert_eq!(
            actual,
            group
                .into_iter()
                .flat_map(|r| std::iter::repeat_n(r, 3))
                .collect::<Vec<_>>()
        );
    }
    Ok(())
}

#[test]
fn mixed_input_keeps_physical_positions_within_each_file() -> Result<()> {
    let (_dir, layout) = fixture()?;
    let mut owner = layout.open()?;
    let rows = [7, 3, 5, 0, 2, 1, 6, 4].map(|id| row(id, 0));
    let outcomes = owner.append(Batch::durable(rows.to_vec()), NonZeroUsize::MAX)?;
    for outcome in outcomes {
        outcome.result?;
        let file = owner.slots[outcome.route.shard]
            .0
            .open_partition(outcome.route.partition)?;
        let guard = file.snapshot()?;
        let mut next = 0;
        for r in &rows {
            if owner.route(r)? == outcome.route {
                let key = file.encode_key(r)?;
                let hit = file.get(&guard, &key)?.unwrap();
                assert_eq!(hit.version.op_index, next);
                next += 1;
            }
        }
        assert!(next >= 2);
    }
    Ok(())
}

#[test]
fn placement_rejects_bad_layout_and_changed_contract() -> Result<()> {
    let (_dir, layout) = fixture()?;
    let paths = layout
        .settings()
        .iter()
        .map(|s| s.root.clone())
        .collect::<Vec<_>>();
    let build =
        |paths: &[PathBuf], fields: &[u32]| ShardLayout::new(paths, [42; 16], &schema(), 2, fields);
    for ids in [&[][..], &[1, 1], &[2], &[4], &[1, 2, 3, 4]] {
        assert!(matches!(build(&paths, ids), Err(Error::InvalidSchema)));
    }
    let mut invalid = schema();
    invalid.key_fields.pop();
    assert!(matches!(
        ShardLayout::new(&paths, [42; 16], &invalid, 2, &[3]),
        Err(Error::InvalidSchema)
    ));
    for paths in [
        vec![],
        vec![paths[0].clone(); 2],
        vec![paths[0].clone(); 65],
    ] {
        assert!(matches!(build(&paths, &[1]), Err(Error::InvalidSchema)));
    }
    let mut swapped = paths.clone();
    swapped.swap(0, 2);
    for changed in [
        build(&paths, &[1, 3])?,
        build(&paths[..2], &[3, 1])?,
        build(&swapped, &[3, 1])?,
    ] {
        assert!(matches!(changed.open(), Err(Error::ContractMismatch)));
    }
    Ok(())
}

#[test]
fn preflight_prevents_partial_publication_on_malformed_requests_and_files() -> Result<()> {
    let (_dir, layout) = fixture()?;
    let mut owner = layout.open()?;
    let send =
        |owner: &mut ShardedTable, rows| owner.append(Batch::durable(rows), NonZeroUsize::MAX);
    assert!(send(&mut owner, vec![]).is_err());
    assert!(matches!(
        send(&mut owner, vec![vec![]; data::MAX_CELLS / 3 + 1]),
        Err(Error::Backpressure)
    ));
    for bad in [
        vec![],
        vec![Cell::U64(0), Cell::I64(0)],
        vec![Cell::U64(0), Cell::Null, Cell::U64(7)],
    ] {
        assert!(owner.route(&bad).is_err());
        assert!(send(&mut owner, vec![row(1, 0), bad]).is_err());
    }
    let mut extra = row(0, 0);
    extra.push(Cell::U64(1));
    assert!(send(&mut owner, vec![row(1, 0), extra]).is_err());
    let first = &layout.settings()[0].root;
    assert!(!first.join("1970").exists());
    send(&mut owner, vec![row(0, 0)])?.pop().unwrap().result?;
    let late = layout.settings()[2].root.join("1970/01/01.mpart");
    let original = fs::read(&late)?;
    fs::create_dir_all(first.join("1970/01"))?;
    let early = first.join("1970/01/01.mpart");
    fs::rename(&late, &early)?;
    assert!(matches!(
        send(&mut owner, vec![row(0, 0), row(1, 0)]),
        Err(Error::ContractMismatch)
    ));
    assert_eq!(fs::read(&early)?, original);
    assert!(!late.exists());
    fs::rename(&early, &late)?;
    let held = owner.slots[2].0.open_partition(19_700_101)?;
    let mut results = send(&mut owner, vec![row(0, 0), row(1, 0)])?;
    assert_eq!(results.len(), 2);
    assert!(matches!(
        results.pop().unwrap().result,
        Err(Error::Conflict)
    ));
    assert_eq!(results.pop().unwrap().result?, 1);
    assert_eq!(fs::read(&late)?, original);
    assert!(early.exists());
    assert!(matches!(
        send(&mut owner, vec![row(0, 0)])?[0].result,
        Err(Error::Conflict)
    ));
    drop(held);

    // Both read-only probes succeed. Only the worker's exclusive open fails.
    let mut options = owner.slots[2].1.definition.options(19_700_101)?;
    options.storage.read_only = true;
    let shared = Local.open_file(&late, &options)?;
    for (table, active) in [&owner.slots[0], &owner.slots[2]] {
        assert!(!table.preflight(active, 19_700_101)??);
    }
    let mut outcomes = send(&mut owner, vec![row(0, 0), row(3, 0)])?.into_iter();
    let first = outcomes.next().unwrap();
    assert_eq!((first.route.shard, first.result?), (0, 2));
    let second = outcomes.next().unwrap();
    assert_eq!(second.route.shard, 2);
    assert!(matches!(second.result, Err(Error::Conflict)));
    assert!(outcomes.next().is_none());
    drop(shared);
    drop(owner);
    let reopened = layout.open()?;
    for (slot, expected) in [(0, vec![row(1, 0), row(3, 0)]), (2, vec![row(0, 0)])] {
        let file = reopened.slots[slot].0.open_partition(19_700_101)?;
        let guard = file.snapshot()?;
        let rows = file
            .read(&guard, &Query::all(file.schema()))?
            .collect::<Result<Vec<_>>>()?;
        assert_eq!(rows, expected);
    }
    assert_eq!(fs::read(&late)?, original);
    Ok(())
}

#[test]
fn dispatch_uses_independent_lanes_and_covers_each_slot_once() {
    let mut results = vec![];
    dispatch(
        &[0, 1, 2, 3, 4],
        NonZeroUsize::new(2).unwrap(),
        &mut results,
        |task, out| {
            out.push((*task, thread::current().id()));
        },
    );
    results.sort_by_key(|r| r.0);
    assert_ne!(results[0].1, results[1].1);
    assert_eq!(
        results.into_iter().map(|r| r.0).collect::<Vec<_>>(),
        [0, 1, 2, 3, 4]
    );
}

#[test]
#[should_panic(expected = "injected shard worker panic")]
fn worker_panics_reach_the_caller() {
    dispatch(
        &[0, 1],
        NonZeroUsize::new(2).unwrap(),
        &mut Vec::<u32>::new(),
        |task, _| {
            assert_eq!(*task, 0, "injected shard worker panic");
        },
    );
}

#[test]
fn aggregate_byte_budget_rejects_before_creating_either_file() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let paths = [dir.path().to_owned()];
    let mut record = schema();
    let mut payload = record.fields[0].clone();
    payload.id = 4;
    payload.name = "payload".into();
    payload.data_type.name = "binary".into();
    record.fields.push(payload);
    assert!(matches!(
        ShardLayout::new(&paths, [42; 16], &record, 1, &[3]),
        Err(Error::InvalidSchema)
    ));
    let layout = ShardLayout::new(&paths, [42; 16], &record, 2, &[3])?;
    Local.create(&layout.settings()[0])?;
    let mut owner = layout.open()?;
    let inputs = [-1, 0]
        .into_iter()
        .map(|ns| {
            let mut r = row(1, ns);
            r.push(Cell::Binary(vec![0; data::MAX_BYTES / 2]));
            r
        })
        .collect();
    assert!(matches!(
        owner.append(Batch::durable(inputs), NonZeroUsize::MIN),
        Err(Error::Backpressure)
    ));
    for year in ["1969", "1970"] {
        assert!(!dir.path().join(year).exists());
    }
    Ok(())
}
