use super::*;
use crate::{
    accelerators::{FileFactory, IndexedReader},
    concurrency::Snapshots,
    engine::{Local, tests::trades},
    query::{Query, Reader},
    write::{Batch, Writer},
};
use std::sync::atomic::Ordering;

#[test]
fn interrupted_writes_and_syncs_fence_and_reopen_without_losing_base_rows() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut options = trades::options();
    options.enable_compaction()?;
    let order = &options.schema.sort_key;
    let row = trades::trade(2, 20);
    for shorten in [false, true] {
        let steps = if shorten { 5 } else { 4 };
        for step in 1..=steps {
            let path = dir.path().join(format!("failure-{shorten}-{step}"));
            let file = Local.create_file(&path, &options)?;
            file.accept(Batch::durable(vec![row.clone()]))?;
            let guard = file.snapshot()?;
            if shorten {
                file.build_projection(&guard, "longer", order)?;
            }
            file.state()?
                .disk
                .file
                .fail_step
                .store(step, Ordering::Relaxed);
            assert!(matches!(
                file.build_projection(&guard, "p", order),
                Err(Error::Io(_))
            ));
            assert!(matches!(
                file.build_projection(&guard, "p", order),
                Err(Error::UnknownOutcome)
            ));
            assert!(matches!(
                file.accept(Batch::durable(vec![row.clone()])),
                Err(Error::UnknownOutcome)
            ));
            drop(file);

            let reopened = Local.open_file(&path, &options)?;
            let snapshot = reopened.snapshot()?;
            let query = Query::all(reopened.schema());
            assert_eq!(
                reopened
                    .read(&snapshot, &query)?
                    .collect::<Result<Vec<_>>>()?,
                std::slice::from_ref(&row)
            );
            if step == steps {
                // All writes completed before the lost barrier response.
                assert_eq!(reopened.indexes(&snapshot)?.projections[0].name, "p");
            }
            reopened.build_projection(&snapshot, "p", order)?;
            assert_eq!(reopened.indexes(&snapshot)?.projections[0].name, "p");
            assert_eq!(reopened.accept(Batch::durable(vec![row.clone()]))?, 2);
        }
    }
    Ok(())
}
