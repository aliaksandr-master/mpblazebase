//! Run with cargo run --profile dist --example ttl.
use mpblaze_base::{
    Error, Result,
    compaction::ttl::recovery::{RecoveryControl, RestoreTarget},
    config::Settings,
    engine::{Cell, Local},
    query::{Table, TableFactory},
    write::{Batch, Writer},
};
use std::{num::NonZeroUsize, time::Instant};

pub mod trades;

fn main() -> Result<()> {
    const DAY: u64 = 19_700_101;
    const ROWS: u64 = 4096;
    let root = tempfile::tempdir()?;
    let mut spec = trades::options();
    let mut kind = spec.schema.fields[0].clone();
    kind.id = 3;
    kind.name = "kind".into();
    kind.data_type.name = "utf8".into();
    spec.schema.fields.push(kind);
    let time = &mut spec.schema.fields[1];
    time.name = "created_at".into();
    time.data_type.name = "timestamp".into();
    time.data_type.parameters = vec!["ns".into()];
    spec.schema.key_fields.push(time.id);
    let mut settings = Settings::daily(root.path(), spec.table_id, spec.schema, 2)?;
    settings.toml.push('\n');
    settings.toml.push_str(include_str!("ttl.toml"));
    let table = Local.create(&settings)?;
    let file = table.create_partition(&0_i64.to_le_bytes().to_vec())?;
    let rows = (0..ROWS)
        .map(|id| {
            let kind = if id % 2 == 0 { "trade" } else { "debug" };
            let mut row = trades::trade(id, 0);
            row.push(Cell::Utf8(kind.into()));
            row
        })
        .collect();
    file.accept(Batch::durable(rows))?;

    // Keep the handle open to run the same sweep synchronously.
    let start = Instant::now();
    file.run_ttl()?;
    let expiry = start.elapsed();
    let events = file.history(DAY, None, NonZeroUsize::MIN)?;
    let event = events.first().ok_or(Error::Corrupt)?;
    assert_eq!(event.deleted_rows, ROWS);
    let start = Instant::now();
    let report = file.restore(DAY, RestoreTarget::Operation(event.operation))?;
    let restore = start.elapsed();
    assert_eq!(report.restored, ROWS / 2);
    assert_eq!(report.skipped_unrecoverable, ROWS / 2);
    file.run_ttl()?;
    assert!(
        file.history(DAY, Some(event.operation), NonZeroUsize::MIN)?
            .is_empty()
    );
    println!(
        "expired={ROWS} retained_bytes={} restored={} expiry={expiry:?} restore={restore:?}",
        event.retained_bytes, report.restored
    );
    Ok(())
}
