//! Ordered appends, overlapping history and a time filter on a non-identity field.
#[path = "selective/bench.rs"]
mod bench;
mod trades;

use mpblaze_base::{
    Error, Result,
    accelerators::{
        BatchCursor, Column, ColumnarWriter, FileFactory, FileOptions, IngestOrder, InsertOptions,
        MultiGet, Values,
    },
    concurrency::Snapshots,
    engine::{Cell, Guard, Local, Partition},
    query::Query,
    schema::{DataType, Direction, Field, SortKey},
    views::Expr,
    write::Batch,
};

fn data_type(name: &str) -> DataType {
    DataType {
        name: name.into(),
        parameters: Vec::new(),
    }
}

fn timestamp() -> DataType {
    DataType {
        name: "timestamp".into(),
        parameters: vec!["ns".into()],
    }
}

fn options() -> FileOptions {
    // Keep trade_id (1) as the sole identity and price_ticks (2) as the payload.
    let mut options = trades::options();
    let schema = &mut options.schema;
    for (id, name, data_type) in [(3, "venue", data_type("u8")), (4, "time", timestamp())] {
        schema.fields.push(Field {
            id,
            name: name.into(),
            data_type,
            nullable: false,
            codecs: Vec::new(),
            historical_default: None,
        });
    }
    schema.sort_key = [3, 4, 1]
        .map(|field| SortKey {
            field,
            direction: Direction::Ascending,
        })
        .into();
    options
}

fn populate(file: &Partition) -> Result<()> {
    for (order, venues, times, ids, prices) in [
        (
            IngestOrder::OrderedAppend,
            [1, 1],
            [10, 20],
            [7, 8],
            [100, 110],
        ),
        (
            IngestOrder::OrderedAppend,
            [2, 2],
            [15, 30],
            [9, 10],
            [200, 210],
        ),
        (IngestOrder::General, [2, 1], [25, 15], [11, 8], [205, 105]),
    ] {
        let mut batch = trades::columns(&ids, &prices);
        batch.columns.extend([
            Column {
                field: 3,
                values: Values::U8(&venues),
                validity: None,
            },
            Column {
                field: 4,
                values: Values::I64(&times),
                validity: None,
            },
        ]);
        let ticket = file.insert_columns(
            Batch::durable(vec![batch]),
            &InsertOptions {
                order,
                ..InsertOptions::default()
            },
        )?;
        let path = file.last_ingest_order()?;
        assert_eq!(path, Some(order));
        println!("ticket={ticket} last_ingest_order={path:?}");
    }
    Ok(())
}

fn time_window(start: i64, end: i64) -> Expr {
    let call = |name: &str, args| Expr::Call {
        function: name.into(),
        args,
        data_type: data_type("bool"),
    };
    let bound = |name, value: i64| {
        call(
            name,
            vec![
                Expr::Field {
                    id: 4,
                    data_type: timestamp(),
                },
                Expr::Literal {
                    value: value.to_le_bytes().to_vec(),
                    data_type: timestamp(),
                },
            ],
        )
    };
    call("and", vec![bound("ge", start), bound("lt", end)])
}

fn prices(file: &Partition, guard: &Guard<'_>, query: &Query) -> Result<(Vec<i64>, String)> {
    let mut cursor = file.cursor(guard, query, &[])?;
    let report = cursor
        .diagnostics()
        .first()
        .ok_or(Error::Corrupt)?
        .message
        .clone();
    let mut result = Vec::new();
    while let Some(batch) = cursor.next_batch()? {
        let [
            Column {
                field: 2,
                values: Values::I64(values),
                ..
            },
        ] = batch.data.columns.as_slice()
        else {
            return Err(Error::Corrupt);
        };
        result.extend_from_slice(values);
    }
    Ok((result, report))
}

fn main() -> Result<()> {
    if std::env::args().nth(1).as_deref() == Some("bench") {
        return bench::run();
    }
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("venues"), &options())?;
    populate(&file)?;
    let guard = file.snapshot()?;
    let key = |id| file.encode_key(&[Cell::U64(id)]);
    let results = file.multi_get(&guard, &[key(7)?, key(42)?, key(7)?])?;
    let [Ok(Some(first)), Ok(None), Ok(Some(last))] = results.as_slice() else {
        return Err(Error::Corrupt);
    };
    assert_eq!(first.row, last.row);
    assert_eq!(first.row[0], Cell::U64(7));
    println!(
        "multi_get [7, 42, 7] = [{:?}, missing, {:?}]",
        first.row, last.row
    );
    assert!(matches!(
        file.multi_get(&guard, &[key(8)?])?.as_slice(),
        [Err(Error::Conflict)]
    ));
    println!("multi_get [8] = [Conflict] (two visible rows)");

    let query = Query {
        projection: vec![2],
        filter: Some(time_window(15, 30)),
        ..Query::all(file.schema())
    };
    let (ticks, report) = prices(&file, &guard, &query)?;
    assert_eq!(ticks, [105, 110, 200, 205]);
    println!("time_ns=[15,30) prices={ticks:?} {report}");
    Ok(())
}
