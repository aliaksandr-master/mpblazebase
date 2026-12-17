// Shared schema and inputs for the durable trade example.
use mpblaze_base::{
    accelerators::{Column, ColumnarBatch, FileOptions, Values},
    engine::{Cell, Row},
    schema::{DataType, Direction, Field, Record, SortKey},
};

#[must_use]
pub fn options() -> FileOptions {
    let field = |id, name: &str, ty: &str| Field {
        id,
        name: name.into(),
        data_type: DataType {
            name: ty.into(),
            parameters: Vec::new(),
        },
        nullable: false,
        codecs: Vec::new(),
        historical_default: None,
    };
    FileOptions::append_only(
        [42; 16],
        7,
        Record {
            name: "Trade".into(),
            version: 1,
            fields: vec![field(1, "trade_id", "u64"), field(2, "price_ticks", "i64")],
            key_fields: vec![1],
            sort_key: vec![SortKey {
                field: 1,
                direction: Direction::Ascending,
            }],
            revision_field: None,
            schema_hash: Vec::new(),
            contract_hash: Vec::new(),
        },
    )
}

#[must_use]
pub fn trade(id: u64, price: i64) -> Row {
    vec![Cell::U64(id), Cell::I64(price)]
}

#[must_use]
pub fn columns<'a>(ids: &'a [u64], prices: &'a [i64]) -> ColumnarBatch<'a> {
    ColumnarBatch {
        rows: ids.len(),
        columns: vec![
            Column {
                field: 1,
                values: Values::U64(ids),
                validity: None,
            },
            Column {
                field: 2,
                values: Values::I64(prices),
                validity: None,
            },
        ],
    }
}
