//! Shared inputs for generation and execution in the Rust consumer.
use mpblaze_base::{
    accelerators::FileOptions,
    engine::{Cell, Row},
    schema::{DataType, Direction, Field, Record, SortKey},
};

pub const SOURCE: &str = r#"generation = 1

[views.above_price]
parameters = { minimum = "decimal(20,4)" }
select = ["trade_id", "price"]
filter = "price > :minimum"

[views.totals]
select = ["sum(price)", "open(price, ts)", "close(price, ts)", "count(*)", "high(price)", "low(price)"]
group_by = ["venue"]
order = ["ts", "trade_id"]

[views.unused]
select = ["venue"]
"#;

pub const UNIT: i128 = 10_000;

pub fn options() -> FileOptions {
    let field = |id, name: &str, ty: &str, parameters, nullable| Field {
        id,
        name: name.into(),
        data_type: DataType {
            name: ty.into(),
            parameters,
        },
        nullable,
        historical_default: None,
        codecs: vec![],
    };
    FileOptions::append_only(
        [42; 16],
        7,
        Record {
            name: "Quote".into(),
            version: 1,
            fields: vec![
                field(1, "trade_id", "u64", vec![], false),
                field(2, "price", "decimal", vec!["4".into()], true),
                field(3, "venue", "u64", vec![], false),
                field(4, "ts", "timestamp", vec!["ns".into()], false),
            ],
            key_fields: vec![1],
            sort_key: vec![SortKey {
                field: 1,
                direction: Direction::Ascending,
            }],
            revision_field: None,
            schema_hash: vec![],
            contract_hash: vec![],
        },
    )
}

pub fn quote(id: u64, coefficient: Option<i128>) -> Row {
    vec![
        Cell::U64(id),
        coefficient.map_or(Cell::Null, Cell::I128),
        Cell::U64(7),
        Cell::I64(15),
    ]
}
