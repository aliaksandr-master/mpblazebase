use super::*;
use serde_json::json;

fn fields() -> Vec<Field> {
    vec![
        Field::required("id", Type::U64),
        Field::required("active", Type::Bool),
        Field::optional("price", Type::F64),
        Field::optional("offset", Type::I64).nullable(),
        Field::optional(
            "venues",
            Type::Array(Box::new(Type::Object(vec![Field::required(
                "code",
                Type::String,
            )]))),
        )
        .nullable(),
    ]
}

const FIRST: &[u8] =
    br#"{"id":42,"active":true,"venues":[{"code":"x"}],"offset":null,"price":-0.0}"#;
const SECOND: &[u8] = br#"{"id":43,"active":false,"venues":[{"code":"x"},{"code":"z"}],"price":0}"#;
const MINIMAL: &[u8] = br#"{"id":0,"active":false}"#;

#[test]
fn rejects_ambiguous_schemas_and_paths() -> Result<()> {
    assert!(Schema::new(0, fields()).is_err());
    let mut deep = Type::Bool;
    for _ in 0..64 {
        deep = Type::Array(Box::new(deep));
    }
    for bad in [
        Field::optional("", Type::String),
        Field::optional("a.b", Type::I64),
        Field::optional("id", Type::Bool),
        Field::required("more", deep),
    ] {
        let mut invalid = fields();
        invalid.push(bad);
        assert!(Schema::new(1, invalid).is_err());
    }
    let schema = Schema::new(1, fields())?;
    for path in [
        "",
        "id.",
        "venues.x",
        "venues.0.missing",
        "venues.4294967296",
        "id.code",
    ] {
        assert!(schema.field_type(path).is_err());
    }
    assert_eq!(schema.field_type("venues.1.code")?, &Type::String);
    let temp = tempfile::tempdir()?;
    for indexes in [&["venues"][..], &["id", "id"], &["missing"]] {
        assert!(matches!(
            Collection::open(temp.path(), schema.clone(), indexes),
            Err(Error::InvalidSchema)
        ));
    }
    Ok(())
}

#[test]
fn strict_nested_json_and_numeric_bounds() -> Result<()> {
    let schema = Schema::new(1, fields())?;
    let row = schema.parse(
        br#"{"id":18446744073709551615,"active":false,"offset":-9223372036854775808,"price":0.25}"#,
    )?;
    assert_eq!(row["id"], json!(u64::MAX));
    assert_eq!(row["offset"], json!(i64::MIN));
    assert_eq!(row["price"], json!(0.25));
    assert!(
        schema
            .parse(br#"{"active":true,"id":1,"venues":null}"#)?
            .get("venues")
            .is_some_and(Value::is_null)
    );
    for raw in [
        "",
        "[]",
        "false",
        "{}",
        "null",
        r#"{"id":1,"active":false}{}"#,
        r#"{"id":-1,"active":false}"#,
        r#"{"id":1.0,"active":false}"#,
        r#"{"id":18446744073709551616,"active":false}"#,
        r#"{"id":1,"active":false,"offset":9223372036854775808}"#,
        r#"{"id":1,"active":false,"offset":-9223372036854775809}"#,
        r#"{"id":1,"active":false,"price":1e9999}"#,
        r#"{"id":1,"active":null}"#,
        r#"{"id":1,"active":"true"}"#,
        r#"{"id":1,"active":true,"id":2}"#,
        r#"{"id":1,"active":true,"other":2}"#,
        r#"{"id":1,"active":[]}"#,
        r#"{"id":1,"active":true,"venues":{}}"#,
        r#"{"id":1,"active":true,"venues":[null]}"#,
        r#"{"id":1,"active":true,"venues":[{}]}"#,
        r#"{"id":1,"active":true,"venues":[{"code":"a","other":1}]}"#,
        r#"{"id":1,"active":true,"venues":[{"code":"a","c\u006fde":"b"}]}"#,
    ] {
        assert!(
            matches!(schema.parse(raw.as_bytes()), Err(Error::InvalidSchema)),
            "{raw}"
        );
    }
    Ok(())
}

#[test]
fn atomic_batches_and_typed_index_equivalence() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("docs");
    let schema = Schema::new(1, fields())?;
    let indexes = ["venues.0.code", "offset", "active", "price"];
    let mut docs = Collection::open(&path, schema.clone(), &indexes)?;
    docs.write(&[Change::Put(b"b", SECOND), Change::Put(b"a", FIRST)])?;
    assert!(
        docs.write(&[Change::Delete(b"b"), Change::Put(b"a", b"{}")])
            .is_err()
    );
    assert!(docs.put(&[], MINIMAL).is_err());
    assert_eq!(docs.store().revision(), 1);
    assert_eq!(docs.store().get(b"b"), Some(SECOND));
    assert_eq!(docs.project(b"a", "offset")?, Some(&Value::Null));
    assert_eq!(docs.project(b"b", "offset")?, None);
    assert_eq!(docs.project(b"a", "venues.1.code")?, None);
    assert_eq!(docs.project(b"b", "venues.1.code")?, Some(&json!("z")));
    assert!(docs.project(b"missing", "extra").is_err());
    assert_eq!(docs.project(b"missing", "active")?, None);
    assert!(docs.filter("venues", &Value::Null).is_err());
    assert!(docs.filter("active", &json!(3)).is_err());

    let cases = [
        ("price", json!(0), vec![b"a".to_vec(), b"b".to_vec()]),
        (
            "venues.0.code",
            json!("x"),
            vec![b"a".to_vec(), b"b".to_vec()],
        ),
        ("venues.0.code", json!("y"), vec![]),
        ("offset", Value::Null, vec![b"a".to_vec()]),
        ("active", json!(false), vec![b"b".to_vec()]),
    ];
    for (name, value, expected) in &cases {
        assert_eq!(&docs.filter(name, value)?, expected);
    }
    drop(docs);
    assert!(Store::open(&path).is_err());
    let scan = Collection::open(&path, schema.clone(), &[])?;
    for (name, value, expected) in &cases {
        assert_eq!(&scan.filter(name, value)?, expected);
    }
    drop(scan);
    let mut reopened = Collection::open(&path, schema.clone(), &indexes)?;
    reopened.put(b"a", MINIMAL)?;
    assert_eq!(
        reopened.filter("venues.0.code", &json!("x"))?,
        vec![b"b".to_vec()]
    );
    reopened.delete(b"b")?;
    assert_eq!(reopened.filter("price", &json!(0.0))?, Vec::<Key>::new());
    drop(reopened);
    let final_view = Collection::open(&path, schema, &indexes)?;
    assert_eq!(final_view.get(b"a"), Some(&json!({"id":0,"active":false})));
    assert_eq!(final_view.get(b"b"), None);
    assert_eq!(final_view.store().len(), 1);
    Ok(())
}

#[test]
fn migrate_widens_nested_schema_and_leaves_prior_source_intact() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let old = temp.path().join("v1");
    let new = temp.path().join("v2");
    let schema = Schema::new(1, fields())?;
    let mut docs = Collection::open(&old, schema.clone(), &[])?;
    docs.put(b"a", FIRST)?;
    assert!(docs.migrate(&new, schema.clone(), &[]).is_err());
    for field in [
        Field::required("new", Type::Bool),
        Field::optional("new", Type::Bool),
    ] {
        let mut changed = fields();
        if field.optional {
            changed[0].kind = Type::I64;
        }
        changed.push(field);
        assert!(docs.migrate(&new, Schema::new(2, changed)?, &[]).is_err());
    }
    let mut evolved = fields();
    evolved[4].kind = Type::Array(Box::new(Type::Object(vec![
        Field::required("code", Type::String).nullable(),
        Field::optional("description", Type::String),
    ])));
    evolved.reverse();
    evolved.push(Field::optional("title", Type::String).nullable());
    let v2 = Schema::new(2, evolved)?;
    let mut migrated = docs.migrate(&new, v2.clone(), &["title"])?;
    assert_eq!(migrated.schema().version(), 2);
    assert_eq!(migrated.get(b"a"), docs.get(b"a"));
    migrated.put(
        b"b",
        br#"{"id":2,"active":true,"title":"new","venues":[{"code":null,"description":"venue"}]}"#,
    )?;
    drop(migrated);
    assert!(matches!(
        docs.migrate(&new, v2.clone(), &[]),
        Err(Error::Conflict)
    ));
    drop(docs);
    assert!(Collection::open(&old, v2.clone(), &[]).is_err());
    let mut reversed = fields();
    reversed.reverse();
    assert_eq!(
        Collection::open(&old, Schema::new(1, reversed)?, &[])?
            .store()
            .len(),
        1
    );
    let reopened = Collection::open(&new, v2, &["title"])?;
    assert_eq!(
        reopened.project(b"b", "venues.0.description")?,
        Some(&json!("venue"))
    );
    assert_eq!(
        reopened.filter("title", &json!("new"))?,
        vec![b"b".to_vec()]
    );
    Ok(())
}

#[test]
fn evolution_must_cover_all_prior_values_even_for_empty_sources() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let docs = Collection::open(temp.path().join("old"), Schema::new(1, fields())?, &[])?;
    let path = temp.path().join("new");
    for replacement in [
        Field::required("offset", Type::I64).nullable(),
        Field::optional("offset", Type::I64),
        Field::optional("renamed", Type::I64).nullable(),
    ] {
        let mut changed = fields();
        changed[3] = replacement;
        assert!(matches!(
            docs.migrate(&path, Schema::new(2, changed)?, &[]),
            Err(Error::ContractMismatch)
        ));
    }
    let migrated = docs.migrate(&path, Schema::new(2, fields())?, &[])?;
    assert_eq!(migrated.store().revision(), 0);
    Ok(())
}

#[test]
fn recovery_revalidates_committed_json() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let schema = Schema::new(1, fields())?;
    Store::open_bound(temp.path(), &schema.descriptor())?.put(b"bad", b"{}")?;
    assert!(matches!(
        Collection::open(temp.path(), schema, &[]),
        Err(Error::Corrupt)
    ));
    Ok(())
}

#[test]
fn malformed_member_names_and_failed_storage_leave_indexes_unchanged() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path();
    let schema = Schema::new(1, fields())?;
    let mut docs = Collection::open(path, schema.clone(), &["active"])?;
    docs.put(b"a", FIRST)?;
    assert!(matches!(
        docs.filter("venues.invalid.code", &json!("x")),
        Err(Error::InvalidSchema)
    ));
    for broken in [
        br#"{"id":2,"active":true,"\uZZZZ":null}"#.as_slice(),
        br#"{"id":2,"active":true,42:"value"}"#,
    ] {
        assert!(matches!(docs.put(b"a", broken), Err(Error::InvalidSchema)));
    }
    assert!(docs.migrate(path, Schema::new(2, fields())?, &[]).is_err());
    std::fs::create_dir(path.join("HEAD.next"))?;
    assert!(docs.store.compact().is_err());
    assert!(matches!(docs.put(b"a", SECOND), Err(Error::UnknownOutcome)));
    assert_eq!(docs.filter("active", &json!(true))?, vec![b"a".to_vec()]);
    drop(docs);
    let reopened = Collection::open(path, schema, &["active"])?;
    assert_eq!(reopened.store().get(b"a"), Some(FIRST));
    Ok(())
}
