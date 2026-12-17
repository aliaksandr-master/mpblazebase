use super::*;
use crate::engine::tests::trades;

const ID: [u8; 16] = [42; 16];

fn schema() -> Record {
    let mut schema = trades::options().schema;
    let clock = &mut schema.fields[1];
    clock.id = 7;
    clock.name = "event_time".into();
    clock.data_type = DataType {
        name: "timestamp".into(),
        parameters: vec!["ns".into()],
    };
    clock.codecs.push("raw".into());
    schema.key_fields.push(7);
    schema
}

#[test]
fn regenerates_the_same_contract_and_preserves_original_source() -> Result<()> {
    let mut record = schema();
    record.name = "Trade \"#\"\n[limits]".into();
    record.fields.push(Field {
        id: u32::MAX,
        name: "amount".into(),
        data_type: DataType {
            name: "decimal".into(),
            parameters: vec!["38".into()],
        },
        nullable: true,
        codecs: Vec::new(),
        historical_default: None,
    });
    let expected = Header::requested(&FileOptions::append_only(ID, 1, record.clone()))?;
    let generated = Settings::daily("trades", ID, record, 7)?;
    let definition = parse(&generated)?;
    assert_eq!(generated.version, 1);
    assert_eq!(definition.index, 1);
    assert_eq!(definition.field, 7);
    assert_eq!(definition.table_id, ID);
    assert_eq!(definition.schema, expected.schema);
    assert_eq!(definition.max_rows, 1_000_000);
    assert_eq!(definition.ignored_hints, Vec::<String>::new());
    let regenerated = Settings::daily("elsewhere", ID, definition.schema, 7)?;
    assert_eq!(regenerated.toml, generated.toml);

    let mut source = generated
        .toml
        .replace("generation = 1", "generation = 42")
        .replace("max_rows = 1000000", "max_rows = 1");
    source.push_str("\n[hints]\ncache_pages = 9 # optional\n[ hints.future ]\nmode = 'auto'\n");
    let (loaded, definition) = Settings::from_toml(generated.root.clone(), source.clone())?;
    assert_eq!(loaded.version, 42);
    assert_eq!(loaded.toml, source);
    assert_eq!(loaded.root, generated.root);
    assert_eq!(definition.max_rows, 1);
    assert_eq!(definition.ignored_hints, ["cache_pages", "future"]);
    assert_eq!(definition.schema, expected.schema);
    Ok(())
}

#[test]
fn routing_requires_a_non_nullable_timestamp_key_with_a_writable_header() {
    for field in [1, 999] {
        assert!(matches!(
            Settings::daily(".", ID, schema(), field),
            Err(Error::InvalidSchema)
        ));
    }
    let mut not_key = schema();
    not_key.key_fields.pop();
    let mut nullable = schema();
    nullable.fields[1].nullable = true;
    let mut milliseconds = schema();
    milliseconds.fields[1].data_type.parameters[0] = "ms".into();
    let mut descending = schema();
    descending.sort_key[0].direction = Direction::Descending;
    let mut too_large = schema();
    too_large.name = "x".repeat(1024 * 1024);
    let mut version = schema();
    version.version = u64::MAX;
    for record in [
        not_key,
        nullable,
        milliseconds,
        descending,
        too_large,
        version,
    ] {
        assert!(Settings::daily(".", ID, record, 7).is_err());
    }
}

#[test]
fn config_size_applies_to_escaped_output_and_precedes_parsing() -> Result<()> {
    let mut record = schema();
    record.name = "\0".repeat(800_000);
    Definition::new(ID, record.clone(), 7, FileMode::AppendOnly)?;
    assert!(matches!(
        Settings::daily(".", ID, record, 7),
        Err(Error::Unsupported)
    ));
    let mut source = Settings::daily(".", ID, schema(), 7)?.toml;
    source.push('#');
    source.extend(std::iter::repeat_n('x', MAX_CONFIG_BYTES - source.len()));
    decode(&source)?;
    source.push_str("\n[");
    assert!(matches!(decode(&source), Err(Error::Unsupported)));
    Ok(())
}

#[test]
fn changing_the_clock_to_another_valid_key_invalidates_the_route() -> Result<()> {
    let mut record = schema();
    record.fields[0].data_type = DataType {
        name: "timestamp".into(),
        parameters: vec!["ns".into()],
    };
    let mut settings = Settings::daily(".", ID, record, 7)?;
    settings.toml = settings
        .toml
        .replace("partition_field = 7", "partition_field = 1");
    assert!(matches!(parse(&settings), Err(Error::ContractMismatch)));
    Ok(())
}

#[test]
fn required_settings_reject_unknown_keys_and_unsupported_profiles() -> Result<()> {
    let settings = Settings::daily(".", ID, schema(), 7)?;
    for section in [
        "",
        "[table]",
        "[schema]",
        "[[schema.fields]]",
        "[storage]",
        "[limits]",
    ] {
        let insertion = format!("{section}\nfuture = true\n");
        let candidate = settings.toml.replacen(section, &insertion, 1);
        assert!(
            matches!(
                Settings::from_toml(".".into(), candidate),
                Err(Error::Unsupported)
            ),
            "{section}"
        );
    }
    for (before, after) in [
        ("{year}/{month}/{day}.mpart", "../outside"),
        ("UTC", "local"),
        ("unit = \"ns\"", "unit = \"ms\""),
        ("local", "remote"),
        ("positioned", "mapped"),
        ("append-only", "replace"),
        ("compression = \"raw\"", "compression = \"auto\""),
        ("strict", "relaxed"),
        ("multi_process = false", "multi_process = true"),
    ] {
        let candidate = settings.toml.replacen(before, after, 1);
        assert!(
            matches!(
                Settings::from_toml(".".into(), candidate),
                Err(Error::Unsupported)
            ),
            "{before}"
        );
    }
    Ok(())
}

#[test]
fn malformed_or_inconsistent_sources_fail_closed() -> Result<()> {
    let mut settings = Settings::daily(".", ID, schema(), 7)?;
    settings.version = 2;
    assert!(matches!(parse(&settings), Err(Error::ContractMismatch)));
    for (before, after) in [
        ("generation = 1", "generation = 0"),
        ("generation = 1", "generation = -1"),
        ("generation = 1", "generation = 1\ngeneration = 1"),
        ("generation = 1", "generation = 1\nhints = 0"),
        ("[table]", "[table"),
        ("[table]", "table = 1"),
        ("2a2a", "bg"),
        ("2a2a", "2a"),
        ("2a2a", "abcd"),
        ("partition_field = 7", "partition_field = 4294967296"),
        ("partition_field = 7", "partition_field = 0.1"),
        ("schema_hash = \"", "schema_hash = \"0"),
        ("contract_hash = \"", "contract_hash = \"0"),
        ("max_rows = 1000000", "max_rows = 1000001"),
        ("max_rows = 1000000", "max_rows = 0"),
        ("max_rows = 1000000", ""),
        ("nullable = false", "nullable = 1"),
        ("codecs = []", "codecs = [1]"),
        ("parameters = []", "parameters = true"),
        ("event_time", "other_time"),
        ("key_fields = [1, 7]", "key_fields = [7, 1]"),
        ("sort_ascending = [1]", "sort_ascending = [-1]"),
        ("[[schema.fields]]", "[[schema.future]]"),
    ] {
        let candidate = settings.toml.replacen(before, after, 1);
        assert!(
            Settings::from_toml(".".into(), candidate).is_err(),
            "{before} -> {after}"
        );
    }
    let (prefix, _) = settings.toml.split_once("[[schema.fields]]").unwrap();
    let candidate = format!("{prefix}fields = [1]\n[limits]\nmax_rows = 5");
    assert!(matches!(
        Settings::from_toml(".".into(), candidate),
        Err(Error::InvalidSchema)
    ));
    Ok(())
}

#[test]
fn every_generated_property_is_required_and_typed() -> Result<()> {
    fn select<'a>(doc: &'a mut DocumentMut, section: &str) -> &'a mut Table {
        match section {
            "" => doc.as_table_mut(),
            "fields" => doc["schema"]["fields"][0].as_table_mut().unwrap(),
            _ => doc[section].as_table_mut().unwrap(),
        }
    }
    let source = Settings::daily(".", ID, schema(), 7)?.toml;
    let original = source.parse::<DocumentMut>().unwrap();
    for section in ["", "table", "storage", "limits", "schema", "fields"] {
        let mut template = original.clone();
        for (key, _) in select(&mut template, section).iter() {
            for remove in [true, false] {
                let mut changed = original.clone();
                let table = select(&mut changed, section);
                if remove {
                    table.remove(key);
                } else {
                    table.insert(key, value(1.25));
                }
                assert!(decode(&changed.to_string()).is_err(), "{section}.{key}");
            }
        }
    }
    for (from, to) in [
        ("key_fields = [1, 7]", "key_fields = [true]"),
        ("parameters = []", "parameters = [1]"),
    ] {
        assert!(decode(&source.replace(from, to)).is_err());
    }
    Ok(())
}
