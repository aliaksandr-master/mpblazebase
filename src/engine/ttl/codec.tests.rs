use super::super::{
    tests::{options, row},
    *,
};
use crate::{
    compaction::ttl::{Deadline, DeleteSelector, Interval, IntervalUnit, Recovery},
    engine::{Cell, tests::trades},
    schema::Field,
    views::Expr,
};
use std::num::NonZeroU64;

fn comparison(function: &str) -> Expr {
    Expr::Call {
        function: function.into(),
        args: vec![
            Expr::Field {
                id: 2,
                data_type: policy::ty("i64"),
            },
            policy::literal_int(0),
        ],
        data_type: policy::ty("bool"),
    }
}

fn timestamp() -> Expr {
    Expr::Field {
        id: 3,
        data_type: policy::ty("timestamp"),
    }
}

fn timed(expression: Expr, interval: Option<Interval>, operator: &str) -> Rule {
    Rule::Delete {
        deadline: Deadline {
            expression,
            interval,
        },
        filter: Some(comparison(operator)),
    }
}

fn timed_schema() -> Record {
    let mut schema = trades::options().schema;
    schema.fields.push(Field {
        id: 3,
        name: "created_at".into(),
        data_type: policy::ty("timestamp"),
        ..schema.fields[1].clone()
    });
    schema
}

#[test]
fn interval_tags_and_protection_survive_rule_round_trip() -> Result<()> {
    use IntervalUnit::{
        Day, Hour, Microsecond, Millisecond, Minute, Month, Nanosecond, Quarter, Second, Week, Year,
    };
    let schema = timed_schema();
    for (tag, unit, function) in [
        (1, Nanosecond, "ttl_add_nanosecond"),
        (2, Microsecond, "ttl_add_microsecond"),
        (3, Millisecond, "ttl_add_millisecond"),
        (4, Second, "ttl_add_second"),
        (5, Minute, "ttl_add_minute"),
        (6, Hour, "ttl_add_hour"),
        (7, Day, "ttl_add_day"),
        (8, Week, "ttl_add_week"),
        (9, Month, "ttl_add_month"),
        (10, Quarter, "ttl_add_quarter"),
        (11, Year, "addYears"),
    ] {
        let rule = timed(timestamp(), Some(Interval { amount: -1, unit }), "<");
        let equivalent = timed(
            Expr::Call {
                function: function.into(),
                args: vec![timestamp(), policy::literal_int(-1)],
                data_type: policy::ty("timestamp"),
            },
            None,
            "LT",
        );
        let ledger = Ledger {
            rules: vec![rule],
            ..Ledger::default()
        };
        let mut bytes = codec::encode(&ledger)?;
        let decoded = codec::decode(&schema, &bytes)?;
        assert_eq!(codec::encode(&decoded)?, bytes);
        assert_eq!(
            rules::identity(&decoded.rules[0])?,
            rules::identity(&equivalent)?
        );
        // Skip the owner flag, policy revision, rule count and delete tag.
        let mut input = codec::Input(&bytes[14..]);
        assert_eq!(input.byte()?, 0);
        assert_eq!(input.string()?, "timestamp");
        assert_eq!(input.list(64, codec::Input::string)?, ["ns"]);
        assert_eq!(input.u32()?, 3);
        let offset = bytes.len() - input.0.len();
        assert_eq!(input.byte()?, tag);
        assert_eq!(input.i64()?, -1);
        bytes[offset] = 12;
        assert!(matches!(
            codec::decode(&schema, &bytes),
            Err(Error::Corrupt)
        ));
    }
    Ok(())
}

#[test]
fn protection_normalizes_only_equivalent_comparisons() -> Result<()> {
    let mut distinct = std::collections::HashSet::new();
    for (symbol, alias) in [
        ("=", "EQ"),
        ("!=", "NE"),
        ("<", "LT"),
        ("<=", "LE"),
        (">", "GT"),
        (">=", "GE"),
    ] {
        let id = rules::identity(&Rule::DeleteWhere(comparison(symbol)))?;
        assert_eq!(id, rules::identity(&Rule::DeleteWhere(comparison(alias)))?);
        assert!(distinct.insert(id));
    }
    Ok(())
}

#[test]
fn unknown_tags_invalid_lengths_and_unbound_actions_fail_closed() -> Result<()> {
    let mut out = codec::Out::default();
    if usize::BITS > 32 {
        assert!(matches!(out.count(usize::MAX), Err(Error::Backpressure)));
    }
    for rule in [
        Rule::DeleteWhere(Expr::Parameter("price".into())),
        Rule::ToDisk {
            deadline: Deadline {
                expression: timestamp(),
                interval: None,
            },
            name: "archive".into(),
        },
    ] {
        assert!(matches!(rules::identity(&rule), Err(Error::Unsupported)));
        assert!(matches!(
            rules::write(&mut out, &rule),
            Err(Error::Unsupported)
        ));
    }
    for bytes in [
        &[4][..],                                          // Unknown action.
        &[0, 3, 0, 0, 0, 0, 0, 0, 0, 0],                   // Unknown expression with an empty type.
        &[2, 1, 0, 0, 0, b'x', 0, 0, 0, 0, 0, 0, 0, 0, 2], // Unknown selector.
        &[2, 1, 0, 0, 0, 255],                             // Invalid UTF-8.
    ] {
        assert!(matches!(
            rules::read(&mut codec::Input(bytes)),
            Err(Error::Corrupt)
        ));
    }
    for bytes in [&[2, 0, 0, 0, 1, 2][..], &[1, 0, 0, 0]] {
        assert!(matches!(
            codec::Input(bytes).list(1, codec::Input::byte),
            Err(Error::Corrupt)
        ));
    }
    let mut expr = comparison("lt");
    for _ in 0..64 {
        expr = Expr::Call {
            function: "not".into(),
            args: vec![expr],
            data_type: policy::ty("bool"),
        };
    }
    let bytes = codec::encode(&Ledger {
        rules: vec![Rule::DeleteWhere(expr)],
        ..Ledger::default()
    })?;
    assert!(matches!(
        rules::read(&mut codec::Input(&bytes[13..])),
        Err(Error::Corrupt)
    ));
    Ok(())
}

fn journal(schema: &Record) -> Result<Ledger> {
    let mut ledger = Ledger {
        revision: 1,
        rules: vec![
            Rule::DeleteWhere(comparison("lt")),
            Rule::NamedDelete {
                name: "negative".into(),
                selector: DeleteSelector::Where(comparison("lt")),
                recovery: Recovery::RetainFor(NonZeroU64::MIN),
            },
        ],
        ..Ledger::default()
    };
    let mut image = Image {
        rows: vec![row(1, -2, 3), row(2, -3, 4)],
        marks: vec![Mark::Put, Mark::Put],
        origins: vec![(1, 0), (1, 1)],
    };
    assert_eq!(ledger.expire(schema, &mut image, 2, 0)?.deleted, 2);
    assert_eq!(ledger.preview(schema, &image, 0)?, 0);
    Ok(ledger)
}

#[test]
fn journal_requires_complete_ordered_events_and_valid_references() -> Result<()> {
    let schema = options()?.schema;
    let bytes = codec::encode(&journal(&schema)?)?;
    let mut invalid = bytes.clone();
    invalid.push(0);
    assert!(matches!(
        codec::decode(&schema, &invalid),
        Err(Error::Corrupt)
    ));
    invalid[0] = 2;
    invalid.pop();
    assert!(matches!(
        codec::decode(&schema, &invalid),
        Err(Error::Corrupt)
    ));
    let reject = |case: &str, edit: fn(&mut Event)| -> Result<()> {
        let mut ledger = codec::decode(&schema, &bytes)?;
        edit(&mut ledger.events[0]);
        assert!(
            matches!(
                codec::decode(&schema, &codec::encode(&ledger)?),
                Err(Error::Corrupt)
            ),
            "{case}"
        );
        Ok(())
    };
    reject("zero sequence", |e| e.sequence = 0)?;
    reject("future policy", |e| e.policy_revision += 1)?;
    reject("no matches", |e| e.rules.clear())?;
    reject("duplicate rule", |e| e.rules[1].index = 0)?;
    reject("empty window", |e| e.rules[1].until = Some(e.published))?;
    reject("anonymous recovery", |e| e.rules[1].name = None)?;
    reject("no entries", |e| e.entries.clear())?;
    reject("zero origin", |e| e.entries[0].origin.0 = 0)?;
    reject("simultaneous origin", |e| {
        e.entries[0].origin.0 = e.sequence;
    })?;
    reject("missing barrier", |e| e.entries[0].barrier = None)?;
    reject("no hits", |e| e.entries[0].hits.clear())?;
    reject("duplicate hit", |e| e.entries[0].hits = vec![1, 1])?;
    reject("out-of-range hit", |e| e.entries[0].hits = vec![0, 2])?;
    reject("missing payload", |e| e.entries[0].payload.clear())?;
    reject("expired payload", |e| e.rules[1].expired = true)?;
    reject("restored payload", |e| e.entries[0].restored = Some((3, 0)))?;
    reject("early restore", |e| {
        e.entries[0].payload.clear();
        e.entries[0].restored = Some((2, 0));
    })?;
    let mut ledger = codec::decode(&schema, &bytes)?;
    ledger.events.extend(codec::decode(&schema, &bytes)?.events);
    assert!(matches!(
        codec::decode(&schema, &codec::encode(&ledger)?),
        Err(Error::Corrupt)
    ));
    Ok(())
}

#[test]
fn restored_occurrences_cannot_share_a_protected_version() -> Result<()> {
    let schema = options()?.schema;
    let mut ledger = journal(&schema)?;
    let image = Image {
        rows: vec![row(1, -2, 3)],
        marks: vec![Mark::Put],
        origins: vec![(3, 0)],
    };
    for entry in &mut ledger.events[0].entries {
        entry.payload.clear();
        entry.protected = true;
        entry.restored = Some((3, 0));
    }
    let mut decoded = codec::decode(&schema, &codec::encode(&ledger)?)?;
    assert!(matches!(
        decoded.preview(&schema, &image, 0),
        Err(Error::Corrupt)
    ));
    decoded.events[0].entries[1].restored = Some((3, 1));
    assert_eq!(decoded.preview(&schema, &image, 0)?, 0);
    decoded.events[0].entries[0].protected = false;
    assert_eq!(decoded.preview(&schema, &image, 0)?, 1);
    Ok(())
}

#[test]
fn persisted_nullable_reset_only_changes_a_non_null_value_once() -> Result<()> {
    let mut schema = timed_schema();
    schema.fields[1].nullable = true;
    let bytes = codec::encode(&Ledger {
        rules: vec![Rule::ResetColumn {
            field: 2,
            deadline: Deadline {
                expression: timestamp(),
                interval: None,
            },
        }],
        ..Ledger::default()
    })?;
    assert!(matches!(
        codec::decode(&trades::options().schema, &bytes),
        Err(Error::Corrupt)
    ));
    let mut ledger = codec::decode(&schema, &bytes)?;
    let mut image = Image {
        rows: vec![vec![Cell::U64(1), Cell::I64(12), Cell::I64(5)]],
        marks: vec![Mark::Put],
        origins: vec![(1, 0)],
    };
    assert!(!ledger.expire(&schema, &mut image, 2, 4)?.logical);
    assert!(ledger.expire(&schema, &mut image, 2, 5)?.logical);
    assert_eq!(image.rows[0][1], Cell::Null);
    assert!(!ledger.expire(&schema, &mut image, 3, 6)?.logical);
    assert_eq!(image.origins, [(2, 0)]);
    assert!(ledger.events.is_empty());
    Ok(())
}

fn check_ledger_boundaries(out: &mut codec::Out, schema: &Record, ledger: &Ledger) -> Result<()> {
    let bytes = codec::encode(ledger)?;
    let decoded = codec::decode(schema, &bytes)?;
    assert_eq!(codec::encode(&decoded)?, bytes);
    for end in 0..bytes.len() {
        assert!(
            matches!(codec::decode(schema, &bytes[..end]), Err(Error::Corrupt)),
            "truncated at byte {end}"
        );
    }

    // Reuse a single full-size buffer. Shrink the prefix by one byte per
    // attempt so every field crosses the real limit before the exact fit.
    for remaining in 0..bytes.len() {
        let start = data::MAX_BYTES - remaining;
        out.0.resize(start, 0);
        assert!(
            matches!(codec::write_ledger(out, ledger), Err(Error::Backpressure)),
            "remaining capacity {remaining}"
        );
        assert!(bytes.starts_with(&out.0[start..]));
    }
    let start = data::MAX_BYTES - bytes.len();
    out.0.truncate(start);
    codec::write_ledger(out, ledger)?;
    assert_eq!(&out.0[start..], bytes);
    Ok(())
}

#[test]
fn policy_and_recovery_journal_enforce_every_read_and_write_boundary() -> Result<()> {
    let mut out = codec::Out(vec![0; data::MAX_BYTES]);
    let deadline = Deadline {
        expression: timestamp(),
        interval: Some(Interval {
            amount: 1,
            unit: IntervalUnit::Day,
        }),
    };
    let policy = Ledger {
        rules: vec![
            Rule::Delete {
                deadline: deadline.clone(),
                filter: Some(comparison("lt")),
            },
            Rule::NamedDelete {
                name: "due".into(),
                selector: DeleteSelector::At {
                    deadline,
                    filter: Some(comparison("ge")),
                },
                recovery: Recovery::Disabled,
            },
            Rule::ResetColumn {
                field: 2,
                deadline: Deadline {
                    expression: timestamp(),
                    interval: None,
                },
            },
        ],
        ..Ledger::default()
    };
    check_ledger_boundaries(&mut out, &timed_schema(), &policy)?;

    let schema = options()?.schema;
    let mut ledger = journal(&schema)?;
    let restored = &mut ledger.events[0].entries[1];
    restored.payload.clear();
    restored.restored = Some((3, 0));
    restored.protected = true;
    check_ledger_boundaries(&mut out, &schema, &ledger)?;
    Ok(())
}
