use super::{bind, call, expr, matches, parse, ty, validate};
use crate::{
    compaction::ttl::{Deadline, Rule},
    config::Settings,
    engine::Cell,
    schema::{Field, Record},
    views::Expr,
};
fn schema() -> Record {
    Record {
        name: "ttl".into(),
        version: 1,
        schema_hash: vec![],
        contract_hash: vec![],
        revision_field: None,
        key_fields: vec![1],
        sort_key: vec![],
        fields: [
            ("created_at", "timestamp"),
            ("updated_at", "timestamp"),
            ("status", "utf8"),
            ("pinned", "bool"),
            ("disposable", "bool"),
        ]
        .into_iter()
        .enumerate()
        .map(|(i, (name, t))| Field {
            id: u32::try_from(i).unwrap() + 1,
            name: name.into(),
            data_type: ty(t),
            codecs: vec![],
            historical_default: None,
            nullable: true,
        })
        .collect(),
    }
}
fn settings(toml: &str) -> Settings {
    Settings {
        root: ".".into(),
        version: 1,
        toml: toml.into(),
    }
}
fn row(t: i64) -> crate::engine::Row {
    vec![
        Cell::I64(t),
        Cell::I64(t),
        Cell::Utf8("closed".into()),
        Cell::Bool(false),
        Cell::Bool(true),
    ]
}
fn ns(s: &str) -> i64 {
    s.parse::<jiff::Timestamp>()
        .unwrap()
        .as_nanosecond()
        .try_into()
        .unwrap()
}
#[test]
fn examples_and_calendar_boundaries() {
    let s = schema();
    let created = ns("2020-02-29T12:00:00Z");
    let anniversary = ns("2027-02-28T12:00:00Z");
    let document = r#"
        [[ttl]]
        condition = 'addYears(created_at, 7) < now64(9)'
        [[ttl]]
        deadline = 'created_at + INTERVAL 7 YEAR'
        [[ttl]]
        deadline = 'greatest(created_at, updated_at) + INTERVAL 7 YEAR'
        condition = "status = 'closed' AND NOT pinned"
        [[ttl]]
        condition = 'disposable AND NOT pinned'
    "#;
    let rules = bind(&settings(document), &s).unwrap().unwrap();
    assert!(!matches(&s, &rules[0], &row(created), anniversary).unwrap());
    assert!(matches(&s, &rules[0], &row(created), anniversary + 1).unwrap());
    for rule in &rules[1..] {
        assert!(matches(&s, rule, &row(created), anniversary).unwrap());
    }
    let mut null = row(created);
    null[0] = Cell::Null;
    assert!(!matches(&s, &rules[1], &null, anniversary).unwrap());
}
#[test]
fn fail_closed_binding_and_recovery() {
    let s = schema();
    assert!(bind(&settings("[other]\na=1"), &s).unwrap().is_none());
    assert!(bind(&settings("ttl=[]"), &s).unwrap().unwrap().is_empty());
    for body in [
        "condition='true'",
        "deadline='now64(9)'",
        "condition='missing'",
        "condition='created_at'",
        "condition='random()'",
        "condition='disposable'\nunknown=true",
        "deadline='created_at'\nrecoverable=true",
        "deadline='created_at'\nname='x'\nrecoverable=true\nrecovery_period='0d'",
        "deadline='created_at'\nname='x'\nrecoverable=true\nrecovery_period='µ'",
        "deadline='created_at'\nname='x'\nrecoverable=true\nrecovery_period='9223372037s'",
        "deadline='created_at'\nname='x'\nrecoverable=true\nrecovery_period='8000000000s'",
        "deadline='created_at'\nname='x'\nrecoverable=true\nrecovery_period='18446744073709551615w'",
        "action='reset_column'\ndeadline='created_at'\nfield='created_at'",
    ] {
        assert!(
            bind(&settings(&format!("[[ttl]]\n{body}")), &s).is_err(),
            "{body}"
        );
    }
    let rules = bind(
        &settings(
            "[[ttl]]\nname='old'\ncondition='disposable'\nrecoverable=true\nrecovery_period='30d'",
        ),
        &s,
    )
    .unwrap()
    .unwrap();
    assert!(
        matches!(&rules[0],Rule::NamedDelete{recovery:crate::compaction::ttl::Recovery::RetainFor(n),..} if n.get()==2_592_000)
    );
}
#[test]
fn precedence_nulls_case_and_limits() {
    let s = schema();
    for (text, expected) in [
        ("disposable OR pinned AND NOT disposable", true),
        ("NOT (disposable OR pinned)", false),
        ("status IS NOT NULL AND disposable", true),
        ("status = NULL OR pinned", false),
        ("DISPOSABLE", false),
    ] {
        let result = parse::parse(&s, text, true);
        if text == "DISPOSABLE" {
            assert!(result.is_err());
            continue;
        }
        let e = result.unwrap();
        let r = Rule::DeleteWhere(e);
        validate(&s, std::slice::from_ref(&r)).unwrap();
        assert_eq!(matches(&s, &r, &row(0), 0).unwrap(), expected);
    }
    let nested = format!("{}disposable{}", "(".repeat(100), ")".repeat(100));
    assert!(parse::parse(&s, &nested, true).is_err());
    assert!(
        expr::shift(
            i64::MAX,
            crate::compaction::ttl::Interval {
                amount: 1,
                unit: crate::compaction::ttl::IntervalUnit::Day
            }
        )
        .is_err()
    );
}

#[test]
fn direct_ast_is_typed_and_uses_the_same_cutoff() {
    let s = schema();
    let field = Expr::Field {
        id: 1,
        data_type: ty("timestamp"),
    };
    let condition = call(
        "LE",
        vec![field.clone(), call("ttl_cutoff", vec![], ty("timestamp"))],
        ty("bool"),
    );
    let rule = Rule::DeleteWhere(condition);
    validate(&s, std::slice::from_ref(&rule)).unwrap();
    assert!(matches(&s, &rule, &row(17), 17).unwrap());
    assert!(!matches(&s, &rule, &row(18), 17).unwrap());
    for expression in [
        Expr::Parameter("unsafe".into()),
        Expr::Field {
            id: 999,
            data_type: ty("bool"),
        },
        Expr::Field {
            id: 1,
            data_type: ty("bool"),
        },
        call("random", vec![field.clone()], ty("bool")),
        call("not", vec![field.clone()], ty("bool")),
    ] {
        assert!(validate(&s, &[Rule::DeleteWhere(expression)]).is_err());
    }
    let timed = Rule::Delete {
        deadline: Deadline {
            expression: field,
            interval: None,
        },
        filter: Some(Expr::Literal {
            data_type: ty("bool"),
            value: vec![1],
        }),
    };
    validate(&s, std::slice::from_ref(&timed)).unwrap();
    assert!(matches(&s, &timed, &row(0), 0).unwrap());
}

#[test]
fn calendar_units_clamp_and_fixed_units_cross_epoch() {
    use crate::compaction::ttl::{Interval, IntervalUnit::*};
    for (start, amount, unit, expected) in [
        (
            "2024-01-31T12:34:56.123456789Z",
            1,
            Month,
            "2024-02-29T12:34:56.123456789Z",
        ),
        ("2024-02-29T12:00:00Z", -1, Year, "2023-02-28T12:00:00Z"),
        ("2023-11-30T00:00:00Z", 1, Quarter, "2024-02-29T00:00:00Z"),
        (
            "1969-12-31T23:59:59.999999999Z",
            1,
            Nanosecond,
            "1970-01-01T00:00:00Z",
        ),
    ] {
        assert_eq!(
            expr::shift(ns(start), Interval { amount, unit }).unwrap(),
            ns(expected)
        );
    }
    assert!(
        parse::parse(
            &schema(),
            &std::iter::repeat_n("disposable", 1000)
                .collect::<Vec<_>>()
                .join(" OR "),
            true
        )
        .is_err()
    );
}

#[test]
fn integer_cells_and_literals_agree_at_full_width() {
    use expr::Value::{Int, UInt};
    for (name, cell, width, expected) in [
        ("i8", Cell::I8(-1), 1, Int(-1)),
        ("i16", Cell::I16(-1), 2, Int(-1)),
        ("i32", Cell::I32(-1), 4, Int(-1)),
        ("i64", Cell::I64(-1), 8, Int(-1)),
        ("i128", Cell::I128(-1), 16, Int(-1)),
        ("u8", Cell::U8(u8::MAX), 1, Int(u8::MAX.into())),
        ("u16", Cell::U16(u16::MAX), 2, Int(u16::MAX.into())),
        ("u32", Cell::U32(u32::MAX), 4, Int(u32::MAX.into())),
        ("u64", Cell::U64(u64::MAX), 8, Int(u64::MAX.into())),
        ("u128", Cell::U128(u128::MAX), 16, UInt(u128::MAX)),
    ] {
        assert_eq!(expr::cell(&cell).unwrap(), expected, "{name}");
        let bytes = &[255; 16][..width];
        assert_eq!(expr::decode(&ty(name), bytes).unwrap(), expected, "{name}");
        assert!(expr::decode(&ty(name), &bytes[1..]).is_err(), "{name}");
    }
    assert!(expr::cell(&Cell::Binary(vec![])).is_err());
    assert!(expr::decode(&ty("binary"), &[]).is_err());
    assert!(expr::decode(&ty("bool"), &[2]).is_err());
    assert!(expr::decode(&ty("utf8"), &[255]).is_err());
    assert!(expr::decode(&ty("utf8"), &vec![0; crate::config::MAX_CONFIG_BYTES + 1]).is_err());
}

#[test]
fn comparisons_preserve_unsigned_range_and_three_valued_logic() {
    use expr::Value::{Bool, Null};
    let mut s = schema();
    s.fields[1].data_type = ty("u128");
    s.fields[1].name = "count".into();
    let mut data = row(0);
    data[1] = Cell::U128(u128::MAX);
    data[2] = Cell::Utf8("it's done".into());
    data[3] = Cell::Null;
    for (text, expected) in [
        ("count > -1", Bool(true)),
        ("count <= 9223372036854775807", Bool(false)),
        ("-9223372036854775808 < count", Bool(true)),
        ("0 >= count", Bool(false)),
        ("count = count", Bool(true)),
        ("status != 'it''s done'", Bool(false)),
        ("disposable > false", Bool(true)),
        ("pinned IS NULL", Bool(true)),
        ("NOT pinned", Null),
        ("pinned AND false", Bool(false)),
        ("true OR pinned", Bool(true)),
        ("pinned OR false", Null),
        ("true AND pinned", Null),
        ("disposable = pinned", Null),
    ] {
        let condition = parse::parse(&s, text, true).unwrap();
        assert_eq!(
            expr::eval(&s, &condition, &data, 0, 0).unwrap(),
            expected,
            "{text}"
        );
        let rule = Rule::DeleteWhere(condition);
        assert_eq!(
            matches(&s, &rule, &data, 0).unwrap(),
            expected == Bool(true),
            "{text}"
        );
    }
}

#[test]
fn interval_units_match_at_the_first_due_nanosecond() {
    let s = schema();
    for (unit, due) in [
        ("NANOSECOND", 1),
        ("MICROSECOND", 1_000),
        ("MILLISECOND", 1_000_000),
        ("SECOND", 1_000_000_000),
        ("MINUTE", 60_000_000_000),
        ("HOUR", 3_600_000_000_000),
        ("DAY", 86_400_000_000_000),
        ("WEEK", 604_800_000_000_000),
        ("MONTH", ns("1970-02-01T00:00:00Z")),
        ("QUARTER", ns("1970-04-01T00:00:00Z")),
        ("YEAR", ns("1971-01-01T00:00:00Z")),
    ] {
        let text = format!("created_at + INTERVAL +1 {unit} <= now64(9)");
        let rule = Rule::DeleteWhere(parse::parse(&s, &text, true).unwrap());
        assert!(!matches(&s, &rule, &row(0), due - 1).unwrap(), "{unit}");
        assert!(matches(&s, &rule, &row(0), due).unwrap(), "{unit}");
    }
    let negative = parse::parse(&s, "created_at + INTERVAL -2 SECOND", false).unwrap();
    assert_eq!(
        expr::eval(&s, &negative, &row(0), 0, 0).unwrap(),
        expr::Value::Int(-2_000_000_000)
    );
    for years in [300, 10_000, 40_000, i64::MAX] {
        let text = format!("addYears(created_at, {years})");
        let e = parse::parse(&s, &text, false).unwrap();
        assert!(expr::eval(&s, &e, &row(0), 0, 0).is_err(), "{years}");
    }
}

#[test]
fn invalid_syntax_signatures_and_parser_limits() {
    let s = schema();
    for text in [
        "",
        "(pinned",
        "status = 'open",
        "status ! 'closed'",
        "status == 'closed'",
        "disposable;",
        "disposable pinned",
        "disposable IS true",
        "created_at + 1",
        "created_at + INTERVAL DAY",
        "created_at + INTERVAL 1",
        "created_at + INTERVAL 1 UNKNOWN",
        "created_at + INTERVAL 9223372036854775808 DAY",
        "greatest(created_at updated_at)",
        "greatest()",
        "now64(3)",
        "now64()",
        "-pinned",
        "-9223372036854775809",
        "9223372036854775808",
        "99999999999999999999999999999999999999999",
        "status = pinned",
    ] {
        assert!(parse::parse(&s, text, true).is_err(), "{text}");
    }
    let limit = " ".repeat(65_536 - "pinned".len()) + "pinned";
    assert!(parse::parse(&s, &limit, true).is_ok());
    assert!(parse::parse(&s, &format!(" {limit}"), true).is_err());
    assert!(parse::parse(&s, &"NOT ".repeat(super::MAX_NODES + 1), true).is_err());
}

#[test]
fn recovery_units_and_policy_shape() {
    use crate::compaction::ttl::Recovery;
    let s = schema();
    for (unit, seconds) in [
        ("s", 1),
        ("m", 60),
        ("h", 3600),
        ("d", 86_400),
        ("w", 604_800),
    ] {
        let doc = format!(
            "[[ttl]]\nname='events'\ncondition='disposable'\nrecoverable=true\nrecovery_period='2{unit}'"
        );
        let rules = bind(&settings(&doc), &s).unwrap().unwrap();
        assert!(
            matches!(&rules[..], [Rule::NamedDelete {recovery: Recovery::RetainFor(n), ..}] if n.get() == seconds * 2)
        );
    }
    for period in ["", "m", "2x", "2.5h", "-1s", "18446744073709551616s"] {
        let doc = format!(
            "[[ttl]]\nname='events'\ncondition='disposable'\nrecoverable=true\nrecovery_period='{period}'"
        );
        assert!(bind(&settings(&doc), &s).is_err(), "{period}");
    }
    for doc in [
        "[[ttl]",
        "ttl=1",
        "[[ttl]]",
        "[[ttl]]\naction='aggregate'",
        "[[ttl]]\ndeadline='status'",
        "[[ttl]]\ncondition=1",
        "[[ttl]]\ncondition='pinned'\nname=' '",
        "[[ttl]]\ncondition='pinned'\nname='x'\n[[ttl]]\ncondition='disposable'\nname='x'",
        "[[ttl]]\naction='reset_column'\nfield='status'\ndeadline='created_at'\nrecoverable=false",
    ] {
        assert!(bind(&settings(doc), &s).is_err(), "{doc}");
    }
    assert!(
        bind(
            &settings(&" ".repeat(crate::config::MAX_CONFIG_BYTES + 1)),
            &s
        )
        .is_err()
    );
    let many = "[[ttl]]\ncondition='pinned'\n".repeat(super::MAX_NODES + 1);
    assert!(bind(&settings(&many), &s).is_err());
    assert!(super::bind::recovery_duration(9_223_372_037).is_err());
}

#[test]
fn named_deadline_combines_interval_and_filter() {
    use crate::compaction::ttl::{DeleteSelector, Interval, IntervalUnit, Recovery};
    let s = schema();
    let deadline = Deadline {
        expression: parse::parse(&s, "created_at", false).unwrap(),
        interval: Some(Interval {
            amount: 1,
            unit: IntervalUnit::Nanosecond,
        }),
    };
    let rule = Rule::NamedDelete {
        name: "expired".into(),
        selector: DeleteSelector::At {
            deadline: deadline.clone(),
            filter: Some(parse::parse(&s, "disposable", true).unwrap()),
        },
        recovery: Recovery::Disabled,
    };
    validate(&s, std::slice::from_ref(&rule)).unwrap();
    let mut data = row(10);
    assert!(!matches(&s, &rule, &data, 10).unwrap());
    assert!(matches(&s, &rule, &data, 11).unwrap());
    data[4] = Cell::Bool(false);
    assert!(!matches(&s, &rule, &data, 11).unwrap());
    data[0] = Cell::Bool(true);
    assert!(matches(&s, &rule, &data, 11).is_err());
    data[0] = Cell::I128(i128::MAX);
    assert!(matches(&s, &rule, &data, 11).is_err());
    let unsupported = Rule::ToDisk {
        deadline,
        name: "archive".into(),
    };
    assert!(validate(&s, std::slice::from_ref(&unsupported)).is_err());
    assert!(matches(&s, &unsupported, &row(0), 1).is_err());
}

#[test]
fn direct_rules_reject_invalid_types_and_excessive_trees() {
    let s = schema();
    let flag = parse::parse(&s, "pinned", true).unwrap();
    let time = parse::parse(&s, "created_at", false).unwrap();
    for invalid in [
        Expr::Literal {
            data_type: ty("binary"),
            value: vec![],
        },
        call("not", vec![flag.clone()], ty("timestamp")),
        call(&"x".repeat(65), vec![flag.clone()], ty("bool")),
        call(
            "greatest",
            vec![time.clone(); super::MAX_NODES + 1],
            ty("timestamp"),
        ),
        call("greatest", vec![time; super::MAX_NODES], ty("timestamp")),
    ] {
        assert!(expr::check(&s, &invalid, true, 0, &mut 0).is_err());
    }
    let rules = vec![Rule::DeleteWhere(flag.clone()); super::MAX_NODES + 1];
    validate(&s, &rules[..super::MAX_NODES]).unwrap();
    assert!(validate(&s, &rules).is_err());
    let mut nested = flag;
    for _ in 1..super::MAX_DEPTH {
        nested = call("not", vec![nested], ty("bool"));
    }
    assert!(expr::check(&s, &nested, true, 0, &mut 0).is_ok());
    let too_deep = call("not", vec![nested], ty("bool"));
    assert!(expr::check(&s, &too_deep, true, 0, &mut 0).is_err());
    assert!(expr::eval(&s, &too_deep, &row(0), 0, 0).is_err());
}

#[test]
fn evaluator_propagates_null_and_rejects_malformed_arguments() {
    use expr::Value::{Int, Null};
    let mut s = schema();
    s.fields[1].data_type = ty("u128");
    s.fields[1].name = "years".into();
    let mut data = row(0);
    let add = parse::parse(&s, "addYears(created_at, years)", false).unwrap();
    data[1] = Cell::U128(1);
    assert_eq!(
        expr::eval(&s, &add, &data, 0, 0).unwrap(),
        Int(31_536_000_000_000_000)
    );
    for invalid in [Cell::U128(u128::MAX), Cell::Bool(true)] {
        data[1] = invalid;
        assert!(expr::eval(&s, &add, &data, 0, 0).is_err());
    }
    data[1] = Cell::Null;
    assert_eq!(expr::eval(&s, &add, &data, 0, 0).unwrap(), Null);
    data[0] = Cell::Null;
    data[1] = Cell::U128(1);
    assert_eq!(expr::eval(&s, &add, &data, 0, 0).unwrap(), Null);
    let greatest = parse::parse(&s, "greatest(created_at, now64(9))", true).unwrap();
    assert_eq!(expr::eval(&s, &greatest, &data, 0, 0).unwrap(), Null);
    data[0] = Cell::I128(i128::MAX);
    assert!(expr::eval(&s, &add, &data, 0, 0).is_err());
    let status = parse::parse(&s, "status", true).unwrap();
    let flag = parse::parse(&s, "disposable", true).unwrap();
    for invalid in [
        Expr::Parameter("missing".into()),
        call("greatest", vec![status.clone()], ty("timestamp")),
        call("and", vec![flag.clone(), status.clone()], ty("bool")),
        call("eq", vec![flag.clone(), status], ty("bool")),
        call("unknown", vec![flag], ty("bool")),
    ] {
        assert!(expr::eval(&s, &invalid, &data, 0, 0).is_err());
    }
}

#[test]
fn malformed_rule_rejects_the_whole_policy() {
    let s = schema();
    for invalid in [
        "action=false",
        "deadline=10",
        "action='reset_column'\ndeadline='created_at'\nfield=3",
        "action='reset_column'\ndeadline='created_at'",
        "action='reset_column'\ndeadline='created_at'\nfield='missing'",
        "action='reset_column'\nfield='status'",
        "condition='pinned'\nname=42",
        "condition='pinned'\nrecoverable='yes'",
        "condition='pinned'\nrecovery_period=60",
        "deadline='created_at'\ncondition='status'",
        "name='invalid'\ndeadline='status'",
        "name='invalid'\ndeadline='created_at'\ncondition='status'",
        "condition='NOT'",
        "condition='disposable AND'",
        "deadline='greatest(created_at,)'",
    ] {
        let doc = format!("[[ttl]]\ncondition='disposable'\n[[ttl]]\n{invalid}");
        assert!(
            matches!(
                bind(&settings(&doc), &s),
                Err(crate::Error::ContractMismatch)
            ),
            "{invalid}"
        );
    }
    assert!(super::bind::recovery_duration(u64::MAX).is_err());
}

#[test]
fn deadline_overflow_at_installation_and_at_evaluation() {
    use crate::compaction::ttl::{Interval, IntervalUnit};
    let s = schema();
    for (unit, amount, valid) in [
        (IntervalUnit::Month, i64::MAX, false),
        (IntervalUnit::Week, i64::MAX, false),
        (IntervalUnit::Nanosecond, 1, true),
    ] {
        let rule = Rule::Delete {
            deadline: Deadline {
                expression: parse::parse(&s, "created_at", false).unwrap(),
                interval: Some(Interval { amount, unit }),
            },
            filter: None,
        };
        assert_eq!(validate(&s, std::slice::from_ref(&rule)).is_ok(), valid);
        assert!(matches(&s, &rule, &row(i64::MAX), i64::MAX).is_err());
    }
}

#[test]
fn missing_cells_propagate_through_deadlines_and_filters() {
    let s = schema();
    let rules = bind(&settings(
        "[[ttl]]\ndeadline='created_at'\ncondition='pinned'\n[[ttl]]\nname='expire'\ndeadline='created_at'\ncondition='pinned'"
    ), &s).unwrap().unwrap();
    let truncated = vec![Cell::I64(10)];
    for rule in &rules {
        assert!(matches(&s, rule, &vec![], 10).is_err());
        assert!(!matches(&s, rule, &truncated, 9).unwrap());
        assert!(matches(&s, rule, &truncated, 10).is_err());
    }
    let missing = Expr::Field {
        id: 42,
        data_type: ty("bool"),
    };
    assert!(expr::eval(&s, &missing, &row(0), 0, 0).is_err());
    let empty = call("greatest", vec![], ty("timestamp"));
    assert!(expr::eval(&s, &empty, &row(0), 0, 0).is_err());
    let bad = Expr::Literal {
        data_type: ty("bool"),
        value: vec![2],
    };
    assert!(validate(&s, &[Rule::DeleteWhere(bad)]).is_err());
}

#[test]
fn symbolic_comparisons_validate_types_and_arity() {
    let mut s = schema();
    s.fields[1].data_type = ty("u64");
    let mut data = row(0);
    data[1] = Cell::U64(7);
    let count = Expr::Field {
        id: 2,
        data_type: ty("u64"),
    };
    let null = Expr::Literal {
        data_type: ty("null"),
        value: vec![],
    };
    let status = parse::parse(&s, "status", true).unwrap();
    for (op, expected) in [
        ("=", false),
        ("!=", true),
        ("<", false),
        ("<=", false),
        (">", true),
        (">=", true),
    ] {
        let compare = |right| call(op, vec![count.clone(), right], ty("bool"));
        for (right, result) in [
            (super::literal_int(6), expr::Value::Bool(expected)),
            (
                count.clone(),
                expr::Value::Bool(matches!(op, "=" | "<=" | ">=")),
            ),
            (null.clone(), expr::Value::Null),
        ] {
            let comparison = compare(right);
            validate(&s, &[Rule::DeleteWhere(comparison.clone())]).unwrap();
            assert_eq!(
                expr::eval(&s, &comparison, &data, 0, 0).unwrap(),
                result,
                "{op}"
            );
        }
        let unary = call(op, vec![count.clone()], ty("bool"));
        for invalid in [unary, compare(status.clone())] {
            assert!(validate(&s, &[Rule::DeleteWhere(invalid)]).is_err(), "{op}");
        }
    }
}
