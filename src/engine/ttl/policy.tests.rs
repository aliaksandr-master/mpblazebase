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
