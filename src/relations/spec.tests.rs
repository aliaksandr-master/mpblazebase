use super::*;

const ENDPOINTS: &str = "left = 'Trade2'\nright = '_symbols'\n";

#[test]
fn toml_and_rust_options_agree() -> Result<()> {
    let defaults = Link::parse(ENDPOINTS)?;
    let options = defaults.options();
    assert_eq!(options.kind, JoinKind::Inner);
    assert_eq!(options.algorithm, JoinAlgorithm::Auto);
    assert_eq!(options.cardinality, Cardinality::Unconstrained);
    assert_eq!(options.limits.max_rows, usize::MAX);
    assert_eq!(defaults.reversed()?.reversed()?, defaults);
    for (text, kind) in [
        ("inner", JoinKind::Inner),
        ("left", JoinKind::Left),
        ("right", JoinKind::Right),
        ("full", JoinKind::Full),
        ("semi", JoinKind::Semi),
        ("anti", JoinKind::Anti),
        ("cross", JoinKind::Cross),
    ] {
        let link = Link::parse(&format!("{ENDPOINTS}kind = '{text}'"))?;
        assert_eq!(link.kind, kind);
        if matches!(kind, JoinKind::Semi | JoinKind::Anti) {
            assert!(matches!(link.reversed(), Err(Error::Unsupported)));
        } else {
            assert_eq!(link.reversed()?.reversed()?, link);
        }
    }
    for (text, cardinality) in [
        ("unconstrained", Cardinality::Unconstrained),
        ("1:1", Cardinality::OneToOne),
        ("1:N", Cardinality::OneToMany),
        ("N:1", Cardinality::ManyToOne),
        ("N:M", Cardinality::ManyToMany),
    ] {
        let link = Link::parse(&format!("{ENDPOINTS}cardinality = '{text}'"))?;
        assert_eq!(link.cardinality, cardinality);
    }
    for (text, algorithm) in [
        ("auto", JoinAlgorithm::Auto),
        ("nested", JoinAlgorithm::Nested),
        ("hash", JoinAlgorithm::Hash),
        ("sorted", JoinAlgorithm::Sorted),
        ("lookup", JoinAlgorithm::Lookup),
    ] {
        let link = Link::parse(&format!("{ENDPOINTS}algorithm = '{text}'"))?;
        assert_eq!(link.algorithm, algorithm);
    }
    Ok(())
}

#[test]
fn malformed_or_unsafe_links_fail_before_generation() -> Result<()> {
    for input in [
        "",
        "left = 'a'",
        "right = 'a'",
        "left = 'x'\nright = '1x'",
        "[invalid",
        "left = 'a'\nright = 'a-b'",
        "left = 'x'\nright = 'x\"'",
    ] {
        assert!(matches!(Link::parse(input), Err(Error::InvalidSchema)));
    }
    for field in [
        "left = 'duplicate'",
        "unknown = ''",
        "value = 1",
        "kind = 'other'",
        "algorithm = 'other'",
        "cardinality = 'other'",
        "[link]",
    ] {
        assert!(matches!(
            Link::parse(&format!("{ENDPOINTS}{field}")),
            Err(Error::InvalidSchema)
        ));
    }
    for field in ["algorithm = 'sorted'", "cardinality = 'N:1'"] {
        assert!(matches!(
            Link::parse(&format!("{ENDPOINTS}kind = 'cross'\n{field}")),
            Err(Error::ContractMismatch)
        ));
    }
    assert!(matches!(
        Link::parse(&" ".repeat(MAX_CONFIG_BYTES + 1)),
        Err(Error::Unsupported)
    ));
    let mut link = Link::parse(ENDPOINTS)?;
    for name in ["x".repeat(129), "x\"); panic!(); //".to_owned()] {
        link.left = name;
        assert!(matches!(link.generate([0; 32]), Err(Error::InvalidSchema)));
        assert!(matches!(link.reversed(), Err(Error::InvalidSchema)));
    }
    Ok(())
}

#[test]
fn generated_execution_checks_binding_before_reading() -> Result<()> {
    let link = Link::parse(&format!(
        "{ENDPOINTS}kind = 'left'\ncardinality = 'N:1'\nalgorithm = 'hash'"
    ))?;
    let reverse = link.reversed()?;
    assert_eq!(reverse.kind, JoinKind::Right);
    assert_eq!(reverse.cardinality, Cardinality::OneToMany);
    assert_eq!(reverse.left, "_symbols");
    assert_eq!(reverse.right, "Trade2");
    let binding = [21; 32];
    let code = link.generate(binding)?;
    assert!(code.contains("JoinAlgorithm::Hash"));
    assert!(code.contains("Cardinality::ManyToOne"));
    assert!(code.contains("JoinKind::Left"));
    assert!(code.contains(&format!("if catalog.binding(&link)? != {binding:?}")));
    assert!(code.contains("Error::ContractMismatch"));
    assert!(code.find("catalog.binding") < code.find("catalog.execute"));
    assert_ne!(code, link.generate([1; 32])?);
    let bridge = Link {
        cardinality: Cardinality::ManyToMany,
        ..link
    };
    assert!(matches!(bridge.generate(binding), Err(Error::Unsupported)));
    Ok(())
}
