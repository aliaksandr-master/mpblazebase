use super::*;
use crate::{
    accelerators::FileFactory,
    engine::{Local, create_with, disk::HEADER_LIMIT, open_with, tests::trades},
};

fn versioned() -> FileOptions {
    let opts = options();
    FileOptions::versioned(opts.table_id, opts.partition, opts.schema)
}

fn options() -> FileOptions {
    let mut opts = trades::options();
    opts.mode = FileMode::Versioned;
    opts.schema.fields[1].id = 0x1234_5678;
    opts.schema.fields[1].data_type.name = "u64".into();
    opts.schema.revision_field = Some(0x1234_5678);
    opts
}

#[test]
fn raw_versioned_header_keeps_the_physical_descriptor() -> Result<()> {
    let opts = options();
    let header = Header::requested(&opts)?;
    let bytes = header.encode()?;
    assert_eq!(bytes[96], 2);
    assert_eq!(&bytes[128..132], &[0x78, 0x56, 0x34, 0x12]);
    assert_eq!(
        header.profile.required_readers,
        [FeatureRequirement {
            id: 0x4d50_5631,
            version: 1
        }]
    );
    assert_eq!(
        header.profile.required_writers,
        header.profile.required_readers
    );
    assert!(!header.journal());
    assert_eq!(Header::decode(&bytes, false)?, header);
    let mut plain = options();
    plain.mode = FileMode::AppendOnly;
    plain.schema.revision_field = None;
    let raw = Header::requested(&plain)?;
    assert_eq!(raw.schema.schema_hash, header.schema.schema_hash);
    assert_ne!(raw.schema.contract_hash, header.schema.contract_hash);
    assert_eq!(raw.encode()?.len() + 16, bytes.len());
    assert!(!raw.matches_contract(&header));
    Ok(())
}

fn rejected(opts: &FileOptions, expected: &Error) {
    let create = create_with(opts, |_| unreachable!());
    let open = open_with(opts, |_| unreachable!());
    for result in [create, open] {
        assert!(matches!(
            (expected, result),
            (Error::Unsupported, Err(Error::Unsupported))
                | (Error::InvalidSchema, Err(Error::InvalidSchema))
        ));
    }
}

#[test]
fn invalid_contracts_never_reach_the_backend() {
    for change in [
        |o: &mut FileOptions| o.mode = FileMode::AppendOnly,
        |o: &mut FileOptions| o.schema.revision_field = None,
        |o: &mut FileOptions| o.schema.fields[1].data_type.name = "i64".into(),
    ] {
        let mut opts = options();
        change(&mut opts);
        rejected(&opts, &Error::Unsupported);
    }
    for change in [
        |r: &mut Record| r.key_fields.clear(),
        |r: &mut Record| r.revision_field = Some(3),
        |r: &mut Record| r.revision_field = Some(1),
        |r: &mut Record| r.fields[1].nullable = true,
    ] {
        let mut opts = options();
        change(&mut opts.schema);
        rejected(&opts, &Error::InvalidSchema);
    }
}

#[test]
fn each_layout_pins_replacement_in_both_directions() -> Result<()> {
    let mut opts = versioned();
    assert_eq!(opts.profile.required_readers, [VERSIONED]);
    assert_eq!(opts.profile.required_writers, [VERSIONED]);
    let strict = Header::requested(&opts)?;
    assert_eq!(strict, Header::requested(&options())?);
    let journal = Header::buffered(&opts)?;
    assert!(journal.journal());
    assert_eq!(journal.profile.required_readers, [JOURNAL, VERSIONED]);
    opts.schema.fields[1].codecs.push("delta-lz4".into());
    opts.enable_page_codecs()?;
    opts.enable_page_codecs()?;
    assert_eq!(opts.profile.required_readers, [GROUPED_PAGES, VERSIONED]);
    assert!(matches!(Header::buffered(&opts), Err(Error::Unsupported)));
    let grouped = Header::requested(&opts)?;
    assert!(!grouped.journal());
    for (layout, mut header) in [(0, strict), (1, grouped), (2, journal)] {
        let bytes = header.encode()?;
        assert_eq!(bytes[98], layout);
        assert_eq!(Header::decode(&bytes, false)?, header);
        assert_eq!(
            header.profile.required_readers,
            header.profile.required_writers
        );
        assert!(header.diagnostics(10, 12, "OPEN")[0].message.contains(
            "mode=versioned revision_field=305419896 rule=max(revision,commit_seq,op_index)"
        ));
        let extra = FeatureRequirement { id: 33, version: 5 };
        header.profile.required_writers.insert(0, extra);
        let extended = header.encode()?;
        assert_eq!(Header::decode(&extended, true)?, header);
        assert!(matches!(
            Header::decode(&extended, false),
            Err(Error::Unsupported)
        ));
        header.profile.required_writers.pop();
        assert!(matches!(
            Header::decode(&header.encode()?, true),
            Err(Error::Unsupported)
        ));
        header.profile.required_writers.push(VERSIONED);
        header.profile.required_readers.pop();
        assert!(matches!(
            Header::decode(&header.encode()?, true),
            Err(Error::Unsupported)
        ));
    }
    Ok(())
}

#[test]
fn explicit_feature_declarations_cannot_be_downgraded() {
    for change in [
        |p: &mut FileProfile| p.required_readers.clear(),
        |p: &mut FileProfile| p.required_writers.clear(),
        |p: &mut FileProfile| p.required_readers.push(VERSIONED),
        |p: &mut FileProfile| p.required_readers[0].version = 2,
        |p: &mut FileProfile| p.required_writers[0].version = 2,
        |p: &mut FileProfile| p.required_readers[0].id = 0,
    ] {
        let mut opts = versioned();
        change(&mut opts.profile);
        rejected(&opts, &Error::Unsupported);
    }
}

#[test]
fn revision_id_is_immutable_and_header_extents_are_checked() -> Result<()> {
    let mut opts = versioned();
    let mut alternative = opts.schema.fields[1].clone();
    alternative.id = 0;
    alternative.name = "alternate".into();
    opts.schema.fields.push(alternative);
    let first = Header::requested(&opts)?;
    let mut bytes = first.encode()?;
    for len in 0..bytes.len() {
        assert!(Header::decode(&bytes[..len], true).is_err());
    }
    bytes[128..132].fill(0);
    assert!(matches!(Header::decode(&bytes, true), Err(Error::Corrupt)));
    opts.schema = first.schema.clone();
    opts.schema.revision_field = Some(0);
    assert!(matches!(
        Header::requested(&opts),
        Err(Error::ContractMismatch)
    ));
    opts.schema.contract_hash.clear();
    let second = Header::requested(&opts)?;
    assert_eq!(second.schema.schema_hash, first.schema.schema_hash);
    assert_ne!(second.schema.contract_hash, first.schema.contract_hash);
    assert_eq!(Header::decode(&second.encode()?, false)?, second);
    bytes[96] = 1;
    assert!(Header::decode(&bytes, true).is_err());
    Ok(())
}

#[test]
fn revision_extension_counts_toward_the_file_limit_before_creation() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("limit");
    let mut opts = versioned();
    let limit = usize::try_from(HEADER_LIMIT).unwrap();
    let overhead = Header::requested(&opts)?.encode()?.len() - opts.schema.name.len();
    opts.schema.name = "x".repeat(limit - overhead + 1);
    assert!(matches!(
        Local.create_file(&path, &opts),
        Err(Error::Unsupported)
    ));
    assert!(!path.try_exists()?);
    opts.schema.name.pop();
    drop(Local.create_file(&path, &opts)?);
    let mut invalid = options();
    invalid.schema.name.clone_from(&opts.schema.name);
    invalid.mode = FileMode::AppendOnly;
    invalid.schema.revision_field = None;
    assert!(matches!(
        Local.open_file(&path, &invalid),
        Err(Error::ContractMismatch)
    ));
    drop(Local.open_file(&path, &opts)?);
    Ok(())
}

fn mutable() -> FileOptions {
    let opts = options();
    FileOptions::mutable(opts.table_id, opts.partition, opts.schema)
}

#[test]
fn mutations_pin_both_directions_and_never_upgrade_or_downgrade() -> Result<()> {
    let opts = mutable();
    let mut header = Header::requested(&opts)?;
    let required = [
        VERSIONED,
        FeatureRequirement {
            id: 0x4d50_4d31,
            version: 1,
        },
    ];
    assert_eq!(header.profile.required_readers, required);
    assert_eq!(header.profile.required_writers, required);
    assert!(header.mutations());
    assert!(header.diagnostics(0, 0, "OPEN")[1].message.contains("MPM1"));
    let mut bytes = header.encode()?;
    assert_eq!(&bytes[98..100], &[4, 0]);
    assert_eq!(Header::decode(&bytes, false)?, header);
    for layout in [0, 1, 2, 3, 5, 6, 8] {
        bytes[98] = layout;
        assert!(matches!(
            Header::decode(&bytes, true),
            Err(Error::Unsupported)
        ));
    }
    header
        .profile
        .required_writers
        .insert(0, FeatureRequirement { id: 99, version: 1 });
    assert_eq!(Header::decode(&header.encode()?, true)?, header);
    assert!(matches!(
        Header::decode(&header.encode()?, false),
        Err(Error::Unsupported)
    ));
    header.profile.required_writers.pop();
    assert!(matches!(
        Header::decode(&header.encode()?, true),
        Err(Error::Unsupported)
    ));

    let dir = tempfile::tempdir()?;
    for (name, mut contract, mut other) in [
        ("raw", versioned(), mutable()),
        ("mutations", mutable(), versioned()),
    ] {
        let path = dir.path().join(name);
        drop(Local.create_file(&path, &contract)?);
        for read_only in [false, true] {
            other.storage.read_only = read_only;
            assert!(matches!(
                Local.open_file(&path, &other),
                Err(Error::ContractMismatch)
            ));
            contract.storage.read_only = read_only;
            if read_only {
                contract.profile.required_writers.clear();
            }
            drop(Local.open_file(&path, &contract)?);
        }
    }
    Ok(())
}

#[test]
fn mutation_profile_rejects_mixed_layouts_and_partial_features() -> Result<()> {
    let mut opts = mutable();
    assert!(matches!(Header::buffered(&opts), Err(Error::Unsupported)));
    opts.schema.fields[1].codecs.push("delta-lz4".into());
    let original = opts.profile.clone();
    assert!(matches!(opts.enable_page_codecs(), Err(Error::Unsupported)));
    assert_eq!(opts.profile, original);

    let mut journal = Header::buffered(&versioned())?;
    journal.profile.required_readers.push(MUTATIONS);
    journal.profile.required_writers.push(MUTATIONS);
    assert!(matches!(
        Header::decode(&journal.encode()?, true),
        Err(Error::Unsupported)
    ));
    for change in [
        |p: &mut FileProfile| {
            p.required_readers.pop();
        },
        |p: &mut FileProfile| {
            p.required_writers.pop();
        },
        |p: &mut FileProfile| {
            p.required_readers.remove(0);
            p.required_writers.remove(0);
        },
        |p: &mut FileProfile| p.required_readers[1].version = 2,
        |p: &mut FileProfile| p.required_writers[1].version = 2,
        |p: &mut FileProfile| p.required_readers.push(MUTATIONS),
        |p: &mut FileProfile| p.required_readers.reverse(),
    ] {
        let mut opts = mutable();
        change(&mut opts.profile);
        rejected(&opts, &Error::Unsupported);
    }
    let mut append = trades::options();
    append.profile.required_readers.push(MUTATIONS);
    append.profile.required_writers.push(MUTATIONS);
    rejected(&append, &Error::Unsupported);
    Ok(())
}

#[test]
fn mutation_markers_cannot_be_a_writer_only_extension() -> Result<()> {
    let mut opts = mutable();
    let mut header = Header::requested(&opts)?;
    header.profile.required_readers.pop();
    assert!(matches!(
        Header::decode(&header.encode()?, true),
        Err(Error::Unsupported)
    ));
    opts.storage.read_only = true;
    opts.profile = header.profile;
    rejected(&opts, &Error::Unsupported);
    Ok(())
}
