use super::*;
use crate::{
    accelerators::Compression,
    engine::{create_with, open_with, tests::trades},
};

#[test]
fn dictionary_keeps_the_versioned_profile_and_candidate_order() -> Result<()> {
    let mut schema = trades::options().schema;
    schema.fields[0].codecs = ["lz4", "delta-lz4", "sparse", "dictionary"]
        .map(String::from)
        .to_vec();
    schema.fields[1].data_type.name = "u64".into();
    schema.revision_field = Some(2);
    let mut opts = crate::accelerators::FileOptions::versioned([5; 16], 1, schema);
    opts.enable_page_codecs()?;
    let header = Header::requested(&opts)?;
    let bytes = header.encode()?;
    assert_eq!(bytes[143], 30);
    assert_eq!(Header::decode(&bytes, false)?, header);
    assert_eq!(
        opts.profile.required_readers,
        [
            super::super::GROUPED_PAGES,
            super::super::DICTIONARY_PAGES,
            super::super::VERSIONED,
        ]
    );
    Ok(())
}

#[test]
fn dictionary_profile_rejects_missing_layout_and_missing_requirements() -> Result<()> {
    let mut opts = trades::options();
    opts.schema.fields[0].codecs = vec!["dictionary".into()];
    assert!(matches!(Header::requested(&opts), Err(Error::Unsupported)));
    opts.enable_page_codecs()?;
    opts.enable_page_codecs()?;
    let expected = [
        super::super::GROUPED_PAGES,
        FeatureRequirement {
            id: 0x4d50_4431,
            version: 1,
        },
    ];
    assert_eq!(opts.profile.required_readers, expected);
    assert_eq!(opts.profile.required_writers, expected);
    let header = Header::requested(&opts)?;
    let mut bytes = header.encode()?;
    assert_eq!(bytes[98], 0x21);
    assert_eq!(bytes[139], 16);
    assert_eq!(Header::decode(&bytes, false)?, header);
    assert!(header.diagnostics(0, 0, "OPEN")[1].message.contains("MPD1"));
    bytes[98] = 1;
    assert!(matches!(
        Header::decode(&bytes, true),
        Err(Error::Unsupported)
    ));
    for writer in [true, false] {
        let mut invalid = Header::requested(&opts)?;
        if writer {
            invalid.profile.required_writers.pop();
        } else {
            invalid.profile.required_readers.pop();
        }
        assert!(matches!(
            Header::decode(&invalid.encode()?, true),
            Err(Error::Unsupported)
        ));
    }
    Ok(())
}

#[test]
fn codec_flags_are_canonical_and_part_of_the_schema_fingerprint() -> Result<()> {
    let raw = Header::requested(&trades::options())?;
    let mut hashes = std::collections::HashSet::new();
    for (flag, names) in [
        (0, &[][..]),
        (1, &["raw"][..]),
        (2, &["lz4"][..]),
        (4, &["delta-lz4"][..]),
        (6, &["lz4", "delta-lz4"][..]),
        (8, &["sparse"][..]),
        (10, &["lz4", "sparse"][..]),
        (12, &["delta-lz4", "sparse"][..]),
        (14, &["lz4", "delta-lz4", "sparse"][..]),
    ] {
        let mut opts = trades::options();
        opts.schema.fields[0].codecs = names.iter().map(|&name| name.into()).collect();
        if flag > 1 {
            opts.enable_page_codecs()?;
        }
        let header = Header::requested(&opts)?;
        assert!(hashes.insert(header.schema.schema_hash.clone()));
        assert_eq!(header.schema.contract_hash, raw.schema.contract_hash);
        let mut bytes = header.encode()?;
        assert_eq!(bytes[98], u8::from(flag > 1));
        bytes[98] ^= 1;
        assert!(matches!(
            Header::decode(&bytes, true),
            Err(Error::Unsupported)
        ));
        bytes[98] ^= 1;
        assert_eq!(bytes[139], flag);
        assert_eq!(Header::decode(&bytes, false)?, header);
        bytes[139] = match flag {
            0 | 1 => flag ^ 1,
            2 => 4,
            _ => 2,
        };
        assert!(matches!(Header::decode(&bytes, true), Err(Error::Corrupt)));
    }
    Ok(())
}

#[test]
fn invalid_codec_lists_and_types_do_not_change_options() {
    for (ty, codecs) in [
        ("u64", &[][..]),
        ("u64", &["raw"][..]),
        ("u64", &["raw", "lz4"][..]),
        ("u64", &["lz4", "lz4"][..]),
        ("u64", &["sparse", "lz4"][..]),
        ("u64", &["delta-lz4", "lz4"][..]),
        ("u64", &["lz4", "zstd"][..]),
        ("i64", &["dictionary"][..]),
        ("u64", &["dictionary", "sparse"][..]),
        ("i32", &["delta-lz4"][..]),
        ("binary", &["lz4"][..]),
        ("utf8", &["sparse"][..]),
    ] {
        let mut opts = trades::options();
        opts.schema.fields[1].data_type.name = ty.into();
        opts.schema.fields[1].codecs = codecs.iter().map(|&name| name.into()).collect();
        let before = opts.profile.clone();
        assert!(matches!(opts.enable_page_codecs(), Err(Error::Unsupported)));
        assert_eq!(opts.profile, before);
        assert!(matches!(opts.compression, Compression::Uncompressed));
    }
}

#[test]
fn page_codecs_require_explicit_compatible_options_before_io() -> Result<()> {
    let mut opts = trades::options();
    opts.schema.fields[1].data_type.name = "timestamp".into();
    opts.schema.fields[1].data_type.parameters.push("ns".into());
    opts.schema.fields[1].codecs = vec!["delta-lz4".into()];
    let rejected = |options: &crate::accelerators::FileOptions| {
        assert!(matches!(
            create_with(options, |_| unreachable!()),
            Err(Error::Unsupported)
        ));
        assert!(matches!(
            open_with(options, |_| unreachable!()),
            Err(Error::Unsupported)
        ));
    };
    rejected(&opts);
    opts.compression = Compression::SchemaCodecs;
    rejected(&opts);
    opts.profile
        .optional
        .push(FeatureRequirement { id: 8, version: 3 });
    opts.enable_page_codecs()?;
    opts.enable_page_codecs()?;
    let expected = [FeatureRequirement {
        id: 0x4d50_4732,
        version: 1,
    }];
    assert_eq!(opts.profile.required_readers, expected);
    assert_eq!(opts.profile.required_writers, expected);
    assert_eq!(opts.profile.optional[0].id, 8);
    let header = Header::requested(&opts)?;
    assert!(header.diagnostics(0, 0, "OPEN")[1].message.contains("MPG2"));
    opts.compression = Compression::Uncompressed;
    rejected(&opts);
    opts.enable_page_codecs()?;
    opts.schema.fields[1].codecs.clear();
    rejected(&opts);
    opts.compression = Compression::Uncompressed;
    rejected(&opts);
    Ok(())
}

#[test]
fn grouped_feature_requirements_are_directional() -> Result<()> {
    let mut opts = trades::options();
    opts.schema.fields[1].codecs = vec!["delta-lz4".into()];
    opts.profile
        .required_writers
        .push(FeatureRequirement { id: 99, version: 2 });
    let before = opts.profile.clone();
    assert!(matches!(opts.enable_page_codecs(), Err(Error::Unsupported)));
    assert_eq!(opts.profile, before);
    opts.storage.read_only = true;
    opts.enable_page_codecs()?;
    assert_eq!(opts.profile.required_writers[0].id, 99);
    let mut header = Header::requested(&opts)?;
    let bytes = header.encode()?;
    assert_eq!(Header::decode(&bytes, true)?, header);
    assert!(matches!(
        Header::decode(&bytes, false),
        Err(Error::Unsupported)
    ));
    let writers = header.profile.required_writers.clone();
    header.profile.required_writers.truncate(1);
    assert!(matches!(
        Header::decode(&header.encode()?, true),
        Err(Error::Unsupported)
    ));
    header.profile.required_writers.clear();
    assert!(matches!(
        Header::decode(&header.encode()?, true),
        Err(Error::Unsupported)
    ));
    header.profile.required_writers = writers;
    header.profile.required_readers[0].version = 2;
    assert!(matches!(
        Header::decode(&header.encode()?, true),
        Err(Error::Unsupported)
    ));
    header.profile.required_readers.clear();
    assert!(matches!(
        Header::decode(&header.encode()?, true),
        Err(Error::Unsupported)
    ));
    Ok(())
}

#[test]
fn enabling_codecs_cannot_rewrite_a_pinned_raw_schema() -> Result<()> {
    let mut opts = trades::options();
    let raw = Header::requested(&opts)?;
    opts.schema = raw.schema.clone();
    opts.schema.fields[1].codecs = vec!["lz4".into()];
    assert!(matches!(
        opts.enable_page_codecs(),
        Err(Error::ContractMismatch)
    ));
    assert_eq!(opts.schema.schema_hash, raw.schema.schema_hash);
    assert_eq!(opts.profile, raw.profile);
    opts.schema.schema_hash.clear();
    opts.enable_page_codecs()?;
    assert!(!raw.matches_contract(&Header::requested(&opts)?));
    Ok(())
}

#[test]
fn layout_is_positional_and_safe_on_an_unaligned_slice() -> Result<()> {
    let opts = trades::options();
    let header = Header::requested(&opts)?;
    let bytes = encode(&header)?;
    assert_eq!(bytes.len(), 184);
    assert_eq!(&bytes[0..16], &[42; 16]);
    assert_eq!(&bytes[16..24], &7_u64.to_le_bytes());
    assert_eq!(&bytes[24..32], &1_u64.to_le_bytes());
    assert_eq!(&bytes[96..100], &[1, 1, 0, 0]);
    assert_eq!(&bytes[100..104], &2_u32.to_le_bytes());
    assert_eq!(&bytes[128..140], &[1, 0, 0, 0, 8, 0, 0, 0, 10, 0, 0, 0]);
    assert_eq!(&bytes[140..152], &[2, 0, 0, 0, 11, 0, 0, 0, 5, 0, 0, 0]);
    assert_eq!(&bytes[160..], b"Tradetrade_idprice_ticks");
    let mut unaligned = vec![0];
    unaligned.extend_from_slice(&bytes);
    assert_eq!(Header::decode(&unaligned[1..], false)?, header);
    Ok(())
}

#[test]
fn all_types_flags_and_extensions_round_trip() -> Result<()> {
    let mut opts = trades::options();
    let schema = &mut opts.schema;
    schema.name = "Trade v2".into();
    for (i, kind) in TYPES.iter().enumerate() {
        let mut field = schema.fields[1].clone();
        field.id = u32::try_from(i).unwrap() + 3;
        field.name = format!("column_{kind}");
        field.nullable = true;
        field.codecs = vec!["raw".into()];
        field.data_type.name = (*kind).into();
        field.data_type.parameters = match *kind {
            "decimal" => vec!["38".into()],
            "timestamp" => vec!["ns".into()],
            _ => Vec::new(),
        };
        schema.fields.push(field);
    }
    opts.profile.optional.push(FeatureRequirement {
        id: u32::MAX,
        version: u16::MAX,
    });
    let header = Header::requested(&opts)?;
    let bytes = header.encode()?;
    assert_eq!(Header::decode(&bytes, false)?, header);
    for n in 0..bytes.len() {
        assert!(
            Header::decode(&bytes[..n], true).is_err(),
            "accepted truncated descriptor {n}"
        );
    }
    let mut extra = bytes;
    extra.push(0);
    assert!(matches!(Header::decode(&extra, true), Err(Error::Corrupt)));
    Ok(())
}

#[test]
fn reject_unknown_physical_layouts_and_forged_lengths() -> Result<()> {
    let header = Header::requested(&trades::options())?;
    let bytes = header.encode()?;
    for index in [96, 97, 98, 99, 136] {
        let mut bad = bytes.clone();
        bad[index] = 255;
        assert!(matches!(
            Header::decode(&bad, false),
            Err(Error::Unsupported)
        ));
    }
    for index in [
        32, 64, 100, 104, 108, 112, 116, 120, 124, 128, 132, 137, 138, 139, 160, 169,
    ] {
        let mut bad = bytes.clone();
        bad[index] = 255;
        assert!(
            matches!(Header::decode(&bad, true), Err(Error::Corrupt)),
            "offset {index}"
        );
    }
    let mut changed = bytes;
    changed[98] = 1;
    for mask in 2..=u8::MAX {
        changed[139] = mask;
        assert_eq!(
            decode(&changed).is_ok(),
            matches!(mask, 2 | 4 | 6 | 8 | 10 | 12 | 14)
        );
    }
    changed[98] = 0;
    changed[139] = 0;
    changed[136] = 0;
    assert!(matches!(
        Header::decode(&changed, true),
        Err(Error::Unsupported)
    ));
    Ok(())
}

#[test]
fn header_limit_includes_names_and_tables() -> Result<()> {
    let mut opts = trades::options();
    let len = usize::try_from(HEADER_LIMIT).unwrap();
    opts.schema.name = "x".repeat(len - 179);
    let at_limit = Header::requested(&opts)?;
    assert_eq!(at_limit.encode()?.len(), len);
    opts.schema.name.push('x');
    assert!(matches!(
        Header::requested(&opts)?.encode(),
        Err(Error::Unsupported)
    ));
    Ok(())
}

#[test]
fn encoder_rejects_noncanonical_internal_descriptors() -> Result<()> {
    let mut schema = trades::options().schema;
    schema.fields[0].data_type.name = "unknown".into();
    assert!(matches!(fingerprints(&schema), Err(Error::Unsupported)));
    schema.fields[0].data_type.name = "decimal".into();
    assert!(matches!(fingerprints(&schema), Err(Error::InvalidSchema)));
    let mut header = Header::requested(&trades::options())?;
    header.schema.fields[1].data_type.name = "unsupported".into();
    assert!(matches!(header.encode(), Err(Error::Unsupported)));
    assert_eq!(count(u32::MAX as usize)?.get(), u32::MAX);
    #[cfg(target_pointer_width = "64")]
    assert!(matches!(count(1_usize << 32), Err(Error::InvalidSchema)));
    Ok(())
}

#[test]
fn oversized_descriptor_never_creates_a_file() -> Result<()> {
    use crate::{accelerators::FileFactory, engine::Local};
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("oversize");
    let mut settings = trades::options();
    settings.schema.fields[0].name = "x".repeat(1 << 20);
    assert!(matches!(
        Local.create_file(&path, &settings),
        Err(Error::Unsupported)
    ));
    assert!(!path.try_exists()?);
    Ok(())
}
