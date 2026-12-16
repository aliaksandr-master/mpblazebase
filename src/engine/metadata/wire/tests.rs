use super::*;
use crate::engine::tests::trades;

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
