use super::*;
use std::io;

const EPOCH: Epoch = Epoch {
    session: [41; 16],
    number: 0x0102_0304_0506_0708,
};

fn request(op: Op) -> Request {
    let epoch = match op {
        Op::Hello | Op::Inspect => Epoch::default(),
        _ => EPOCH,
    };
    let mut req = Request::new(op, if op == Op::Inspect { [0; 32] } else { [2; 32] }, epoch);
    if op == Op::Submit {
        req.id = [3; 16];
        req.payload = vec![1, 2, 3];
    }
    if op == Op::Barrier {
        req.ticket = u64::MAX;
    }
    req
}

fn command(op: Op) -> Vec<u8> {
    let mut out = Vec::new();
    write_request(&mut out, &request(op)).unwrap();
    out
}

fn response(reply: Result<Reply>) -> Vec<u8> {
    let mut out = Vec::new();
    write_reply(&mut out, reply).unwrap();
    out
}

fn success() -> Reply {
    Reply {
        stats: OwnerStats {
            epoch: EPOCH,
            accepted: 34,
            durable: 21,
            pins: 5,
            fenced: 2,
            pending: 13,
            retries: u64::MAX,
        },
        value: 34,
        payload: vec![5, 6, 7],
    }
}

#[test]
fn all_operations_keep_their_tags_and_fields() {
    for (op, tag) in [
        (Op::Hello, 1),
        (Op::Inspect, 2),
        (Op::Submit, 3),
        (Op::Barrier, 4),
        (Op::Sync, 5),
        (Op::Read, 6),
    ] {
        let frame = command(op);
        assert_eq!(&frame[..4], b"MPW1");
        assert_eq!(frame[4], tag);
        let req = request(op);
        let got = read_request(&mut &frame[..]).unwrap();
        assert_eq!(got.op, op);
        assert_eq!(got.epoch, req.epoch);
        assert_eq!(got.contract, req.contract);
        assert_eq!(got.id, req.id);
        assert_eq!(got.ticket, req.ticket);
        assert_eq!(got.payload, req.payload);
    }
    let frame = command(Op::Submit);
    assert_eq!(&frame[5..12], &[0, 0, 0, 3, 0, 0, 0]);
    assert_eq!(&frame[12..28], &EPOCH.session);
    assert_eq!(&frame[28..36], &EPOCH.number.to_le_bytes());
    assert_eq!(&frame[36..68], &[2; 32]);
    assert_eq!(&frame[68..84], &[3; 16]);
    assert_eq!(&frame[84..92], &[0; 8]);
    assert_eq!(&frame[92..95], &[1, 2, 3]);
    assert_eq!(&frame[95..], blake3::hash(&frame[..95]).as_bytes());
}

#[test]
fn success_keeps_all_counters_and_payload() {
    let frame = response(Ok(success()));
    assert_eq!(&frame[..8], b"MPR1\0\0\0\0");
    let got = read_reply(&mut &frame[..]).unwrap();
    let expected = success();
    assert_eq!(got.stats, expected.stats);
    assert_eq!(got.value, expected.value);
    assert_eq!(got.payload, expected.payload);
}

#[test]
fn only_complete_rejections_convey_application_errors() {
    let errors = [
        Error::InvalidSchema,
        Error::ContractMismatch,
        Error::Unsupported,
        Error::Corrupt,
        Error::Conflict,
        Error::Backpressure,
        Error::OutOfSpace,
        Error::Sealed,
        Error::StaleOwner,
        Error::InvalidSnapshot,
        Error::UnknownOutcome,
    ];
    for (i, error) in errors.into_iter().enumerate() {
        let kind = std::mem::discriminant(&error);
        let frame = response(Err(error));
        assert_eq!(usize::from(frame[4]), i + 1);
        assert!(read_reply(&mut &frame[..]).is_err_and(|e| std::mem::discriminant(&e) == kind));
    }
    let local = Error::Io(io::Error::other("private message"));
    assert_eq!(response(Err(local)), response(Err(Error::UnknownOutcome)));
}

fn unknown(mut bytes: &[u8]) {
    assert!(matches!(read_reply(&mut bytes), Err(Error::UnknownOutcome)));
}

#[test]
fn require_exact_frame_and_integrity_in_both_directions() {
    let mut req = command(Op::Submit);
    let mut ok = response(Ok(success()));
    let mut failed = response(Err(Error::StaleOwner));
    for end in 0..req.len() {
        assert!(read_request(&mut &req[..end]).is_err());
    }
    for frame in [&mut ok, &mut failed] {
        for end in 0..frame.len() {
            unknown(&frame[..end]);
        }
        frame.push(0);
        unknown(frame);
        frame.pop();
        frame[4] ^= 1;
        unknown(frame);
    }
    req.push(0);
    assert!(matches!(read_request(&mut &req[..]), Err(Error::Corrupt)));
    req.pop();
    for offset in [4, 12, 36, 68, 92, 95] {
        req[offset] ^= 1;
        assert!(matches!(read_request(&mut &req[..]), Err(Error::Corrupt)));
        req[offset] ^= 1;
    }
    unknown(&req);
    assert!(read_request(&mut &response(Ok(success()))[..]).is_err());
}

fn changed(frame: &[u8], offset: usize, bytes: &[u8]) -> Vec<u8> {
    let mut out = frame[..frame.len() - 32].to_vec();
    out[offset..offset + bytes.len()].copy_from_slice(bytes);
    out.extend_from_slice(blake3::hash(&out).as_bytes());
    out
}

#[test]
fn reject_noncanonical_requests_even_with_valid_checksums() {
    let oversize = u32::try_from(MAX_BYTES + 1).unwrap().to_le_bytes();
    for (op, offset, bytes) in [
        (Op::Read, 3, &b"2"[..]),
        (Op::Read, 4, &[0]),
        (Op::Read, 7, &[1]),
        (Op::Read, 8, &oversize),
        (Op::Hello, 12, &[1]),
        (Op::Inspect, 36, &[1]),
        (Op::Barrier, 28, &[0; 8]),
        (Op::Barrier, 84, &[0; 8]),
        (Op::Sync, 84, &[1]),
        (Op::Read, 68, &[1]),
        (Op::Read, 4, &[3]),
    ] {
        let frame = changed(&command(op), offset, bytes);
        assert!(matches!(read_request(&mut &frame[..]), Err(Error::Corrupt)));
    }
    let mut req = request(Op::Sync);
    req.payload.push(1);
    let mut out = Vec::new();
    assert!(matches!(write_request(&mut out, &req), Err(Error::Corrupt)));
    req.op = Op::Submit;
    req.payload = vec![0; MAX_BYTES + 1];
    assert!(matches!(
        write_request(&mut out, &req),
        Err(Error::Backpressure)
    ));
    assert_eq!(out, [] as [u8; 0]);
}

#[test]
fn payload_limit_is_inclusive_and_short_writes_fail() {
    let mut req = request(Op::Submit);
    let mut short = [0; 94];
    let mut slice = &mut short[..];
    assert!(matches!(write_request(&mut slice, &req), Err(Error::Io(_))));

    // Keep only the header, so this test never needs a second payload copy.
    let mut header = [0; 92];
    req.payload = vec![0; MAX_BYTES];
    let mut slice = &mut header[..];
    assert!(matches!(write_request(&mut slice, &req), Err(Error::Io(_))));
    drop(req);
    assert_eq!(
        header[8..12],
        u32::try_from(MAX_BYTES).unwrap().to_le_bytes()
    );
    assert!(matches!(read_request(&mut &header[..]),
        Err(Error::Io(e)) if e.kind() == io::ErrorKind::UnexpectedEof));
}

#[test]
fn malformed_replies_are_uncertain_even_with_valid_checksums() {
    let ok = response(Ok(success()));
    for (offset, bytes) in [(28, &[0; 8][..]), (44, &[35]), (68, &[12]), (84, &[35])] {
        unknown(&changed(&ok, offset, bytes));
    }
    let failed = response(Err(Error::Backpressure));
    for offset in [3, 4, 5, 12, 28, 36, 84] {
        unknown(&changed(&failed, offset, &[255]));
    }
    let mut with_payload = failed;
    with_payload.insert(92, 10);
    unknown(&changed(&with_payload, 8, &[1]));
}

#[test]
fn a_truncated_header_checksum_or_unreadable_eof_never_authorizes_a_frame() {
    struct Broken;
    impl Read for Broken {
        fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
            Err(std::io::ErrorKind::ConnectionReset.into())
        }
    }
    let req = request(Op::Submit);
    let frame = command(Op::Submit);
    for size in [0, 91, frame.len() - 1] {
        let mut storage = vec![0; size];
        let mut slice = storage.as_mut_slice();
        assert!(write_request(&mut slice, &req).is_err());
    }

    assert!(matches!(
        read_request(&mut frame.as_slice().chain(Broken)),
        Err(Error::Io(_))
    ));
}
