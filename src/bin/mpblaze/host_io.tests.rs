use super::*;
use mpblaze_base::bindings::Response;
use std::io::ErrorKind;

struct Echo;

impl Bridge for Echo {
    fn invoke(&self, request: Request) -> Result<Response> {
        if request.payload.is_empty() {
            return Err(Error::Conflict);
        }
        let mut payload = request.operation.into_bytes();
        payload.extend(request.payload);
        Ok(Response { payload })
    }
}

fn message(magic: &[u8], code: u32, bytes: &[u8]) -> Vec<u8> {
    let len = u32::try_from(bytes.len()).unwrap();
    [magic, &code.to_le_bytes(), &len.to_le_bytes(), bytes].concat()
}

fn request(op: u32, bytes: &[u8]) -> Vec<u8> {
    message(b"MPB2", op, bytes)
}

fn response(code: u32, bytes: &[u8]) -> Vec<u8> {
    message(b"MPR2", code, bytes)
}

fn handshake() -> Vec<u8> {
    [request(1, &[]), request(10, &[])].concat()
}

struct Fragmented<'a> {
    interrupted: bool,
    rest: &'a [u8],
}

impl Read for Fragmented<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.interrupted = !self.interrupted;
        if self.interrupted {
            return Err(ErrorKind::Interrupted.into());
        }
        let len = buf.len().min(1);
        self.rest.read(&mut buf[..len])
    }
}

#[derive(Default)]
struct ShortWrites {
    bytes: Vec<u8>,
    flushes: usize,
}

impl Write for ShortWrites {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.bytes.write(&buf[..buf.len().min(2)])
    }

    fn flush(&mut self) -> io::Result<()> {
        self.flushes += 1;
        Ok(())
    }
}

#[test]
fn fragmented_session_flushes_each_response_and_recovers_after_errors() -> Result<()> {
    let mut input = handshake();
    let mut expected = [response(0, b"caps"), response(0, &[])].concat();
    for op in [0, 1, 10, 18, u32::MAX] {
        input.extend(request(op, &[]));
        expected.extend(response(3, &[]));
    }
    input.extend(request(2, &[]));
    expected.extend(response(5, &[]));
    for (op, name) in [
        (2, "insert"),
        (3, "sync"),
        (4, "scan"),
        (5, "get"),
        (6, "patch"),
        (7, "total"),
        (8, "above"),
        (9, "barrier"),
        (11, "next"),
        (12, "finish"),
        (13, "ids_above"),
        (14, "multi_get"),
        (15, "stream"),
        (16, "resume"),
        (17, "cancel"),
    ] {
        input.extend(request(op, b"\0\xff"));
        expected.extend(response(0, &[name.as_bytes(), b"\0\xff"].concat()));
    }
    let source = Fragmented {
        interrupted: false,
        rest: &input,
    };
    let mut output = ShortWrites::default();
    serve(source, &mut output, b"caps".to_vec(), || Ok(Echo))?;
    assert_eq!(output.bytes, expected);
    assert_eq!(output.flushes, 23);
    Ok(())
}

#[test]
fn no_open_until_both_handshake_steps_succeed() -> Result<()> {
    let hello = request(1, &[]);
    let caps = response(0, b"caps");
    for (input, expected) in [
        (vec![], vec![]),
        (hello.clone(), caps.clone()),
        ([request(10, &[]), handshake()].concat(), response(3, &[])),
        (request(1, &[1]), response(2, &[])),
        (
            [hello.clone(), request(2, &[])].concat(),
            [caps.clone(), response(3, &[])].concat(),
        ),
        (
            [hello, request(10, &[1])].concat(),
            [caps, response(2, &[])].concat(),
        ),
    ] {
        let mut output = Vec::new();
        serve(
            &input[..],
            &mut output,
            b"caps".to_vec(),
            || -> Result<Echo> { panic!("opened without confirmation") },
        )?;
        assert_eq!(output, expected);
    }
    Ok(())
}

#[test]
fn failed_open_ends_session_with_an_empty_typed_error() -> Result<()> {
    let input = [handshake(), request(4, &[])].concat();
    for (code, error) in [
        (1, Error::InvalidSchema),
        (2, Error::ContractMismatch),
        (3, Error::Unsupported),
        (4, Error::Corrupt),
        (5, Error::Conflict),
        (6, Error::Backpressure),
        (7, Error::OutOfSpace),
        (8, Error::Sealed),
        (9, Error::StaleOwner),
        (10, Error::InvalidSnapshot),
        (11, Error::UnknownOutcome),
        (12, Error::Io(ErrorKind::NotFound.into())),
    ] {
        let mut output = Vec::new();
        serve(&input[..], &mut output, vec![], || Err::<Echo, _>(error))?;
        assert_eq!(output, [response(0, &[]), response(code, &[])].concat());
    }
    Ok(())
}

#[test]
fn malformed_frames_cannot_resynchronize_on_embedded_requests() {
    let oversized = (MAX_PAYLOAD + 1).to_le_bytes();
    for bad in [
        message(b"MPB1", 2, &[]),
        [b"MPB2\x02\0\0\0".as_slice(), &oversized].concat(),
    ] {
        let input = [handshake(), bad, request(2, &[1])].concat();
        let mut output = Vec::new();
        assert!(matches!(
            serve(&input[..], &mut output, vec![], || Ok(Echo)),
            Err(Error::Corrupt)
        ));
        assert_eq!(output, response(0, &[]).repeat(2));
    }
    let mut output = Vec::new();
    let payload = vec![0; MAX_PAYLOAD as usize + 1];
    assert!(matches!(
        reply(&mut output, Ok(payload)),
        Err(Error::Corrupt)
    ));
    assert_eq!(output, [] as [u8; 0]);
}

#[test]
fn payload_limit_is_inclusive_in_both_directions() -> Result<()> {
    let limit = 32 * 1024 * 1024u32;
    let header = [b"MPB2\x02\0\0\0".as_slice(), &limit.to_le_bytes()].concat();
    let mut source = header
        .as_slice()
        .chain(io::repeat(0).take(u64::from(limit)));
    let (op, payload) = frame(&mut source)?.unwrap();
    assert_eq!(op, 2);
    assert_eq!(payload.len(), limit as usize);
    reply(&mut io::sink(), Ok(payload))
}

#[test]
fn broken_pipe_during_negotiation_prevents_open() {
    struct BrokenPipe;

    impl Write for BrokenPipe {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Err(ErrorKind::BrokenPipe.into())
        }
    }

    impl Read for BrokenPipe {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            Err(ErrorKind::BrokenPipe.into())
        }
    }

    let never = || -> Result<Echo> { panic!("opened after transport failure") };
    for result in [
        serve(BrokenPipe, io::sink(), vec![], never),
        serve(&handshake()[..], BrokenPipe, vec![], never),
    ] {
        assert!(matches!(result, Err(Error::Io(e)) if e.kind() == ErrorKind::BrokenPipe));
    }
}

#[test]
fn truncated_request_and_lost_reply_stop_dispatch() {
    let request = request(2, &[1, 2, 3]);
    for len in 1..request.len() {
        let input = [handshake().as_slice(), &request[..len]].concat();
        let mut output = Vec::new();
        assert!(
            matches!(serve(&input[..], &mut output, vec![], || Ok(Echo)),
            Err(Error::Io(e)) if e.kind() == ErrorKind::UnexpectedEof)
        );
        assert_eq!(output, response(0, &[]).repeat(2));
    }
    let input = [handshake().as_slice(), &request, &request].concat();
    let mut source = input.as_slice();
    let mut target = [0; 36];
    assert!(
        matches!(serve(&mut source, &mut target[..], vec![], || Ok(Echo)),
        Err(Error::Io(e)) if e.kind() == ErrorKind::WriteZero)
    );
    assert_eq!(source, request);
}

#[test]
fn output_failure_at_every_offset_stops_before_the_next_request() {
    let first = request(2, &[1, 2]);
    let input = [handshake(), first.clone(), first.clone()].concat();
    let hello = response(0, &[3]);
    let opened = response(0, &[]);
    let prefix = hello.len() + opened.len();
    let expected = [hello, opened, response(0, b"insert\x01\x02")].concat();
    for len in 0..expected.len() {
        let mut output = vec![0; len];
        let mut source = input.as_slice();
        assert!(
            matches!(serve(&mut source,&mut output[..],vec![3],||Ok(Echo)),Err(Error::Io(e)) if e.kind()==ErrorKind::WriteZero)
        );
        assert_eq!(output, expected[..len]);
        assert!(source.ends_with(&first));
        if len < prefix {
            assert!(source.ends_with(&first.repeat(2)));
        }
    }
}
