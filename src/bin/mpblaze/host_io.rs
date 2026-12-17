//! Length-delimited requests over a private pair of pipes.
use mpblaze_base::{
    Error, Result,
    bindings::{Bridge, Request},
    engine::TradeBridge,
};
use std::{
    io::{self, Read, Write},
    path::Path,
};

const MAX_PAYLOAD: u32 = 32 * 1024 * 1024;
const HELLO: u32 = 1;
const OPEN: u32 = 10;

pub(super) fn run(mode: &str, profile: &str, file: &Path) -> Result<()> {
    let (create, read_only) = match mode {
        "create" => (true, false),
        "open" => (false, false),
        "read" => (false, true),
        _ => return Err(Error::Unsupported),
    };
    let mutable = match profile {
        "append" => false,
        "mutable" => true,
        _ => return Err(Error::Unsupported),
    };
    serve(
        io::stdin().lock(),
        io::stdout().lock(),
        TradeBridge::hello(mutable, read_only),
        || TradeBridge::open(file, mutable, create, read_only),
    )
}

fn serve<B: Bridge>(
    mut input: impl Read,
    mut output: impl Write,
    hello: Vec<u8>,
    open: impl FnOnce() -> Result<B>,
) -> Result<()> {
    // Let the adapter reject the advertised contract before touching the file.
    for (expected, answer) in [(HELLO, Some(hello)), (OPEN, None)] {
        let Some((op, payload)) = frame(&mut input)? else {
            return Ok(());
        };
        if op != expected {
            return reply(&mut output, Err(Error::Unsupported));
        }
        if !payload.is_empty() {
            return reply(&mut output, Err(Error::ContractMismatch));
        }
        if let Some(bytes) = answer {
            reply(&mut output, Ok(bytes))?;
        }
    }
    let bridge = match open() {
        Ok(bridge) => bridge,
        Err(error) => return reply(&mut output, Err(error)),
    };
    reply(&mut output, Ok(Vec::new()))?;
    while let Some((op, payload)) = frame(&mut input)? {
        let result = operation(op).and_then(|name| {
            bridge.invoke(Request {
                operation: name.into(),
                payload,
            })
        });
        reply(&mut output, result.map(|response| response.payload))?;
    }
    Ok(())
}

fn operation(op: u32) -> Result<&'static str> {
    match op {
        2 => Ok("insert"),
        3 => Ok("sync"),
        4 => Ok("scan"),
        5 => Ok("get"),
        6 => Ok("patch"),
        7 => Ok("total"),
        8 => Ok("above"),
        9 => Ok("barrier"),
        11 => Ok("next"),
        12 => Ok("finish"),
        13 => Ok("ids_above"),
        _ => Err(Error::Unsupported),
    }
}

fn frame(input: &mut impl Read) -> Result<Option<(u32, Vec<u8>)>> {
    let mut magic = [0; 4];
    // EOF is a clean shutdown only before the first byte of a new frame.
    loop {
        match input.read(&mut magic) {
            Ok(0) => return Ok(None),
            Ok(n) => {
                input.read_exact(&mut magic[n..])?;
                break;
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error.into()),
        }
    }
    if &magic != b"MPB2" {
        return Err(Error::Corrupt);
    }
    let mut op = [0; 4];
    let mut len = [0; 4];
    input.read_exact(&mut op)?;
    input.read_exact(&mut len)?;
    let len = u32::from_le_bytes(len);
    if len > MAX_PAYLOAD {
        return Err(Error::Corrupt);
    }
    let mut payload = vec![0; len as usize];
    input.read_exact(&mut payload)?;
    Ok(Some((u32::from_le_bytes(op), payload)))
}

fn reply(output: &mut impl Write, result: Result<Vec<u8>>) -> Result<()> {
    let (code, payload) = match result {
        Ok(bytes) => (0, bytes),
        Err(error) => (status(&error), Vec::new()),
    };
    let len = u32::try_from(payload.len()).map_err(|_| Error::Corrupt)?;
    if len > MAX_PAYLOAD {
        return Err(Error::Corrupt);
    }
    output.write_all(b"MPR2")?;
    output.write_all(&code.to_le_bytes())?;
    output.write_all(&len.to_le_bytes())?;
    output.write_all(&payload)?;
    output.flush()?;
    Ok(())
}

fn status(error: &Error) -> u32 {
    match error {
        Error::InvalidSchema => 1,
        Error::ContractMismatch => 2,
        Error::Unsupported => 3,
        Error::Corrupt => 4,
        Error::Conflict => 5,
        Error::Backpressure => 6,
        Error::OutOfSpace => 7,
        Error::Sealed => 8,
        Error::StaleOwner => 9,
        Error::InvalidSnapshot => 10,
        Error::Io(_) => 12,
        // UnknownOutcome and future errors must never imply a safe retry.
        _ => 11,
    }
}

#[cfg(test)]
#[path = "host_io.tests.rs"]
mod tests;
