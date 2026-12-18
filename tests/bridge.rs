//! Wire contract exercised against a real owner process and partition.
use std::{
    io::{self, Write},
    path::Path,
    process::{Command, Stdio},
};

fn frame(magic: &[u8], code: u32, payload: &[u8]) -> Vec<u8> {
    let len = u32::try_from(payload.len()).unwrap();
    [magic, &code.to_le_bytes(), &len.to_le_bytes(), payload].concat()
}

fn request(op: u32, payload: &[u8]) -> Vec<u8> {
    frame(b"MPB2", op, payload)
}

fn ok(payload: &[u8]) -> Vec<u8> {
    frame(b"MPR2", 0, payload)
}

fn unsupported() -> Vec<u8> {
    frame(b"MPR2", 3, &[])
}

fn exchange(
    file: &Path,
    mode: &str,
    profile: &str,
    requests: &[Vec<u8>],
    responses: &[Vec<u8>],
    success: bool,
) -> io::Result<()> {
    let mut child = Command::new(env!("CARGO_BIN_EXE_mpblaze"))
        .args(["bridge", mode, profile])
        .arg(file)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let sent = child.stdin.take().unwrap().write_all(&requests.concat());
    let output = child.wait_with_output()?;
    sent?;
    assert_eq!(output.status.success(), success, "{output:?}");
    assert_eq!(output.stdout, responses.concat());
    assert_eq!(output.stderr.is_empty(), success);
    Ok(())
}

fn encoded_trade() -> Vec<u8> {
    let mut row = 1u32.to_le_bytes().to_vec();
    row.extend(9_007_199_254_740_993u64.to_le_bytes());
    row.extend(123_400i128.to_le_bytes());
    row.extend(1_700_000_000_000_000_001i64.to_le_bytes());
    row.extend(4u64.to_le_bytes());
    row.push(1);
    row
}

#[test]
fn owner_requires_negotiation_and_preserves_binary_rows_across_reopen() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("bridge with spaces.mpart");
    let hello = || request(1, &[]);
    let open = || request(10, &[]);
    let caps = |suffix: &str| {
        ok(format!(
            "{}\n1\nmutable\nhello,scan,get,total,above,next,finish,ids_above,multi_get{suffix}\ngt,count,sum",
            env!("CARGO_PKG_VERSION")
        ).as_bytes())
    };
    let writable = || caps(",insert,sync,barrier,patch");

    exchange(&file, "invalid", "append", &[], &[], false)?;
    exchange(&file, "create", "invalid", &[], &[], false)?;
    exchange(&file, "create", "append", &[open()], &[unsupported()], true)?;
    exchange(&file, "create", "mutable", &[hello()], &[writable()], true)?;
    exchange(
        &file,
        "create",
        "mutable",
        &[hello(), b"MPB2".to_vec()],
        &[writable()],
        false,
    )?;
    exchange(
        &file,
        "create",
        "mutable",
        &[hello(), request(10, &[1])],
        &[writable(), frame(b"MPR2", 2, &[])],
        true,
    )?;
    assert!(!file.exists());

    let row = encoded_trade();
    let ticket = 1u64.to_le_bytes();
    exchange(
        &file,
        "create",
        "mutable",
        &[hello(), open(), request(2, &row), request(3, &[])],
        &[writable(), ok(&[]), ok(&ticket), ok(&ticket)],
        true,
    )?;
    let mut point = row.clone();
    point.extend(ticket);
    point.extend(0u32.to_le_bytes());
    let mut total = ticket.to_vec();
    total.push(1);
    total.extend(123_400i128.to_le_bytes());
    let id = &row[4..12];
    exchange(
        &file,
        "open",
        "mutable",
        &[
            hello(),
            open(),
            request(5, id),
            request(14, &[&[2, 0, 0, 0][..], id, &[0; 8]].concat()),
            request(6, &[]),
            request(7, &[]),
            request(8, &[0; 16]),
            request(9, &ticket),
            request(11, &[]),
            request(12, &[]),
            request(13, &[0; 16]),
        ],
        &[
            writable(),
            ok(&[]),
            ok(&point),
            ok(&[&[2, 0, 0, 0, 255][..], &point, &[0]].concat()),
            frame(b"MPR2", 2, &[]),
            ok(&total),
            ok(&[&[0][..], &row].concat()),
            ok(&ticket),
            frame(b"MPR2", 10, &[]),
            ok(&[]),
            ok(&[&[0, 1, 0, 0, 0][..], id].concat()),
        ],
        true,
    )?;
    let scan = || request(4, &[]);
    let rows = || ok(&[&[0][..], &row].concat());
    exchange(
        &file,
        "open",
        "mutable",
        &[hello(), open(), hello(), open(), scan()],
        &[writable(), ok(&[]), unsupported(), unsupported(), rows()],
        true,
    )?;
    exchange(
        &file,
        "read",
        "mutable",
        &[hello(), open(), request(2, &row), scan()],
        &[caps(""), ok(&[]), unsupported(), rows()],
        true,
    )?;
    Ok(())
}

#[cfg(unix)]
#[test]
fn bridge_requires_text_mode_and_profile_but_accepts_native_paths() -> io::Result<()> {
    use std::{ffi::OsStr, os::unix::ffi::OsStrExt};
    let root = tempfile::tempdir()?;
    let bad = OsStr::from_bytes(&[0xff]);
    let file = root.path().join(bad);
    let supported = match std::fs::File::create_new(&file) {
        Ok(probe) => {
            drop(probe);
            std::fs::remove_file(&file)?;
            true
        }
        Err(_) => false,
    };
    for args in [[bad, OsStr::new("append")], [OsStr::new("create"), bad]] {
        let out = Command::new(env!("CARGO_BIN_EXE_mpblaze"))
            .arg("bridge")
            .args(args)
            .arg(&file)
            .output()?;
        assert!(!out.status.success());
        assert!(!file.exists());
    }
    let hello = format!(
        "{}\n1\nappend\nhello,scan,get,total,above,next,finish,ids_above,multi_get,stream,resume,cancel,insert,sync,barrier\ngt,count,sum",
        env!("CARGO_PKG_VERSION")
    );
    exchange(
        &file,
        "create",
        "append",
        &[request(1, &[]), request(10, &[])],
        &[
            ok(hello.as_bytes()),
            if supported {
                ok(&[])
            } else {
                frame(b"MPR2", 12, &[])
            },
        ],
        true,
    )?;
    assert_eq!(file.is_file(), supported);
    Ok(())
}
