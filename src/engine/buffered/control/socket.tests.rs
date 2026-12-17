use super::*;

#[test]
fn late_request_after_owner_drop_gets_no_receipt() -> Result<()> {
    let (mut client, mut server) = UnixStream::pair()?;
    client.write_all(SYNC)?;
    client.shutdown(Shutdown::Write)?;
    assert!(matches!(
        serve(&mut server, &Weak::new(), &AtomicBool::new(false)),
        Err(Error::StaleOwner)
    ));
    drop(server);
    assert_eq!(client.read(&mut [0])?, 0);
    Ok(())
}
