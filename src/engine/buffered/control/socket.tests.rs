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

#[test]
fn failed_publisher_never_sends_a_successful_barrier_reply() -> Result<()> {
    use crate::{
        engine::{QueueOptions, tests::trades},
        write::Writer,
    };
    let temp = tempfile::tempdir()?;
    let owner = Arc::new(Buffered::create(
        &temp.path().join("journal"),
        &trades::options(),
        QueueOptions::default(),
    )?);
    for stop in [true, false] {
        let (mut client, mut server) = UnixStream::pair()?;
        client.write_all(SYNC)?;
        client.shutdown(Shutdown::Write)?;
        if !stop {
            owner.interrupt_publisher()?;
            let mut batch = crate::write::Batch::durable(vec![trades::trade(2, 3)]);
            batch.durability = crate::write::Durability::Buffered;
            Writer::accept(owner.as_ref(), batch)?;
            assert!(matches!(
                Writer::force_sync(owner.as_ref()),
                Err(Error::UnknownOutcome)
            ));
        }
        assert!(serve(&mut server, &Arc::downgrade(&owner), &AtomicBool::new(stop)).is_err());
        drop(server);
        assert_eq!(client.read(&mut [0])?, 0);
    }
    Ok(())
}
