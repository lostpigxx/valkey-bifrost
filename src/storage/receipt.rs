//! A receipt is immutable until its deadline. Never use a cached data value
//! as evidence for the outcome of an earlier increment.
use super::*;
use crate::protocol::RequestId;

pub(super) fn key(slot: u16, name: &[u8], id: &RequestId) -> Vec<u8> {
    [
        &[3][..],
        &slot.to_be_bytes(),
        &(name.len() as u16).to_be_bytes(),
        name,
        &id.deadline.to_be_bytes(),
        &id.nonce,
    ]
    .concat()
}

pub(super) fn write_key(req: &Request) -> Option<(Vec<u8>, i64)> {
    match &req.op {
        Operation::IncrOnce(delta, id) => Some((key(req.slot, &req.key, id), *delta)),
        _ => None,
    }
}

pub(super) fn encode(delta: i64, reply: &Result<Reply>) -> Result<Vec<u8>> {
    let Ok(Reply::Number(n)) = reply else {
        return Err(Error::Corrupt);
    };
    Ok([delta.to_be_bytes(), n.to_be_bytes()].concat())
}

pub(super) fn lookup(op: &Operation, raw: Option<&[u8]>, now: u64) -> Result<Option<Reply>> {
    let (delta, id) = match op {
        Operation::IncrOnce(n, id) => (Some(*n), id),
        Operation::Result(id) => (None, id),
        _ => return Ok(None),
    };
    id.check(now)?;
    let Some(raw) = raw else { return Ok(None) };
    let bytes: &[u8; 16] = raw.try_into().map_err(|_| Error::Corrupt)?;
    let saved = i64::from_be_bytes(bytes[..8].try_into().unwrap());
    if delta.is_some_and(|n| n != saved) {
        return Err(Error::IdConflict);
    }
    Ok(Some(Reply::Number(i64::from_be_bytes(
        bytes[8..].try_into().unwrap(),
    ))))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "requires isolated TiKV via tests/stack.py"]
    async fn receipt_recovers_unknown_across_handoff() {
        let pd = std::env::var("BIFROST_TEST_PD").unwrap();
        let db = Store::tikv(vec![pd.clone()], Owner::default());
        let slot = 3101;
        let id = format!("{}:lost", now_ms().unwrap() + 60_000);
        let inc =
            || Request::parse(slot, &[b"BR.INCRBY", b"k", b"3", b"ID", id.as_bytes()]).unwrap();
        let read = || Request::parse(slot, &[b"BR.RESULT", b"k", id.as_bytes()]).unwrap();
        db.lose_ack.store(true, Relaxed);
        assert_eq!(db.execute(inc()).await, Err(Error::Unknown));
        assert_eq!(db.execute(read()).await, Ok(Reply::Number(3)));
        let state = db.transfer(slot, 2).await.unwrap();
        assert_eq!(state.revision, 1);
        assert_eq!(db.execute(inc()).await, Err(Error::Fenced));
        assert_eq!(db.execute(read()).await, Err(Error::Fenced));
        let new = Store::tikv(vec![pd], state.owner);
        assert_eq!(new.execute(read()).await, Ok(Reply::Number(3)));
        assert_eq!(new.execute(inc()).await, Ok(Reply::Number(3)));
        assert_eq!(new.status(slot).await, Ok(state));
        assert_eq!(
            new.execute(Request::parse(slot, &[b"BR.GET", b"k"]).unwrap())
                .await,
            Ok(Reply::Value(Some(b"3".to_vec())))
        );
    }

    #[test]
    fn receipt_deadline_and_corruption() {
        let id = RequestId {
            deadline: 90_000_000,
            nonce: vec![0, 255],
        };
        assert_eq!(id.check(3_600_000), Ok(()));
        assert_eq!(id.check(3_599_999), Err(Error::Expiration));
        assert_eq!(id.check(id.deadline), Err(Error::IdExpired));
        assert_eq!(
            lookup(&Operation::Result(id), Some(&[0; 15]), 89_999_999),
            Err(Error::Corrupt)
        );
    }
}
