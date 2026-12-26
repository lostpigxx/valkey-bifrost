//! Per-key last write. A deleted name keeps one high-water mark until
//! an offline restore invalidates all tokens for the old incarnation.
use super::*;

pub(super) fn incarnation(raw: Option<&Vec<u8>>) -> Result<u64> {
    let Some(bytes) = raw else { return Ok(0) };
    let n = u64::from_be_bytes(bytes.as_slice().try_into().map_err(|_| Error::Corrupt)?);
    if n == 0 {
        return Err(Error::Corrupt);
    }
    Ok(n)
}

pub(super) fn key(data: &[u8]) -> Vec<u8> {
    debug_assert_eq!(data[0], 2);
    let mut out = data.to_vec();
    out[0] = 8;
    out
}

pub(super) fn revision(raw: Option<&Vec<u8>>, state: State) -> Result<u64> {
    let Some(raw) = raw else { return Ok(0) };
    let n = u64::from_be_bytes(raw.as_slice().try_into().map_err(|_| Error::Corrupt)?);
    if n == 0 || n > state.revision {
        return Err(Error::Corrupt);
    }
    Ok(n)
}

pub(super) fn put(data: &[u8], state: State) -> Mutation {
    Mutation::Put(key(data).into(), state.revision.to_be_bytes().to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn stamps_track_business_changes_and_survive_delete() {
        let db = Store::memory();
        let name = b"{demo}key";
        let slot = 903;
        let Backend::Memory(map) = &db.backend else {
            unreachable!()
        };
        let k = key(&data_key(slot, name));
        let meta = stripe_key(slot, stripe(name));
        let mut last = 0;
        for args in [
            vec![b"BR.SET".as_slice(), name, b"0"],
            vec![b"BR.INCR", name],
            vec![b"BR.DEL", name],
            vec![b"BR.HSET", name, b"f", b""],
            vec![b"BR.HDEL", name, b"f"],
            vec![b"BR.SADD", name, b""],
            vec![b"BR.SREM", name, b""],
            vec![b"BR.ZADD", name, b"3", b"m"],
            vec![b"BR.ZREM", name, b"m"],
            vec![b"BR.RPUSH", name, b"x"],
            vec![b"BR.PEXPIRE", name, b"60000"],
            vec![b"BR.PERSIST", name],
            vec![b"BR.LPOP", name],
            vec![b"BR.MSET", name, b"0"],
        ] {
            db.execute(Request::parse(slot, &args).unwrap())
                .await
                .unwrap();
            let view = map.lock().await;
            let state = State::decode(view.get(&meta).cloned()).unwrap();
            last += 1;
            assert_eq!(revision(view.get(&k), state), Ok(last));
        }
        for bad in [vec![0; 8], vec![0; 7], vec![255; 8]] {
            assert_eq!(revision(Some(&bad), State::default()), Err(Error::Corrupt));
        }
    }
}
