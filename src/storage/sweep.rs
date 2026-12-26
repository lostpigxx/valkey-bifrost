//! Each page only nominates candidates. A stale scan never authorizes deletion.
use super::*;
use crate::protocol::MAX_KEY;

pub(super) fn entry<'a>(key: &'a [u8], raw: &[u8]) -> Result<(&'a [u8], u64)> {
    match key {
        [2, _, _, name @ ..] if name.len() <= MAX_KEY => {
            Ok((name, Record::decode(raw.to_vec())?.expires))
        }
        [3, _, _, hi, lo, body @ ..] => {
            receipt::decode(raw)?;
            let n = u16::from_be_bytes([*hi, *lo]) as usize;
            if n > MAX_KEY || !(n + 9..=n + 72).contains(&body.len()) {
                return Err(Error::Corrupt);
            }
            let end = u64::from_be_bytes(body[n..n + 8].try_into().unwrap());
            if end == 0 || end > i64::MAX as u64 {
                return Err(Error::Corrupt);
            }
            Ok((&body[..n], end))
        }
        _ => Err(Error::Corrupt),
    }
}

pub(super) fn prefix(kind: u8, slot: u16) -> Vec<u8> {
    let [hi, lo] = slot.to_be_bytes();
    vec![kind, hi, lo]
}

impl Store {
    /// One pass over a slot. Each deletion commits separately.
    pub async fn sweep(&self, slot: u16) -> Result<(usize, usize)> {
        self.status(slot).await?.check(self.owner)?;
        let client = self.client().await?;
        let ts = client.current_timestamp().await.map_err(unavailable)?;
        let cutoff = ts.physical as u64;
        let version = ts.version();
        let mut view = client.snapshot(ts, TransactionOptions::new_optimistic().read_only());
        let mut deleted = [0; 2];
        for kind in [2, 3] {
            let mut start = prefix(kind, slot);
            let end = prefix(kind, slot + 1);
            loop {
                let page = view
                    .scan(start.clone()..end.clone(), 8)
                    .await
                    .map_err(unavailable)?;
                #[cfg(feature = "fault-injection")]
                tikv_client::test_gate::pause("sweep_page").await;
                check_snapshot(client, version).await?;
                let mut done = true;
                for KvPair(k, raw) in page {
                    done = false;
                    let key: Vec<u8> = k.into();
                    start = key.clone();
                    start.push(0);
                    let (_, expires) = entry(&key, &raw)?;
                    if expires != 0
                        && expires <= cutoff
                        && self.remove_expired(slot, key, raw).await?
                    {
                        deleted[(kind - 2) as usize] += 1;
                    }
                }
                if done {
                    break;
                }
            }
        }
        Ok((deleted[0], deleted[1]))
    }

    async fn remove_expired(&self, slot: u16, key: Vec<u8>, candidate: Vec<u8>) -> Result<bool> {
        #[cfg(feature = "fault-injection")]
        tikv_client::test_gate::pause("candidate").await;
        let (name, _) = entry(&key, &candidate)?;
        let meta = stripe_key(slot, stripe(name));
        let client = self.client().await?;
        let (mut tx, mut current) =
            lock_current(&self.metrics, client, slot, Some((&meta, &key))).await?;
        let staged = async {
            let mut changes = Vec::new();
            let mut state = locked_state(slot, &meta, &mut current, &mut changes)?;
            state.check(self.owner)?;
            let Some(raw) = current.get(&key).filter(|v| **v == candidate) else {
                return Ok(false);
            };
            let now = client
                .current_timestamp()
                .await
                .map_err(unavailable)?
                .physical as u64;
            let (_, expires) = entry(&key, raw)?;
            if expires == 0 || expires > now {
                return Ok(false);
            }
            if key[0] == 2 {
                state.revision = state.revision.checked_add(1).ok_or(Error::Overflow)?;
                changes.push(Mutation::Put(meta.into(), state.encode()));
            }
            changes.push(Mutation::Delete(key.into()));
            self.metrics.stage(&mut tx, changes)?;
            Ok(true)
        }
        .await;
        if staged == Ok(false) {
            self.metrics.rollback(&mut tx).await?;
            return Ok(false);
        }
        finish(&self.metrics, tx, staged).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    #[ignore = "requires isolated TiKV via tests/stack.py"]
    async fn stale_cleanup_waits_for_overwrite_and_checks_authority() {
        let pd = std::env::var("BIFROST_TEST_PD").unwrap();
        let db = Store::tikv(vec![pd], Owner::default()).with_cache(4);
        let slot = 3201;
        let key = data_key(slot, b"k");
        let meta = stripe_key(slot, stripe(b"k"));
        let get = || Request::parse(slot, &[b"BR.GET", b"k"]).unwrap();
        db.execute(Request::parse(slot, &[b"BR.SET", b"k", b"old", b"EX", b"1"]).unwrap())
            .await
            .unwrap();
        assert_eq!(
            db.execute(get()).await,
            Ok(Reply::Value(Some(b"old".to_vec())))
        );
        let client = db.client().await.unwrap();
        let (mut writer, mut locked) = lock_current(&db.metrics, client, slot, Some((&meta, &key)))
            .await
            .unwrap();
        let stale = locked.remove(&key).unwrap();
        let mut state = State::decode(locked.remove(&meta)).unwrap();
        state.revision += 1;
        let mut cleanup = Box::pin(db.remove_expired(slot, key.clone(), stale.clone()));
        tokio::time::sleep(Duration::from_millis(1050)).await;
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut cleanup)
                .await
                .is_err()
        );
        let new = Record {
            expires: now_ms().unwrap() + 60_000,
            value: b"renewed".to_vec(),
        };
        db.metrics
            .stage(
                &mut writer,
                vec![
                    Mutation::Put(meta.into(), state.encode()),
                    Mutation::Put(key.clone().into(), new.encode()),
                ],
            )
            .unwrap();
        db.metrics.commit(&mut writer).await.unwrap();
        assert_eq!(cleanup.await, Ok(false));
        assert_eq!(db.execute(get()).await, Ok(Reply::Value(Some(new.value))));
        assert_eq!(db.status(slot).await.unwrap().revision, 2);
        db.transfer(slot, 2).await.unwrap();
        assert_eq!(
            db.remove_expired(slot, key, stale).await,
            Err(Error::Fenced)
        );
        assert_eq!(db.sweep(slot).await, Err(Error::Fenced));
    }
}
