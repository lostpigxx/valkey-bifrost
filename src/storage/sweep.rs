//! Each page only nominates candidates. A stale scan never authorizes deletion.
use super::*;
use crate::protocol::MAX_KEY;

pub(super) fn entry<'a>(key: &'a [u8], raw: &[u8]) -> Result<(&'a [u8], u64)> {
    match key {
        [2, _, _, name @ ..] if name.len() <= MAX_KEY => {
            Ok((name, Record::decode(raw.to_vec())?.expires))
        }
        [3, _, _, hi, lo, body @ ..] => {
            let n = u16::from_be_bytes([*hi, *lo]) as usize;
            if n > MAX_KEY || !(n + 9..=n + 72).contains(&body.len()) {
                return Err(Error::Corrupt);
            }
            receipt::validate(raw, u16::from_be_bytes([key[1], key[2]]), &body[..n])?;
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
        self.sweep_details(slot)
            .await
            .map(|[data, receipts, _]| (data, receipts))
    }

    pub async fn sweep_details(&self, slot: u16) -> Result<[usize; 3]> {
        self.status(slot).await?.check(self.owner)?;
        let client = self.client().await?;
        let ts = client.current_timestamp().await.map_err(unavailable)?;
        let cutoff = ts.physical as u64;
        let version = ts.version();
        let (mut view, admitted) = ready_snapshot(client, ts).await?;
        let mut deleted = [0; 3];
        for kind in [2, 3, 5, 6, 7] {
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
                    if kind == 2 && object::is_collection(Some(&raw)) {
                        let name = &key[3..];
                        let bytes = view
                            .get(object::header_key(slot, name))
                            .await
                            .map_err(unavailable)?;
                        let h = object::Header::parse(bytes.as_deref())?;
                        if h.kind.marker() != raw {
                            return Err(Error::Corrupt);
                        }
                        check_snapshot(client, version).await?;
                        if !h.live(cutoff)
                            && self
                                .retire(admitted, slot, name, Candidate::Expired(h))
                                .await?
                        {
                            deleted[0] += 1;
                        }
                        continue;
                    }
                    if kind >= 5 {
                        if kind == 6 && !raw.is_empty()
                            || kind == 7 && raw.len() > crate::protocol::MAX_FIELD
                        {
                            return Err(Error::Corrupt);
                        }
                        let (name, generation, _) = object::field_parts(&key)?;
                        if self
                            .retire(
                                admitted,
                                slot,
                                name,
                                Candidate::Field(&key, generation, &raw),
                            )
                            .await?
                        {
                            deleted[2] += 1;
                        }
                        continue;
                    }
                    let (_, expires) = entry(&key, &raw)?;
                    if expires != 0
                        && expires <= cutoff
                        && self.remove_expired(admitted, slot, key, raw).await?
                    {
                        deleted[(kind - 2) as usize] += 1;
                    }
                }
                if done {
                    break;
                }
            }
        }
        Ok(deleted)
    }

    async fn retire(
        &self,
        admitted: u64,
        slot: u16,
        name: &[u8],
        candidate: Candidate<'_>,
    ) -> Result<bool> {
        if crate::protocol::key_slot(name) != slot || name.len() > MAX_KEY {
            return Err(Error::Corrupt);
        }
        #[cfg(feature = "fault-injection")]
        tikv_client::test_gate::pause("candidate").await;
        let meta = stripe_key(slot, stripe(name));
        let data = data_key(slot, name);
        let head = object::header_key(slot, name);
        let client = self.client().await?;
        let (mut tx, current) = lock_set(
            &self.metrics,
            client,
            slot,
            Targets::single(&meta, &data),
            Some(admitted),
        )
        .await?;
        let staged = async {
            let mut state = State::decode(Some(current.get(&meta).ok_or(Error::Corrupt)?.clone()))?;
            state.check(self.owner)?;
            let raw = tx.get_for_update(head.clone()).await.map_err(unavailable)?;
            let active = if object::is_collection(current.get(&data).map(Vec::as_slice)) {
                Some(object::Header::checked(
                    raw.as_deref(),
                    state,
                    current.get(&data).map(Vec::as_slice),
                )?)
            } else {
                if raw.is_some() {
                    return Err(Error::Corrupt);
                }
                if let Some(v) = current.get(&data) {
                    Record::decode(v.clone())?;
                }
                None
            };
            let changes = match candidate {
                Candidate::Expired(old) => {
                    let now = client
                        .current_timestamp()
                        .await
                        .map_err(unavailable)?
                        .physical as u64;
                    stamp::revision(current.get(&stamp::key(&data)), state)?;
                    if active != Some(old) || old.live(now) {
                        return Ok(false);
                    }
                    state.revision = state.revision.checked_add(1).ok_or(Error::Overflow)?;
                    vec![
                        Mutation::Put(meta.into(), state.encode()),
                        stamp::put(&data, state),
                        Mutation::Delete(data.into()),
                        Mutation::Delete(head.into()),
                    ]
                }
                Candidate::Field(key, generation, old) => {
                    if active.is_some_and(|h| h.generation == generation) {
                        return Ok(false);
                    }
                    if generation >= active.map_or(state.revision, |h| h.generation) {
                        return Err(Error::Corrupt);
                    }
                    let value = tx.get_for_update(key.to_vec()).await.map_err(unavailable)?;
                    if value.as_deref() != Some(old) {
                        return Ok(false);
                    }
                    vec![Mutation::Delete(key.to_vec().into())]
                }
            };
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

    async fn remove_expired(
        &self,
        admitted: u64,
        slot: u16,
        key: Vec<u8>,
        candidate: Vec<u8>,
    ) -> Result<bool> {
        #[cfg(feature = "fault-injection")]
        tikv_client::test_gate::pause("candidate").await;
        let (name, _) = entry(&key, &candidate)?;
        let meta = stripe_key(slot, stripe(name));
        let client = self.client().await?;
        let (mut tx, mut current) = lock_set(
            &self.metrics,
            client,
            slot,
            Targets::single(&meta, &key),
            Some(admitted),
        )
        .await?;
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
                stamp::revision(current.get(&stamp::key(&key)), state)?;
                state.revision = state.revision.checked_add(1).ok_or(Error::Overflow)?;
                changes.push(stamp::put(&key, state));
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

enum Candidate<'a> {
    Expired(object::Header),
    Field(&'a [u8], u64, &'a [u8]),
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
        let admitted = recovery::current(client).await.unwrap();
        let mut cleanup = Box::pin(db.remove_expired(admitted, slot, key.clone(), stale.clone()));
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
        // A candidate from another incarnation must fail even if the value
        // changed and rechecking the bytes alone would be a harmless no-op.
        assert_eq!(
            db.remove_expired(admitted ^ 1, slot, key.clone(), stale.clone())
                .await,
            Err(Error::Corrupt)
        );
        assert_eq!(db.execute(get()).await, Ok(Reply::Value(Some(new.value))));
        assert_eq!(db.status(slot).await.unwrap().revision, 2);
        db.transfer(slot, 2).await.unwrap();
        assert_eq!(
            db.remove_expired(admitted, slot, key, stale).await,
            Err(Error::Fenced)
        );
        assert_eq!(db.sweep(slot).await, Err(Error::Fenced));
    }
}
