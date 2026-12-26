//! Same-slot commands share one snapshot or one transaction. No splitting into
//! independent commands after any failure.
use super::*;
use std::collections::{BTreeMap, BTreeSet};

type Pairs = BTreeMap<Vec<u8>, Vec<u8>>;

fn authorized(root: State, raw: Option<&Vec<u8>>, owner: Owner) -> Result<State> {
    let state = match raw {
        Some(v) => State::decode(Some(v.clone()))?,
        None => root,
    };
    state.check(owner)?;
    Ok(state)
}

impl Store {
    fn read_many(&self, slot: u16, names: &[Vec<u8>], view: &Map, now: u64) -> Result<Reply> {
        let root = State::root(view.get(&slot_key(slot)).cloned())?;
        root.check(self.owner)?;
        let mut items = Vec::with_capacity(names.len());
        for name in names {
            authorized(root, view.get(&stripe_key(slot, stripe(name))), self.owner)?;
            let record = view
                .get(&data_key(slot, name))
                .filter(|v| !object::is_collection(Some(v)))
                .cloned()
                .map(Record::decode)
                .transpose()?;
            items.push(record.filter(|r| r.live(now)).map(|r| r.value));
        }
        Ok(Reply::Values(items))
    }

    pub(super) async fn mget(&self, slot: u16, names: &[Vec<u8>]) -> Result<Reply> {
        if let Backend::Memory(db) = &self.backend {
            let db = db.lock().await;
            return self.read_many(slot, names, &db, now_ms()?);
        }
        let mut keys = BTreeSet::from([slot_key(slot)]);
        for name in names {
            keys.insert(stripe_key(slot, stripe(name)));
            keys.insert(data_key(slot, name));
        }
        let client = self.client().await?;
        let ts = client.current_timestamp().await.map_err(unavailable)?;
        let now = ts.physical as u64;
        let mut view = client
            .snapshot(ts, TransactionOptions::new_optimistic().read_only())
            .with_read_locks(self.reads.locks.clone());
        let values = by_key(view.batch_get(keys).await.map_err(unavailable)?);
        self.read_many(slot, names, &values, now)
    }

    fn replacements(&self, slot: u16, pairs: &Pairs, current: &Map) -> Result<(Map, Vec<Vec<u8>>)> {
        let root_key = slot_key(slot);
        let root = State::root(current.get(&root_key).cloned())?;
        root.check(self.owner)?;
        let mut updates = Map::new();
        let mut removed = Vec::new();
        let mut states = BTreeMap::new();
        for (name, value) in pairs {
            let meta = stripe_key(slot, stripe(name));
            let initial = authorized(root, current.get(&meta), self.owner)?;
            let state = states.entry(meta).or_insert(initial);
            state.revision = state.revision.checked_add(1).ok_or(Error::Overflow)?;
            let key = data_key(slot, name);
            if let Some(old) = current.get(&key) {
                if object::is_collection(Some(old)) {
                    let k = object::header_key(slot, name);
                    object::Header::checked(
                        current.get(&k).map(Vec::as_slice),
                        initial,
                        Some(old),
                    )?;
                    removed.push(k);
                } else {
                    Record::decode(old.clone())?;
                }
            }
            // MSET unconditionally replaces the old value and removes its TTL.
            updates.insert(
                key,
                Record {
                    expires: 0,
                    value: value.clone(),
                }
                .encode(),
            );
        }
        updates.insert(root_key, root.encode_root());
        updates.extend(states.into_iter().map(|(k, v)| (k, v.encode())));
        Ok((updates, removed))
    }

    pub(super) async fn mset(&self, req: &Request, pairs: &Pairs) -> Result<Reply> {
        let slot = req.slot;
        if let Backend::Memory(db) = &self.backend {
            let mut db = db.lock().await;
            let (updates, removed) = self.replacements(slot, pairs, &db)?;
            for k in removed {
                db.remove(&k);
                object::discard_fields(&mut db, slot, &k[3..]);
            }
            db.extend(updates);
            return Ok(Reply::Ok);
        }
        let client = self.client().await?;
        let ids: BTreeSet<_> = pairs.keys().map(|k| stripe(k)).collect();
        let lanes = ids.iter().map(|&id| lane_index(slot, id)).collect();
        let _tickets = Lane::enter_all(&self.lanes, &lanes, req).await?;
        let metadata = ids.into_iter().map(|id| stripe_key(slot, id)).collect();
        let data = pairs.keys().map(|k| data_key(slot, k)).collect();
        let (mut tx, mut current) =
            lock_set(&self.metrics, client, slot, Targets::Many(metadata, data)).await?;
        let staged = async {
            let headers: Vec<_> = pairs
                .keys()
                .filter(|k| {
                    object::is_collection(current.get(&data_key(slot, k)).map(Vec::as_slice))
                })
                .map(|k| object::header_key(slot, k))
                .collect();
            if !headers.is_empty() {
                current.extend(by_key(
                    tx.batch_get_for_update(headers)
                        .await
                        .map_err(unavailable)?,
                ));
            }
            let (updates, removed) = self.replacements(slot, pairs, &current)?;
            let changes = updates
                .into_iter()
                .map(|(k, v)| Mutation::Put(k.into(), v))
                .chain(removed.into_iter().map(|k| Mutation::Delete(k.into())))
                .collect();
            self.metrics.stage(&mut tx, changes)?;
            Ok(Reply::Ok)
        }
        .await;
        finish(&self.metrics, tx, staged).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::key_slot;

    #[tokio::test]
    #[ignore = "requires isolated TiKV via tests/stack.py"]
    async fn multi_corruption_rejects_every_mutation_and_fences_all_keys() {
        let pd = std::env::var("BIFROST_TEST_PD").unwrap();
        let db = Store::tikv(vec![pd], Owner::default()).with_cache(4);
        let a = b"{atomic}a";
        let b = b"{atomic}b";
        let slot = key_slot(a);
        let set = || Request::parse(slot, &[b"BR.MSET", a, b"new", b, b"new"]).unwrap();
        let get = || Request::parse(slot, &[b"BR.MGET", a, b]).unwrap();
        let first = || Request::parse(slot, &[b"BR.GET", a]).unwrap();
        db.execute(Request::parse(slot, &[b"BR.MSET", a, b"old", b, b"old"]).unwrap())
            .await
            .unwrap();
        let expected = db.status(slot).await.unwrap();
        assert_eq!(expected.revision, 2);
        let mut corrupt = begin(db.client().await.unwrap()).await.unwrap();
        corrupt.put(data_key(slot, b), vec![0; 7]).await.unwrap();
        assert!(corrupt.commit().await.unwrap().is_some());
        assert_eq!(db.execute(set()).await, Err(Error::Corrupt));
        assert_eq!(db.status(slot).await, Ok(expected));
        assert_eq!(
            db.execute(first()).await,
            Ok(Reply::Value(Some(b"old".to_vec())))
        );
        assert_eq!(db.execute(get()).await, Err(Error::Corrupt));
        db.transfer(slot, 2).await.unwrap();
        assert_eq!(db.execute(get()).await, Err(Error::Fenced));
        assert_eq!(db.execute(set()).await, Err(Error::Fenced));
    }

    #[tokio::test]
    #[ignore = "requires isolated TiKV via tests/stack.py"]
    async fn multi_reserves_all_lanes_before_waiting() {
        let pd = std::env::var("BIFROST_TEST_PD").unwrap();
        let db = Store::tikv(vec![pd], Owner::default());
        db.client().await.unwrap();
        let (a, b) = (b"{fifo}a", b"{fifo}b");
        let slot = key_slot(a);
        assert_ne!(stripe(a), stripe(b));
        let set = Request::parse(slot, &[b"BR.MSET", a, b"2", b, b"7"]).unwrap();
        let held = db.lanes[lane_index(slot, stripe(a))].enter(&set).await;
        let inc = Request::parse(slot, &[b"BR.INCR", b]).unwrap();
        let (x, y, ()) = tokio::join!(biased; db.execute(set),db.execute(inc),async {drop(held)});
        assert_eq!(x, Ok(Reply::Ok));
        assert_eq!(y, Ok(Reply::Number(8)));
        assert_eq!(db.status(slot).await.unwrap().revision, 3);
    }
}
