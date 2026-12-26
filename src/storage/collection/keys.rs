//! Whole-key operations share authority, TTL and generation rules across types.
use super::*;
use crate::protocol::{KeyOp, TransferMode};

mod compare;
mod scan;
mod version;

enum Live {
    String(Record),
    Collection(Header),
}

impl Plan<'_> {
    fn live_key(&self, name: &[u8]) -> Result<Option<Live>> {
        if let Some(h) = self.header(name)? {
            return Ok(h.live(self.now).then_some(Live::Collection(h)));
        }
        Ok(self
            .view
            .get(&data_key(self.slot, name))
            .cloned()
            .map(Record::decode)
            .transpose()?
            .filter(|r| r.live(self.now))
            .map(Live::String))
    }

    fn replace_string(&mut self, name: &[u8], record: Record) -> Result<()> {
        self.advance(name)?;
        self.changes
            .insert(data_key(self.slot, name), Some(record.encode()));
        let key = header_key(self.slot, name);
        if self.view.contains_key(&key) {
            self.changes.insert(key, None);
        }
        Ok(())
    }

    fn erase(&mut self, name: &[u8]) -> Result<()> {
        self.advance(name)?;
        self.changes.insert(data_key(self.slot, name), None);
        let k = header_key(self.slot, name);
        if self.view.contains_key(&k) {
            self.changes.insert(k, None);
        }
        Ok(())
    }

    // Only the current generation is copied. The input was enumerated after
    // locking its header, then read for update. No retired rows or receipts travel.
    fn clone_collection(&mut self, source: &[u8], dest: &[u8], mut h: Header) -> Result<()> {
        let old = object::prefix(self.slot, source, h.generation);
        let generation = self.advance(dest)?;
        let new = object::prefix(self.slot, dest, generation);
        let mut bytes = 0;
        for range in ranges(self.slot, source, h) {
            let mut count = 0;
            for (key, raw) in self.view.iter().filter(|(k, _)| range.contains(*k)) {
                let (_, _, field) = object::field_parts(key)?;
                match (h.kind, key[0]) {
                    (Kind::Hash, 5) if raw.len() <= crate::protocol::MAX_VALUE => {}
                    (Kind::Set, 5) if raw.is_empty() => {}
                    (Kind::List, 7)
                        if object::position(field)? < h.count as usize
                            && raw.len() <= crate::protocol::MAX_FIELD => {}
                    (Kind::ZSet, 5) => {
                        let score = crate::protocol::Score::decode(raw)?;
                        let order =
                            object::order_key(self.slot, source, h.generation, score, field);
                        if self.view.get(&order).map(Vec::as_slice) != Some(&[]) {
                            return Err(Error::Corrupt);
                        }
                    }
                    (Kind::ZSet, 6) if raw.is_empty() => {}
                    _ => return Err(Error::Corrupt),
                }
                if key[0] != 6 {
                    bytes += raw.len() + if key[0] == 7 { 0 } else { field.len() };
                }
                let mut output = new.clone();
                output[0] = key[0];
                output.extend_from_slice(&key[old.len()..]);
                self.changes.insert(output, Some(raw.clone()));
                count += 1;
            }
            if count != h.count {
                return Err(Error::Corrupt);
            }
        }
        if bytes != h.bytes as usize {
            return Err(Error::Corrupt);
        }
        h.generation = generation;
        self.publish(dest, h)
    }

    fn transfer_key(&mut self, source: &[u8], dest: &[u8], mode: TransferMode) -> Result<Reply> {
        let copy = matches!(mode, TransferMode::Copy | TransferMode::Replace);
        let input = self.live_key(source)?;
        let occupied = self.live_key(dest)?.is_some();
        let Some(input) = input else {
            return if copy {
                Ok(Reply::Number(0))
            } else {
                Err(Error::NoKey)
            };
        };
        if matches!(mode, TransferMode::RenameNx | TransferMode::Copy) && occupied {
            return Ok(Reply::Number(0));
        }
        if source != dest {
            if !copy {
                self.erase(source)?;
            }
            match input {
                Live::String(record) => self.replace_string(dest, record)?,
                Live::Collection(h) => self.clone_collection(source, dest, h)?,
            }
        }
        Ok(if mode == TransferMode::Rename {
            Reply::Ok
        } else {
            Reply::Number(1)
        })
    }

    pub(super) fn whole(mut self, req: &Request) -> Result<(Reply, Updates)> {
        let save = if let Operation::Keys(op, Some(id)) = &req.op {
            self.state(&req.key)?;
            let key = receipt::key(req.slot, &req.key, id);
            if let Some(reply) =
                receipt::lookup(&req.op, self.view.get(&key).map(Vec::as_slice), self.now)?
            {
                return Ok((reply, self.changes));
            }
            Some((key, op))
        } else {
            None
        };
        let reply = match &req.op {
            Operation::Keys(KeyOp::Transfer { dest, mode }, _) => {
                self.transfer_key(&req.key, dest, *mode)?
            }
            Operation::ExistsMany(names) => {
                let mut count = 0;
                for name in names {
                    count += i64::from(self.live_key(name)?.is_some());
                }
                Reply::Number(count)
            }
            Operation::Keys(KeyOp::SetAbsent(pairs), _) => {
                // Check all original values before choosing the last value per key.
                let mut conflict = false;
                let mut final_values = std::collections::BTreeMap::new();
                for (name, value) in pairs {
                    conflict |= self.live_key(name)?.is_some();
                    final_values.insert(name, value);
                }
                if !conflict {
                    for (name, value) in final_values {
                        self.replace_string(
                            name,
                            Record {
                                expires: 0,
                                value: value.clone(),
                            },
                        )?;
                    }
                }
                Reply::Number(i64::from(!conflict))
            }
            Operation::Keys(KeyOp::Delete(names), _) => {
                let mut count = 0;
                for name in names.iter().collect::<BTreeSet<_>>() {
                    count += i64::from(self.live_key(name)?.is_some());
                    self.erase(name)?;
                }
                Reply::Number(count)
            }
            Operation::MGet(names) => {
                let mut items = Vec::with_capacity(names.len());
                for name in names {
                    items.push(match self.live_key(name)? {
                        Some(Live::String(r)) => Some(r.value),
                        _ => None,
                    });
                }
                Reply::Values(items)
            }
            Operation::MSet(pairs) => {
                for (name, value) in pairs {
                    self.live_key(name)?;
                    self.replace_string(
                        name,
                        Record {
                            expires: 0,
                            value: value.clone(),
                        },
                    )?;
                }
                Reply::Ok
            }
            _ => return Err(Error::Arguments),
        };
        if let Some((key, op)) = save {
            if !self.changes.contains_key(&data_key(req.slot, &req.key)) {
                self.advance_meta(&req.key)?;
            }
            self.changes
                .insert(key, Some(receipt::encode_keys(op, &reply)?));
        }
        // Bound encoded mutations (including repeated physical key prefixes)
        // before staging or changing memory. Never split an atomic operation.
        let bytes: usize = self
            .changes
            .iter()
            .map(|(k, v)| k.len() + v.as_ref().map_or(0, Vec::len))
            .sum();
        if bytes > 6 * crate::protocol::MAX_VALUE {
            return Err(Error::TooLarge);
        }
        Ok((reply, self.changes))
    }
}

impl Store {
    pub(in crate::storage) async fn whole(&self, req: &Request) -> Result<Reply> {
        let names: BTreeSet<_> = match &req.op {
            Operation::Keys(KeyOp::Transfer { dest, .. }, _) => {
                BTreeSet::from([req.key.as_slice(), dest.as_slice()])
            }
            Operation::MGet(keys)
            | Operation::ExistsMany(keys)
            | Operation::Keys(KeyOp::Delete(keys), _) => keys.iter().map(Vec::as_slice).collect(),
            Operation::Keys(KeyOp::SetAbsent(pairs), _) => {
                pairs.iter().map(|(k, _)| k.as_slice()).collect()
            }
            Operation::MSet(pairs) => pairs.keys().map(Vec::as_slice).collect(),
            _ => return Err(Error::Arguments),
        };
        let slot = req.slot;
        if let Backend::Memory(db) = &self.backend {
            let mut db = db.lock().await;
            let (reply, changes) = Plan::new(req, self.owner, &db, now_ms()?).whole(req)?;
            apply_memory(&mut db, slot, changes)?;
            return Ok(reply);
        }
        if !req.is_read() {
            return self.write_collection(req, names).await;
        }
        let mut keys = BTreeSet::from([slot_key(slot)]);
        for name in names {
            keys.insert(stripe_key(slot, stripe(name)));
            keys.insert(data_key(slot, name));
            keys.insert(header_key(slot, name));
        }
        let client = self.client().await?;
        let ts = client.current_timestamp().await.map_err(unavailable)?;
        let (now, version) = (ts.physical as u64, ts.version());
        let mut snapshot = client
            .snapshot(ts, TransactionOptions::new_optimistic().read_only())
            .with_read_locks(self.reads.locks.clone());
        let view = by_key(snapshot.batch_get(keys).await.map_err(unavailable)?);
        check_snapshot(client, version).await?;
        Ok(Plan::new(req, self.owner, &view, now).whole(req)?.0)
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
