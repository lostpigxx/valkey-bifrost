//! Lists use the shared collection lock plan and dense, generation-scoped rows.
use super::*;
use crate::protocol::{ListOp, MAX_FIELD};

type Items = Vec<Vec<u8>>;

fn relative(i: i64, len: usize) -> i64 {
    if i < 0 {
        i + len as i64
    } else {
        i
    }
}

fn interval(a: i64, b: i64, len: usize) -> std::ops::Range<usize> {
    let clamp = |i: i64| i.clamp(0, len as i64) as usize;
    let start = clamp(relative(a, len));
    let stop = clamp(relative(b, len).saturating_add(1));
    start..stop.max(start)
}

fn values(items: Items) -> Reply {
    Reply::Values(items.into_iter().map(Some).collect())
}

impl Plan<'_> {
    fn list_header(&self, name: &[u8]) -> Result<Option<Header>> {
        match self.header(name)? {
            Some(h) if !h.live(self.now) => Ok(None),
            Some(h) if h.kind == Kind::List => Ok(Some(h)),
            Some(_) => Err(Error::WrongType),
            None => {
                if let Some(v) = self.view.get(&data_key(self.slot, name)) {
                    if Record::decode(v.clone())?.live(self.now) {
                        return Err(Error::WrongType);
                    }
                }
                Ok(None)
            }
        }
    }

    fn sequence(&self, name: &[u8], header: Option<Header>) -> Result<Items> {
        let Some(h) = header else { return Ok(vec![]) };
        let prefix = object::list_range(self.slot, name, h.generation).start;
        let mut rows = vec![None; h.count as usize];
        let mut bytes = 0;
        for (k, v) in self.view {
            let Some(suffix) = k.strip_prefix(prefix.as_slice()) else {
                continue;
            };
            if v.len() > MAX_FIELD {
                return Err(Error::Corrupt);
            }
            let row = rows
                .get_mut(object::position(suffix)?)
                .ok_or(Error::Corrupt)?;
            *row = Some(v.clone());
            bytes += v.len();
        }
        if bytes != h.bytes as usize {
            return Err(Error::Corrupt);
        }
        rows.into_iter()
            .collect::<Option<_>>()
            .ok_or(Error::Corrupt)
    }

    fn save_list(
        &mut self,
        name: &[u8],
        header: Option<Header>,
        before: &Items,
        after: &Items,
    ) -> Result<()> {
        if before == after {
            return Ok(());
        }
        if after.len() > MAX_FIELDS {
            return Err(Error::TooLarge);
        }
        let next = self.advance(name)?;
        let generation = header.map_or(next, |h| h.generation);
        for i in 0..before.len().max(after.len()) {
            if before.get(i) != after.get(i) {
                let key = object::position_key(self.slot, name, generation, i);
                self.changes.insert(key, after.get(i).cloned());
            }
        }
        self.publish(
            name,
            Header {
                kind: Kind::List,
                generation,
                expires: header.map_or(0, |h| h.expires),
                count: after.len() as u32,
                bytes: after.iter().map(|v| v.len() as u32).sum(),
            },
        )
    }

    fn move_item(
        &mut self,
        name: &[u8],
        items: &mut Items,
        dest: &[u8],
        from_left: bool,
        to_left: bool,
    ) -> Result<Reply> {
        self.state(dest)?;
        if items.is_empty() {
            return Ok(Reply::Value(None));
        }
        let from = if from_left { 0 } else { items.len() - 1 };
        let value = items.remove(from);
        let insert = |target: &mut Items| {
            target.insert(if to_left { 0 } else { target.len() }, value.clone())
        };
        if name == dest {
            insert(items);
        } else {
            let header = self.list_header(dest)?;
            let before = self.sequence(dest, header)?;
            let mut after = before.clone();
            insert(&mut after);
            self.save_list(dest, header, &before, &after)?;
        }
        Ok(Reply::Value(Some(value)))
    }

    pub(super) fn list(mut self, req: &Request, op: &ListOp) -> Result<(Reply, Updates)> {
        let name = &req.key;
        let receipt_key = if let Operation::List(_, Some(id)) = &req.op {
            self.state(name)?;
            if let ListOp::Move { dest, .. } = op {
                self.state(dest)?;
            }
            let k = receipt::key(req.slot, name, id);
            if let Some(reply) =
                receipt::lookup(&req.op, self.view.get(&k).map(Vec::as_slice), self.now)?
            {
                return Ok((reply, self.changes));
            }
            Some(k)
        } else {
            None
        };
        let header = self.list_header(name)?;
        let old = self.sequence(name, header)?;
        let len = old.len();
        let mut items = old.clone();
        let reply = match op {
            ListOp::Move {
                dest,
                from_left,
                to_left,
                ..
            } => self.move_item(name, &mut items, dest, *from_left, *to_left)?,
            ListOp::Set(i, v) => {
                if items.is_empty() {
                    return Err(Error::NoKey);
                }
                let target = items
                    .get_mut(relative(*i, len) as usize)
                    .ok_or(Error::BadIndex)?;
                target.clone_from(v);
                Reply::Ok
            }
            ListOp::Trim(a, b) => {
                items = items[interval(*a, *b, len)].to_vec();
                Reply::Ok
            }
            ListOp::Remove(count, v) => {
                let mut remaining = if *count == 0 {
                    len as u64
                } else {
                    count.unsigned_abs()
                };
                if *count < 0 {
                    items.reverse();
                }
                items.retain(|e| {
                    if remaining > 0 && e == v {
                        remaining -= 1;
                        false
                    } else {
                        true
                    }
                });
                if *count < 0 {
                    items.reverse();
                }
                Reply::Number((len - items.len()) as i64)
            }
            ListOp::Insert {
                after,
                pivot,
                value,
            } => {
                if let Some(i) = items.iter().position(|v| v == pivot) {
                    items.insert(i + usize::from(*after), value.clone());
                    Reply::Number(items.len() as i64)
                } else {
                    Reply::Number(if len == 0 { 0 } else { -1 })
                }
            }
            ListOp::Position {
                value,
                rank,
                count,
                maxlen,
            } => {
                let limit = if *maxlen == 0 { len } else { len.min(*maxlen) };
                let mut found = (0..limit)
                    .map(|i| if *rank < 0 { len - 1 - i } else { i })
                    .filter(|&i| items[i] == *value)
                    .skip((rank.unsigned_abs() - 1) as usize)
                    .map(|i| i as i64);
                match count {
                    Some(n) => Reply::Numbers(found.take(if *n == 0 { len } else { *n }).collect()),
                    None => found.next().map_or(Reply::Value(None), Reply::Number),
                }
            }
            ListOp::Len => Reply::Number(len as i64),
            ListOp::Index(i) => Reply::Value(items.get(relative(*i, len) as usize).cloned()),
            ListOp::Range(a, b) => values(items[interval(*a, *b, len)].to_vec()),
            ListOp::Pop { left, count } => {
                if len == 0 {
                    if count.is_some() {
                        Reply::NullArray
                    } else {
                        Reply::Value(None)
                    }
                } else {
                    let n = count.unwrap_or(1).min(len);
                    let mut popped: Items = if *left {
                        items.drain(..n).collect()
                    } else {
                        items.drain(len - n..).rev().collect()
                    };
                    if count.is_some() {
                        values(popped)
                    } else {
                        Reply::Value(popped.pop())
                    }
                }
            }
            ListOp::Push { existing: true, .. } if len == 0 => Reply::Number(0),
            ListOp::Push { left, values, .. } => {
                if *left {
                    items.splice(..0, values.iter().rev().cloned());
                } else {
                    items.extend_from_slice(values);
                }
                Reply::Number(items.len() as i64)
            }
        };
        self.save_list(name, header, &old, &items)?;
        if let Some(k) = receipt_key {
            if self.changes.is_empty() {
                self.advance_meta(name)?;
            }
            self.changes
                .insert(k, Some(receipt::encode_list(op, &reply)?));
        }
        Ok((reply, self.changes))
    }
}

// A negative index is resolved against the authorized header on every
// read. A cached value is tied to the resulting physical position.
fn indexed_key(slot: u16, name: &[u8], h: Header, index: i64) -> Option<Vec<u8>> {
    let pos = relative(index, h.count as usize) as usize;
    (pos < h.count as usize).then(|| object::position_key(slot, name, h.generation, pos))
}

async fn cached_index(
    cache: &Cache,
    key: &[u8],
    state: State,
    now: u64,
    expires: u64,
    fetch: impl std::future::Future<Output = Result<Option<Vec<u8>>>>,
) -> Result<Reply> {
    cache
        .read(key, state, now, async {
            let value = fetch.await?.ok_or(Error::Corrupt)?;
            if value.len() > MAX_FIELD {
                return Err(Error::Corrupt);
            }
            Ok(Some(Record { expires, value }.encode()))
        })
        .await
}

impl Store {
    pub(in crate::storage) async fn list(&self, req: &Request, op: &ListOp) -> Result<Reply> {
        let slot = req.slot;
        let name = &req.key;
        if let Backend::Memory(db) = &self.backend {
            let mut db = db.lock().await;
            let now = now_ms()?;
            let plan = Plan::new(req, self.owner, &db, now);
            if let (Some(cache), ListOp::Index(index)) = (&self.cache, op) {
                let Some(h) = plan.list_header(name)? else {
                    return Ok(Reply::Value(None));
                };
                let Some(key) = indexed_key(slot, name, h, *index) else {
                    return Ok(Reply::Value(None));
                };
                let state = plan.state(name)?;
                let value = db.get(&key).cloned();
                drop(db);
                return cached_index(cache, &key, state, now, h.expires, async { Ok(value) }).await;
            }
            let (reply, changes) = plan.list(req, op)?;
            apply_memory(&mut db, slot, changes)?;
            return Ok(reply);
        }
        if !op.is_read() {
            let mut names = BTreeSet::from([name.as_slice()]);
            if let ListOp::Move { dest, .. } = op {
                names.insert(dest.as_slice());
            }
            return self.write_collection(req, names).await;
        }
        let client = self.offline_client().await?;
        let ts = client.current_timestamp().await.map_err(unavailable)?;
        let version = ts.version();
        let now = ts.physical as u64;
        let (snapshot, incarnation) = ready_snapshot(client, ts).await?;
        let mut snapshot = snapshot.with_read_locks(self.reads.locks.clone());
        let keys = [
            slot_key(slot),
            stripe_key(slot, stripe(name)),
            data_key(slot, name),
            header_key(slot, name),
        ];
        let mut view = by_key(snapshot.batch_get(keys).await.map_err(unavailable)?);
        let plan = Plan::new(req, self.owner, &view, now);
        if let Some(h) = plan.list_header(name)? {
            if let (Some(cache), ListOp::Index(index)) = (&self.cache, op) {
                let Some(key) = indexed_key(slot, name, h, *index) else {
                    check_snapshot(client, version).await?;
                    return Ok(Reply::Value(None));
                };
                let state = plan.state(name)?;
                let reply = cached_index(
                    cache,
                    &recovery::cache_key(incarnation, &key),
                    state,
                    now,
                    h.expires,
                    async {
                        #[cfg(feature = "fault-injection")]
                        tikv_client::test_gate::pause("list_fill").await;
                        let v = snapshot.get(key.clone()).await.map_err(unavailable)?;
                        check_snapshot(client, version).await?;
                        Ok(v)
                    },
                )
                .await?;
                check_snapshot(client, version).await?;
                return Ok(reply);
            }
            view.extend(by_key(
                snapshot
                    .scan(
                        object::list_range(slot, name, h.generation),
                        MAX_FIELDS as u32 + 1,
                    )
                    .await
                    .map_err(unavailable)?,
            ));
        }
        check_snapshot(client, version).await?;
        Ok(Plan::new(req, self.owner, &view, now).list(req, op)?.0)
    }
}
