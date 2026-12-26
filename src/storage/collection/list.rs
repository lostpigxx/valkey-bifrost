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

    pub(super) fn list(mut self, req: &Request, op: &ListOp) -> Result<(Reply, Updates)> {
        let name = &req.key;
        let header = self.list_header(name)?;
        let old = self.sequence(name, header)?;
        let len = old.len();
        let mut items = old.clone();
        let reply = match op {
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
        Ok((reply, self.changes))
    }
}

impl Store {
    pub(in crate::storage) async fn list(&self, req: &Request, op: &ListOp) -> Result<Reply> {
        let slot = req.slot;
        let name = &req.key;
        if let Backend::Memory(db) = &self.backend {
            let mut db = db.lock().await;
            let plan = Plan::new(req, self.owner, &db, now_ms()?);
            let (reply, changes) = plan.list(req, op)?;
            apply_memory(&mut db, slot, changes)?;
            return Ok(reply);
        }
        if !op.is_read() {
            return self
                .write_collection(req, BTreeSet::from([name.as_slice()]))
                .await;
        }
        let client = self.client().await?;
        let ts = client.current_timestamp().await.map_err(unavailable)?;
        let version = ts.version();
        let now = ts.physical as u64;
        let mut snapshot = client
            .snapshot(ts, TransactionOptions::new_optimistic().read_only())
            .with_read_locks(self.reads.locks.clone());
        let keys = [
            slot_key(slot),
            stripe_key(slot, stripe(name)),
            data_key(slot, name),
            header_key(slot, name),
        ];
        let mut view = by_key(snapshot.batch_get(keys).await.map_err(unavailable)?);
        if let Some(h) = Plan::new(req, self.owner, &view, now).list_header(name)? {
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
