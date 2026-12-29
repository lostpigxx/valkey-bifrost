//! Shared Set, ZSet and List mutation plan. All writes use the same lock and commit path.
use super::object::{self, header_key, Header, Kind, Updates, MAX_FIELDS};
use super::*;
use crate::protocol::{SetOp, ZOp};
use std::collections::BTreeSet;
mod keys;
mod list;
mod set;
mod zset;
fn member_key(slot: u16, name: &[u8], generation: u64, member: &[u8]) -> Vec<u8> {
    let mut key = object::prefix(slot, name, generation);
    key.extend_from_slice(member);
    key
}

// Read from either one consistent snapshot, or the current values returned
// by the pessimistic locks. Accumulate every mutation before staging any.
struct Plan<'a> {
    slot: u16,
    owner: Owner,
    view: &'a Map,
    now: u64,
    changes: Updates,
}

impl<'a> Plan<'a> {
    fn new(req: &Request, owner: Owner, view: &'a Map, now: u64) -> Self {
        Self {
            slot: req.slot,
            owner,
            view,
            now,
            changes: Updates::new(),
        }
    }

    fn state(&self, name: &[u8]) -> Result<State> {
        let root = State::root(self.view.get(&slot_key(self.slot)).cloned())?;
        root.check(self.owner)?;
        let state = match self.view.get(&stripe_key(self.slot, stripe(name))) {
            Some(raw) => State::decode(Some(raw.clone()))?,
            None => root,
        };
        state.check(self.owner)?;
        Ok(state)
    }

    fn header(&self, name: &[u8]) -> Result<Option<Header>> {
        object::header(
            self.view.get(&data_key(self.slot, name)),
            self.view.get(&header_key(self.slot, name)),
            self.state(name)?,
        )
    }

    // Two distinct keys can share a stripe. Never overwrite a previous
    // advance in this plan with the revision from the original view.
    fn advance(&mut self, name: &[u8]) -> Result<u64> {
        let data = data_key(self.slot, name);
        let k = stamp::key(&data);
        stamp::revision(self.view.get(&k), self.state(name)?)?;
        let revision = self.advance_meta(name)?;
        self.changes
            .insert(k, Some(revision.to_be_bytes().to_vec()));
        Ok(revision)
    }

    fn advance_meta(&mut self, name: &[u8]) -> Result<u64> {
        let meta = stripe_key(self.slot, stripe(name));
        let mut state = match self.changes.get(&meta) {
            Some(bytes) => State::decode(bytes.clone())?,
            None => self.state(name)?,
        };
        state.revision = state.revision.checked_add(1).ok_or(Error::Overflow)?;
        self.changes.insert(meta, Some(state.encode()));
        self.ensure_root();
        Ok(state.revision)
    }

    // The operation already checked the slot authority. Only a first write
    // needs to create the root. Changes to its owner belong to handoff.
    fn ensure_root(&mut self) {
        let root = slot_key(self.slot);
        if !self.view.contains_key(&root) {
            self.changes
                .entry(root)
                .or_insert_with(|| Some(self.owner.encode()));
        }
    }

    fn publish(&mut self, name: &[u8], h: Header) -> Result<()> {
        if h.count as usize > MAX_FIELDS {
            return Err(Error::TooLarge);
        }
        if h.count == 0 && h.bytes != 0 {
            return Err(Error::Corrupt);
        }
        self.changes.insert(
            data_key(self.slot, name),
            (h.count > 0).then(|| h.kind.marker().to_vec()),
        );
        self.changes.insert(
            header_key(self.slot, name),
            (h.count > 0).then(|| h.encode()),
        );
        Ok(())
    }
}

fn apply_memory(db: &mut Map, slot: u16, changes: Updates) -> Result<()> {
    // A retired generation is never needed again under the memory mutex.
    let mut retired = Vec::new();
    for (k, v) in &changes {
        if k.first() != Some(&4) {
            continue;
        }
        if let Some(old) = db.get(k) {
            let previous = Header::parse(Some(old))?;
            let current = v
                .as_deref()
                .map(|raw| Header::parse(Some(raw)))
                .transpose()?;
            if current.is_none_or(|h| h.generation != previous.generation) {
                retired.push(&k[3..]);
            }
        }
    }
    for name in retired {
        object::discard_fields(db, slot, name);
    }
    for (k, v) in changes {
        if let Some(raw) = v {
            db.insert(k, raw);
        } else {
            db.remove(&k);
        }
    }
    Ok(())
}

// Never enumerate with the transaction's old start_ts. All source stripes,
// business keys and headers are already locked. Discover keys at a fresh
// timestamp, then take current reads of the exact members under lock.
async fn lock_sources(
    client: &TransactionClient,
    tx: &mut Transaction,
    view: &mut Map,
    req: &Request,
    owner: Owner,
    sources: BTreeSet<&[u8]>,
) -> Result<()> {
    let ts = client.current_timestamp().await.map_err(unavailable)?;
    let version = ts.version();
    let mut snapshot = client.snapshot(ts, TransactionOptions::new_optimistic().read_only());
    for name in sources {
        let Some(h) = Plan::new(req, owner, view, 0).header(name)? else {
            continue;
        };
        if h.kind == Kind::Hash && !matches!(req.op, Operation::Keys(..)) {
            continue;
        }
        for range in ranges(req.slot, name, h) {
            let keys: Vec<Vec<u8>> = snapshot
                .scan_keys(range, MAX_FIELDS as u32 + 1)
                .await
                .map_err(unavailable)?
                .map(Into::into)
                .collect();
            if keys.len() != h.count as usize {
                return Err(Error::Corrupt);
            }
            for chunk in keys.chunks(128) {
                let current = by_key(
                    tx.batch_get_for_update(chunk.iter().cloned())
                        .await
                        .map_err(unavailable)?,
                );
                if current.len() != chunk.len() {
                    return Err(Error::Corrupt);
                }
                view.extend(current);
            }
        }
    }
    check_snapshot(client, version).await
}

// A source can expire while output keys are being locked. Recompute with
// the new PD time after each wait. A difference can gain members on expiry.
// Only lock new keys; nothing is staged until the complete plan is locked.
async fn locked_plan(
    client: &TransactionClient,
    tx: &mut Transaction,
    view: &mut Map,
    owner: Owner,
    req: &Request,
) -> Result<(Reply, Updates)> {
    let mut locked = BTreeSet::new();
    loop {
        let ts = client.current_timestamp().await.map_err(unavailable)?;
        let now = ts.physical as u64;
        if matches!(req.op, Operation::Compare(..)) {
            // Only a drained offline import may change the incarnation. Read
            // at the lock-complete timestamp. Taking a global write lock here
            // would leave unrelated slots blocked after a client crash.
            let ver = ts.version();
            let mut snapshot =
                client.snapshot(ts, TransactionOptions::new_optimistic().read_only());
            let key = vec![8u8];
            if let Some(raw) = snapshot.get(key.clone()).await.map_err(unavailable)? {
                view.insert(key, raw);
            } else {
                view.remove(&key);
            }
            check_snapshot(client, ver).await?;
        }
        let p = Plan::new(req, owner, view, now);
        let plan = match &req.op {
            Operation::Members(op) => {
                let result = p.evaluate(req, op)?;
                if !matches!(op, SetOp::Store(..)) {
                    return Ok(result);
                }
                result
            }
            Operation::Sorted(op) => p.sorted(req, op)?,
            Operation::List(op, _) => p.list(req, op)?,
            Operation::Compare(op, _) => p.compare(req, op, client.cluster_id().await)?,
            Operation::MSet(_) | Operation::Keys(..) => p.whole(req)?,
            _ => return Err(Error::Arguments),
        };
        let keys: Vec<_> = plan
            .1
            .keys()
            .filter(|k| {
                matches!(k[0], 5..=7) && !view.contains_key(*k) && locked.insert((*k).clone())
            })
            .cloned()
            .collect();
        if keys.is_empty() {
            return Ok(plan);
        }
        for chunk in keys.chunks(128) {
            if !tx
                .batch_get_for_update(chunk.iter().cloned())
                .await
                .map_err(unavailable)?
                .is_empty()
            {
                return Err(Error::Corrupt);
            }
        }
        #[cfg(feature = "fault-injection")]
        tikv_client::test_gate::pause("set_output").await;
    }
}

fn ranges(slot: u16, name: &[u8], h: Header) -> impl Iterator<Item = std::ops::Range<Vec<u8>>> {
    std::iter::once(if h.kind == Kind::List {
        object::list_range(slot, name, h.generation)
    } else {
        object::field_range(slot, name, h.generation)
    })
    .chain((h.kind == Kind::ZSet).then(|| object::order_range(slot, name, h.generation)))
}

impl Store {
    async fn write_collection(&self, req: &Request, names: BTreeSet<&[u8]>) -> Result<Reply> {
        let slot = req.slot;
        let ids: BTreeSet<_> = names.iter().map(|name| stripe(name)).collect();
        let meta: Vec<_> = ids.iter().map(|&id| stripe_key(slot, id)).collect();
        let data: Vec<_> = names.iter().map(|name| data_key(slot, name)).collect();
        let mut heads: Vec<_> = names.iter().map(|name| header_key(slot, name)).collect();
        if let Operation::Sorted(ZOp::Increment(_, _, Some(id)))
        | Operation::List(_, Some(id))
        | Operation::Compare(_, Some(id))
        | Operation::Keys(_, Some(id)) = &req.op
        {
            heads.push(receipt::key(slot, &req.key, id));
        }
        let lanes = ids.iter().map(|&id| lane_index(slot, id)).collect();
        let _tickets = Lane::enter_all(&self.lanes, &lanes, req).await?;
        // Reserve every affected lane before the first asynchronous storage read.
        let client = self.offline_client().await?;
        let (mut tx, mut view) =
            lock_set(&self.metrics, client, slot, Targets::Many(meta, data), None).await?;
        let staged = async {
            view.extend(by_key(
                tx.batch_get_for_update(heads).await.map_err(unavailable)?,
            ));
            if let Operation::Members(op) = &req.op {
                let keys = Plan::new(req, self.owner, &view, 0).locks(req, op, &names)?;
                if !keys.is_empty() {
                    view.extend(by_key(
                        tx.batch_get_for_update(keys).await.map_err(unavailable)?,
                    ));
                }
                if let SetOp::Store(_, sources) = op {
                    lock_sources(
                        client,
                        &mut tx,
                        &mut view,
                        req,
                        self.owner,
                        sources.iter().map(Vec::as_slice).collect(),
                    )
                    .await?;
                }
            } else if matches!(
                &req.op,
                Operation::Keys(crate::protocol::KeyOp::Transfer { .. }, _)
            ) {
                // A duplicate is resolved solely by its receipt, even if a new
                // generation has since replaced the source.
                if !matches!(&req.op,Operation::Keys(_,Some(id)) if view.contains_key(&receipt::key(slot,&req.key,id))) {
                    lock_sources(client,&mut tx,&mut view,req,self.owner,BTreeSet::from([req.key.as_slice()])).await?;
                }
            } else if let Operation::Compare(op, id) = &req.op {
                let duplicate = id.as_ref().is_some_and(|id| {
                    view.contains_key(&receipt::key(slot, &req.key, id))
                });
                if !duplicate {
                    if let crate::protocol::Action::Field(field, _) = &op.terms[0].action {
                        let p = Plan::new(req, self.owner, &view, 0);
                        if let Some(h) = p.header(&req.key)?.filter(|h| h.kind == Kind::Hash) {
                            let k = object::field_key(req, h.generation, field);
                            if let Some(raw) = tx.get_for_update(k.clone()).await.map_err(unavailable)? {
                                view.insert(k, raw);
                            }
                        }
                    }
                }
                #[cfg(feature = "fault-injection")]
                tikv_client::test_gate::pause("compare_locked").await;
            } else if !matches!(req.op, Operation::MSet(_) | Operation::Keys(..)) {
                lock_sources(client, &mut tx, &mut view, req, self.owner, names).await?;
            }
            let (reply, changes) = locked_plan(client, &mut tx, &mut view, self.owner, req).await?;
            if changes.is_empty() {
                return Ok((reply, false));
            }
            self.metrics.stage(
                &mut tx,
                changes
                    .into_iter()
                    .map(|(k, v)| match v {
                        Some(raw) => Mutation::Put(k.into(), raw),
                        None => Mutation::Delete(k.into()),
                    })
                    .collect(),
            )?;
            Ok((reply, true))
        }
        .await;
        if let Ok((reply, false)) = staged {
            self.metrics.rollback(&mut tx).await?;
            return Ok(reply);
        }
        finish(&self.metrics, tx, staged.map(|(reply, _)| reply)).await
    }
}
