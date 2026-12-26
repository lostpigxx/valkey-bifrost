//! Set records use the shared generation prefix. The member is the suffix,
//! and its physical value must be empty, including for the empty member.
use super::object::{self, header_key, Header, Kind, Updates, MAX_FIELDS};
use super::*;
use crate::protocol::{Algebra, SetOp};
use std::collections::BTreeSet;

fn member_key(slot: u16, name: &[u8], generation: u64, member: &[u8]) -> Vec<u8> {
    let mut key = object::prefix(slot, name, generation);
    key.extend_from_slice(member);
    key
}

// The cache stores a validated empty payload for present members, and
// None for absence. Readers must authorize the header at their own timestamp.
async fn cached_member(
    cache: &Cache,
    key: &[u8],
    state: State,
    now: u64,
    expires: u64,
    fetch: impl std::future::Future<Output = Result<Option<Vec<u8>>>>,
) -> Result<Reply> {
    let reply = cache
        .read(key, state, now, async {
            match fetch.await? {
                None => Ok(None),
                Some(value) if value.is_empty() => Ok(Some(Record { expires, value }.encode())),
                Some(_) => Err(Error::Corrupt),
            }
        })
        .await?;
    match reply {
        Reply::Value(v) => Ok(Reply::Number(i64::from(v.is_some()))),
        _ => Err(Error::Corrupt),
    }
}

fn present(view: &Map, key: &[u8]) -> Result<bool> {
    match view.get(key).map(Vec::as_slice) {
        Some([]) => Ok(true),
        None => Ok(false),
        _ => Err(Error::Corrupt),
    }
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

    fn live(&self, name: &[u8]) -> Result<Option<Header>> {
        match self.header(name)? {
            Some(h) if !h.live(self.now) => Ok(None),
            Some(h) if h.kind == Kind::Set => Ok(Some(h)),
            Some(_) => Err(Error::WrongType),
            None => {
                if let Some(raw) = self.view.get(&data_key(self.slot, name)) {
                    if Record::decode(raw.clone())?.live(self.now) {
                        return Err(Error::WrongType);
                    }
                }
                Ok(None)
            }
        }
    }

    fn locks(
        &self,
        req: &Request,
        op: &SetOp,
        names: &BTreeSet<&[u8]>,
    ) -> Result<BTreeSet<Vec<u8>>> {
        let mut keys = BTreeSet::new();
        if let SetOp::Move { id: Some(id), .. } = op {
            keys.insert(receipt::key(self.slot, &req.key, id));
        }
        for &name in names {
            let h = self.header(name)?;
            // Only an insertion can need a new generation. For colliding
            // stripes a real move advances the source first. An exhausted
            // counter prevents a mutation in advance(), never a receipt hit.
            let advance = match op {
                SetOp::Add(_) => Some(1),
                SetOp::Move { dest, .. } if name == dest && name != req.key => {
                    Some(1 + u64::from(stripe(name) == stripe(&req.key)))
                }
                _ => None,
            };
            let next = if h.is_none_or(|h| h.expires != 0) {
                let revision = self.state(name)?.revision;
                advance.and_then(|n| revision.checked_add(n))
            } else {
                None
            };
            for generation in h.map(|h| h.generation).into_iter().chain(next) {
                for member in op.members() {
                    keys.insert(member_key(self.slot, name, generation, member));
                }
            }
        }
        Ok(keys)
    }

    // Two distinct keys can share a stripe. Never overwrite a previous
    // advance in this plan with the revision from the original view.
    fn advance(&mut self, name: &[u8]) -> Result<u64> {
        let meta = stripe_key(self.slot, stripe(name));
        let mut state = match self.changes.get(&meta) {
            Some(bytes) => State::decode(bytes.clone())?,
            None => self.state(name)?,
        };
        state.revision = state.revision.checked_add(1).ok_or(Error::Overflow)?;
        self.changes.insert(meta, Some(state.encode()));
        let root = slot_key(self.slot);
        self.changes.insert(
            root.clone(),
            Some(State::root(self.view.get(&root).cloned())?.encode_root()),
        );
        Ok(state.revision)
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
            (h.count > 0).then(|| object::SET.to_vec()),
        );
        self.changes.insert(
            header_key(self.slot, name),
            (h.count > 0).then(|| h.encode()),
        );
        Ok(())
    }

    fn edit(&mut self, name: &[u8], members: &[Vec<u8>], add: bool) -> Result<i64> {
        let old = self.live(name)?;
        if !add && old.is_none() {
            return Ok(0);
        }
        let mut changed = Vec::new();
        for m in members {
            let exists = match old {
                Some(h) => present(self.view, &member_key(self.slot, name, h.generation, m))?,
                None => false,
            };
            if exists != add {
                changed.push(m);
            }
        }
        if changed.is_empty() {
            return Ok(0);
        }
        let next = self.advance(name)?;
        let mut h = old.unwrap_or(Header {
            kind: Kind::Set,
            generation: next,
            expires: 0,
            count: 0,
            bytes: 0,
        });
        for m in &changed {
            let k = member_key(self.slot, name, h.generation, m);
            if add {
                if self.view.contains_key(&k) {
                    return Err(Error::Corrupt);
                }
                h.count += 1;
                h.bytes += m.len() as u32;
            } else {
                h.count = h.count.checked_sub(1).ok_or(Error::Corrupt)?;
                h.bytes = h.bytes.checked_sub(m.len() as u32).ok_or(Error::Corrupt)?;
            }
            self.changes.insert(k, add.then(Vec::new));
        }
        self.publish(name, h)?;
        Ok(changed.len() as i64)
    }

    fn all(&self, name: &[u8]) -> Result<BTreeSet<Vec<u8>>> {
        let mut values = BTreeSet::new();
        let Some(h) = self.live(name)? else {
            return Ok(values);
        };
        let prefix = object::prefix(self.slot, name, h.generation);
        let mut bytes = 0;
        for (k, v) in self.view {
            if let Some(member) = k.strip_prefix(prefix.as_slice()) {
                if !v.is_empty() || member.len() > crate::protocol::MAX_FIELD {
                    return Err(Error::Corrupt);
                }
                bytes += member.len();
                values.insert(member.to_vec());
            }
        }
        if values.len() != h.count as usize || bytes != h.bytes as usize {
            return Err(Error::Corrupt);
        }
        Ok(values)
    }

    fn calculate(&self, op: &Algebra, keys: &[Vec<u8>]) -> Result<BTreeSet<Vec<u8>>> {
        let mut result = self.all(&keys[0])?;
        // Preserve input order, including a repeated minuend. Validate
        // every source even after an intersection becomes empty.
        for key in &keys[1..] {
            let rhs = self.all(key)?;
            match op {
                Algebra::Union => result.extend(rhs),
                Algebra::Intersect | Algebra::Count(_) => result.retain(|m| rhs.contains(m)),
                Algebra::Difference => result.retain(|m| !rhs.contains(m)),
            }
        }
        Ok(result)
    }

    // Publish a new generation even when the destination is also a source.
    // Only the destination loses its TTL. Empty results remove it entirely.
    fn replace(&mut self, name: &[u8], result: BTreeSet<Vec<u8>>) -> Result<i64> {
        if result.len() > MAX_FIELDS {
            return Err(Error::TooLarge);
        }
        if self.header(name)?.is_none() {
            if let Some(value) = self.view.get(&data_key(self.slot, name)) {
                Record::decode(value.clone())?;
            } else if result.is_empty() {
                return Ok(0);
            }
        }
        let generation = self.advance(name)?;
        let mut h = Header {
            kind: Kind::Set,
            generation,
            expires: 0,
            count: result.len() as u32,
            bytes: 0,
        };
        for m in result {
            h.bytes += m.len() as u32;
            let k = member_key(self.slot, name, generation, &m);
            if self.view.contains_key(&k) {
                return Err(Error::Corrupt);
            }
            self.changes.insert(k, Some(Vec::new()));
        }
        self.publish(name, h)?;
        Ok(h.count as i64)
    }

    fn move_member(&mut self, src: &[u8], dest: &[u8], member: &Vec<u8>) -> Result<i64> {
        let Some(h) = self.live(src)? else {
            return Ok(0);
        };
        self.live(dest)?;
        if !present(self.view, &member_key(self.slot, src, h.generation, member))? {
            return Ok(0);
        }
        if src != dest {
            let one = std::slice::from_ref(member);
            self.edit(src, one, false)?;
            self.edit(dest, one, true)?;
        }
        Ok(1)
    }

    fn evaluate(mut self, req: &Request, op: &SetOp) -> Result<(Reply, Updates)> {
        let name = &req.key;
        let reply = match op {
            SetOp::Move { dest, member, id } => {
                self.state(name)?;
                self.state(dest)?;
                let key = id.as_ref().map(|id| receipt::key(self.slot, name, id));
                if let Some(key) = &key {
                    let raw = self.view.get(key).map(Vec::as_slice);
                    if let Some(reply) = receipt::lookup(&req.op, raw, self.now)? {
                        return Ok((reply, self.changes));
                    }
                }
                let result = self.move_member(name, dest, member)?;
                if let Some(key) = key {
                    // Even a zero result must be durable: a later retry must
                    // not move a member added after the first request.
                    if self.changes.is_empty() {
                        self.advance(name)?;
                    }
                    self.changes
                        .insert(key, Some(receipt::encode_move(dest, member, result)));
                }
                Reply::Number(result)
            }
            SetOp::Store(op, keys) => {
                let members = self.calculate(op, keys)?;
                Reply::Number(self.replace(name, members)?)
            }
            SetOp::Calculate(op, keys) => {
                let members = self.calculate(op, keys)?;
                if let Algebra::Count(limit) = op {
                    let n = if *limit == 0 {
                        members.len()
                    } else {
                        members.len().min(*limit)
                    };
                    Reply::Number(n as i64)
                } else {
                    Reply::Set(members.into_iter().collect())
                }
            }
            SetOp::All => Reply::Set(self.all(name)?.into_iter().collect()),
            SetOp::Scan(scan) => {
                let members = self.all(name)?;
                let (offset, cursor) =
                    scan.page(name, self.state(name)?.revision, members.len())?;
                let page = members
                    .into_iter()
                    .skip(offset)
                    .take(scan.count)
                    .filter(|m| scan.matches(m))
                    .collect();
                Reply::Scan(cursor.to_string().into_bytes(), page)
            }
            SetOp::Many(members) => {
                let h = self.live(name)?;
                Reply::Numbers(
                    members
                        .iter()
                        .map(|m| match h {
                            Some(h) => {
                                present(self.view, &member_key(self.slot, name, h.generation, m))
                                    .map(i64::from)
                            }
                            None => Ok(0),
                        })
                        .collect::<Result<_>>()?,
                )
            }
            SetOp::Card => Reply::Number(self.live(name)?.map_or(0, |h| h.count as i64)),
            SetOp::Contains(m) => Reply::Number(match self.live(name)? {
                None => 0,
                Some(h) => {
                    present(self.view, &member_key(self.slot, name, h.generation, m))? as i64
                }
            }),
            SetOp::Add(list) => Reply::Number(self.edit(name, list, true)?),
            SetOp::Remove(list) => Reply::Number(self.edit(name, list, false)?),
        };
        Ok((reply, self.changes))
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
    sources: &[Vec<u8>],
) -> Result<()> {
    let ts = client.current_timestamp().await.map_err(unavailable)?;
    let version = ts.version();
    let mut snapshot = client.snapshot(ts, TransactionOptions::new_optimistic().read_only());
    let unique: BTreeSet<_> = sources.iter().collect();
    for name in unique {
        let Some(h) = Plan::new(req, owner, view, 0).header(name)? else {
            continue;
        };
        if h.kind != Kind::Set {
            continue;
        }
        let range = object::field_range(req.slot, name, h.generation);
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
    check_snapshot(client, version).await
}

// A source can expire while output keys are being locked. Recompute with
// the new PD time after each wait. A difference can gain members on expiry.
// Only lock new keys; nothing is staged until the complete plan is locked.
async fn locked_plan(
    client: &TransactionClient,
    tx: &mut Transaction,
    view: &Map,
    owner: Owner,
    req: &Request,
    op: &SetOp,
) -> Result<(Reply, Updates)> {
    let mut locked = BTreeSet::new();
    loop {
        let now = client
            .current_timestamp()
            .await
            .map_err(unavailable)?
            .physical as u64;
        let plan = Plan::new(req, owner, view, now).evaluate(req, op)?;
        if !matches!(op, SetOp::Store(..)) {
            return Ok(plan);
        }
        let keys: Vec<_> = plan
            .1
            .keys()
            .filter(|k| k[0] == 5 && locked.insert((*k).clone()))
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

impl Store {
    pub(super) async fn members(&self, req: &Request, op: &SetOp) -> Result<Reply> {
        let slot = req.slot;
        if let Backend::Memory(db) = &self.backend {
            let mut db = db.lock().await;
            let now = now_ms()?;
            let plan = Plan::new(req, self.owner, &db, now);
            if let (Some(cache), SetOp::Contains(m)) = (&self.cache, op) {
                let Some(h) = plan.live(&req.key)? else {
                    return Ok(Reply::Number(0));
                };
                let key = member_key(slot, &req.key, h.generation, m);
                let state = plan.state(&req.key)?;
                let value = db.get(&key).cloned();
                drop(db);
                return cached_member(cache, &key, state, now, h.expires, async { Ok(value) })
                    .await;
            }
            let (reply, changes) = plan.evaluate(req, op)?;
            apply_memory(&mut db, slot, changes)?;
            return Ok(reply);
        }
        let client = self.client().await?;
        let names = op.keys(&req.key);
        let ids: BTreeSet<_> = names.iter().map(|name| stripe(name)).collect();
        let meta: Vec<_> = ids.iter().map(|&id| stripe_key(slot, id)).collect();
        let data: Vec<_> = names.iter().map(|name| data_key(slot, name)).collect();
        let heads: Vec<_> = names.iter().map(|name| header_key(slot, name)).collect();
        if op.is_read() {
            let ts = client.current_timestamp().await.map_err(unavailable)?;
            let now = ts.physical as u64;
            let mut snapshot = client
                .snapshot(ts, TransactionOptions::new_optimistic().read_only())
                .with_read_locks(self.reads.locks.clone());
            let keys = meta
                .into_iter()
                .chain(data)
                .chain(heads)
                .chain([slot_key(slot)]);
            let mut view = by_key(snapshot.batch_get(keys).await.map_err(unavailable)?);
            for name in &names {
                let Some(h) = Plan::new(req, self.owner, &view, now).live(name)? else {
                    continue;
                };
                if let (Some(cache), SetOp::Contains(m)) = (&self.cache, op) {
                    let key = member_key(slot, name, h.generation, m);
                    let state = Plan::new(req, self.owner, &view, now).state(name)?;
                    return cached_member(cache, &key, state, now, h.expires, async {
                        #[cfg(feature = "fault-injection")]
                        tikv_client::test_gate::pause("set_fill").await;
                        snapshot.get(key.clone()).await.map_err(unavailable)
                    })
                    .await;
                }
                if matches!(op, SetOp::All | SetOp::Scan(_) | SetOp::Calculate(..)) {
                    let range = object::field_range(slot, name, h.generation);
                    view.extend(by_key(
                        snapshot
                            .scan(range, MAX_FIELDS as u32 + 1)
                            .await
                            .map_err(unavailable)?,
                    ));
                }
                let keys: BTreeSet<_> = op
                    .members()
                    .iter()
                    .map(|m| member_key(slot, name, h.generation, m))
                    .collect();
                if !keys.is_empty() {
                    view.extend(by_key(snapshot.batch_get(keys).await.map_err(unavailable)?));
                }
            }
            return Ok(Plan::new(req, self.owner, &view, now).evaluate(req, op)?.0);
        }
        let lanes = ids.iter().map(|&id| lane_index(slot, id)).collect();
        let _tickets = Lane::enter_all(&self.lanes, &lanes, req).await?;
        let (mut tx, mut view) =
            lock_set(&self.metrics, client, slot, Targets::Many(meta, data)).await?;
        let staged = async {
            view.extend(by_key(
                tx.batch_get_for_update(heads).await.map_err(unavailable)?,
            ));
            let keys = Plan::new(req, self.owner, &view, 0).locks(req, op, &names)?;
            if !keys.is_empty() {
                view.extend(by_key(
                    tx.batch_get_for_update(keys).await.map_err(unavailable)?,
                ));
            }
            if let SetOp::Store(_, sources) = op {
                lock_sources(client, &mut tx, &mut view, req, self.owner, sources).await?;
            }
            let (reply, changes) = locked_plan(client, &mut tx, &view, self.owner, req, op).await?;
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
