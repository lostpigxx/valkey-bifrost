//! Each active member has exactly one score and one reverse entry.
use super::*;
use crate::protocol::{Algebra, Calculation, Score, MAX_FIELD};
use std::collections::BTreeMap;

type Scores = BTreeMap<Vec<u8>, Score>;

fn ordered(scores: Scores) -> Vec<(Vec<u8>, Score)> {
    let mut items: Vec<_> = scores.into_iter().collect();
    items.sort_unstable_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
    items
}

impl Plan<'_> {
    fn zheader(&self, name: &[u8], mixed: bool) -> Result<Option<Header>> {
        match self.header(name)? {
            Some(h) if !h.live(self.now) => Ok(None),
            Some(h) if h.kind == Kind::ZSet || mixed && h.kind == Kind::Set => Ok(Some(h)),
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

    fn scores(&self, name: &[u8], header: Option<Header>) -> Result<Scores> {
        let mut scores = Scores::new();
        let Some(h) = header else { return Ok(scores) };
        let prefix = object::prefix(self.slot, name, h.generation);
        let order = object::order_range(self.slot, name, h.generation).start;
        let mut bytes = 0;
        let mut reverse = 0;
        for (k, v) in self.view {
            if let Some(member) = k.strip_prefix(prefix.as_slice()) {
                if member.len() > MAX_FIELD {
                    return Err(Error::Corrupt);
                }
                if h.kind == Kind::Set {
                    if !v.is_empty() {
                        return Err(Error::Corrupt);
                    }
                    bytes += member.len();
                    scores.insert(member.to_vec(), Score::new(1.)?);
                    continue;
                }
                let score = Score::decode(v)?;
                let index = object::order_key(self.slot, name, h.generation, score, member);
                if self.view.get(&index).map(Vec::as_slice) != Some(&[]) {
                    return Err(Error::Corrupt);
                }
                bytes += member.len() + 8;
                scores.insert(member.to_vec(), score);
            } else if k.starts_with(&order) {
                reverse += 1;
            }
        }
        if bytes != h.bytes as usize
            || scores.len() != h.count as usize
            || reverse != if h.kind == Kind::Set { 0 } else { scores.len() }
        {
            return Err(Error::Corrupt);
        }
        Ok(scores)
    }

    fn update_scores(
        &mut self,
        name: &[u8],
        header: Option<Header>,
        before: &Scores,
        after: &Scores,
    ) -> Result<()> {
        if before == after {
            return Ok(());
        }
        let rev = self.advance(name)?;
        let generation = header.map_or(rev, |h| h.generation);
        let index = |m: &[u8], s| object::order_key(self.slot, name, generation, s, m);
        for (m, &s) in before {
            if after.get(m) != Some(&s) {
                self.changes.insert(index(m, s), None);
                if !after.contains_key(m) {
                    self.changes
                        .insert(member_key(self.slot, name, generation, m), None);
                }
            }
        }
        for (m, &s) in after {
            if before.get(m) != Some(&s) {
                self.changes.insert(
                    member_key(self.slot, name, generation, m),
                    Some(s.bytes().to_vec()),
                );
                self.changes.insert(index(m, s), Some(vec![]));
            }
        }
        self.publish(
            name,
            Header {
                kind: Kind::ZSet,
                generation,
                expires: header.map_or(0, |h| h.expires),
                count: after.len() as u32,
                bytes: after.keys().map(|m| m.len() as u32 + 8).sum(),
            },
        )
    }

    fn combine(&mut self, name: &[u8], calc: &Calculation) -> Result<Reply> {
        // Retain duplicate operands with their own weights. Validate even
        // sources that cannot contribute after an empty intersection.
        let mut inputs = Vec::new();
        for (i, key) in calc.keys.iter().enumerate() {
            inputs.push((i, self.scores(key, self.zheader(key, true)?)?));
        }
        if !matches!(calc.op, Algebra::Difference) {
            inputs.sort_by_key(|(_, v)| v.len());
        }
        let mut result = Scores::new();
        for (pos, (i, input)) in inputs.into_iter().enumerate() {
            match calc.op {
                Algebra::Difference if pos > 0 => result.retain(|m, _| !input.contains_key(m)),
                Algebra::Intersect | Algebra::Count(_) if pos > 0 => {
                    result.retain(|m, _| input.contains_key(m));
                    for (m, score) in &mut result {
                        *score = calc.combine(i, input[m], Some(*score))?;
                    }
                }
                _ => {
                    for (m, s) in input {
                        let score = calc.combine(i, s, result.get(&m).copied())?;
                        result.insert(m, score);
                    }
                }
            }
        }
        let size = result.len();
        if let Algebra::Count(limit) = calc.op {
            return Ok(Reply::Number(
                if limit == 0 { size } else { size.min(limit) } as i64,
            ));
        }
        if !calc.store {
            return Ok(Reply::Scored(ordered(result), calc.with));
        }
        if size == 0 {
            return Ok(Reply::Number(self.replace(name, BTreeSet::new())?));
        }
        if self.header(name)?.is_none() {
            if let Some(raw) = self.view.get(&data_key(self.slot, name)) {
                Record::decode(raw.clone())?;
            }
        }
        // New generation, including self-overwrite. No input TTL is copied.
        self.update_scores(name, None, &Scores::new(), &result)?;
        Ok(Reply::Number(size as i64))
    }

    pub(super) fn sorted(mut self, req: &Request, op: &ZOp) -> Result<(Reply, Updates)> {
        let name = &req.key;
        if let ZOp::Increment(_, _, Some(id)) = op {
            self.state(name)?;
            let key = receipt::key(req.slot, name, id);
            if let Some(reply) =
                receipt::lookup(&req.op, self.view.get(&key).map(Vec::as_slice), self.now)?
            {
                return Ok((reply, self.changes));
            }
        }
        if let ZOp::Combine(calc) = op {
            return Ok((self.combine(name, calc)?, self.changes));
        }
        let header = self.zheader(name, false)?;
        let scores = self.scores(name, header)?;
        let reply = match op {
            ZOp::Combine(_) => return Err(Error::Arguments),
            ZOp::Range(range, with) => Reply::Scored(range.select(ordered(scores)), *with),
            ZOp::Count(range) => Reply::Number(range.select(ordered(scores)).len() as i64),
            ZOp::Rank(m, rev, with) => {
                let mut items = ordered(scores);
                if *rev {
                    items.reverse();
                }
                match items.iter().enumerate().find(|(_, p)| p.0 == *m) {
                    Some((i, (_, s))) if *with => Reply::Rank(i as i64, *s),
                    Some((i, _)) => Reply::Number(i as i64),
                    None if *with => Reply::NullArray,
                    None => Reply::Value(None),
                }
            }
            ZOp::Scan(scan) => {
                let (start, cursor) = scan.page(name, self.state(name)?.revision, scores.len())?;
                let page = scores
                    .into_iter()
                    .skip(start)
                    .take(scan.count)
                    .filter(|(m, _)| scan.matches(m))
                    .collect();
                Reply::ZScan(cursor.to_string().into_bytes(), page)
            }
            ZOp::Trim(window) => {
                let mut after = scores.clone();
                for (m, _) in window.select(ordered(scores.clone())) {
                    after.remove(&m);
                }
                self.update_scores(name, header, &scores, &after)?;
                Reply::Number((scores.len() - after.len()) as i64)
            }
            ZOp::Card => Reply::Number(scores.len() as i64),
            ZOp::Score(m) => Reply::Score(scores.get(m).copied()),
            ZOp::Many(list) => Reply::Scores(list.iter().map(|m| scores.get(m).copied()).collect()),
            ZOp::Increment(delta, m, id) => {
                let next = Score::new(scores.get(m).map_or(0., |s| s.value()) + delta.value())?;
                let mut after = scores.clone();
                after.insert(m.clone(), next);
                self.update_scores(name, header, &scores, &after)?;
                if let Some(id) = id {
                    // A new receipt is a durable change even when rounding
                    // or a zero delta leaves both index rows unchanged.
                    if self.changes.is_empty() {
                        self.advance_meta(name)?;
                    }
                    self.changes.insert(
                        receipt::key(req.slot, name, id),
                        Some(receipt::encode_score(*delta, m, next)),
                    );
                }
                Reply::Score(Some(next))
            }
            ZOp::Add(options, pairs) => {
                let mut after = scores.clone();
                let mut changed = 0;
                let mut result = None;
                for &(s, ref m) in pairs {
                    let old = after.get(m).copied();
                    if let Some(next) = options.next(old, s)? {
                        changed += i64::from(old != Some(next));
                        after.insert(m.clone(), next);
                        result = Some(next);
                    }
                }
                self.update_scores(name, header, &scores, &after)?;
                if options.incr {
                    Reply::Score(result)
                } else if options.ch {
                    Reply::Number(changed)
                } else {
                    Reply::Number((after.len() - scores.len()) as i64)
                }
            }
            ZOp::Remove(members) => {
                let mut after = scores.clone();
                for m in members {
                    after.remove(m);
                }
                self.update_scores(name, header, &scores, &after)?;
                Reply::Number((scores.len() - after.len()) as i64)
            }
        };
        Ok((reply, self.changes))
    }
}

async fn cached_score(
    cache: &Cache,
    key: &[u8],
    state: State,
    now: u64,
    expires: u64,
    fetch: impl std::future::Future<Output = Result<Option<Vec<u8>>>>,
) -> Result<Reply> {
    let reply = cache
        .read(key, state, now, async {
            Ok(fetch.await?.map(|value| Record { expires, value }.encode()))
        })
        .await?;
    let Reply::Value(value) = reply else {
        return Err(Error::Corrupt);
    };
    Ok(Reply::Score(
        value.as_deref().map(Score::decode).transpose()?,
    ))
}

impl Store {
    pub(in crate::storage) async fn sorted(&self, req: &Request, op: &ZOp) -> Result<Reply> {
        let slot = req.slot;
        if let Backend::Memory(db) = &self.backend {
            let mut db = db.lock().await;
            let now = now_ms()?;
            let plan = Plan::new(req, self.owner, &db, now);
            if let (Some(cache), ZOp::Score(m)) = (&self.cache, op) {
                let Some(h) = plan.zheader(&req.key, false)? else {
                    return Ok(Reply::Score(None));
                };
                let key = member_key(slot, &req.key, h.generation, m);
                let state = plan.state(&req.key)?;
                let value = db.get(&key).cloned();
                drop(db);
                return cached_score(cache, &key, state, now, h.expires, async { Ok(value) }).await;
            }
            let (reply, changes) = plan.sorted(req, op)?;
            apply_memory(&mut db, slot, changes)?;
            return Ok(reply);
        }
        let mut names = BTreeSet::from([req.key.as_slice()]);
        if let ZOp::Combine(calc) = op {
            names.extend(calc.keys.iter().map(Vec::as_slice));
        }
        if !op.is_read() {
            return self.write_collection(req, names).await;
        }
        let client = self.offline_client().await?;
        let ts = client.current_timestamp().await.map_err(unavailable)?;
        let now = ts.physical as u64;
        let version = ts.version();
        let (snapshot, incarnation) = ready_snapshot(client, ts).await?;
        let mut snapshot = snapshot.with_read_locks(self.reads.locks.clone());
        let keys = names
            .iter()
            .flat_map(|name| {
                [
                    stripe_key(slot, stripe(name)),
                    data_key(slot, name),
                    header_key(slot, name),
                ]
            })
            .chain([slot_key(slot)])
            .collect::<BTreeSet<_>>();
        let mut view = by_key(snapshot.batch_get(keys).await.map_err(unavailable)?);
        for name in names {
            let Some(h) = Plan::new(req, self.owner, &view, now)
                .zheader(name, matches!(op, ZOp::Combine(_)))?
            else {
                continue;
            };
            if let (Some(cache), ZOp::Score(m)) = (&self.cache, op) {
                let key = member_key(slot, name, h.generation, m);
                let state = Plan::new(req, self.owner, &view, now).state(name)?;
                let reply = cached_score(
                    cache,
                    &recovery::cache_key(incarnation, &key),
                    state,
                    now,
                    h.expires,
                    async {
                        #[cfg(feature = "fault-injection")]
                        tikv_client::test_gate::pause("zset_fill").await;
                        let value = snapshot.get(key.clone()).await.map_err(unavailable)?;
                        if let Some(raw) = &value {
                            let index =
                                object::order_key(slot, name, h.generation, Score::decode(raw)?, m);
                            if snapshot.get(index).await.map_err(unavailable)?.as_deref()
                                != Some(&[])
                            {
                                return Err(Error::Corrupt);
                            }
                        }
                        check_snapshot(client, version).await?;
                        Ok(value)
                    },
                )
                .await?;
                check_snapshot(client, version).await?;
                return Ok(reply);
            }
            for range in ranges(slot, name, h) {
                view.extend(by_key(
                    snapshot
                        .scan(range, MAX_FIELDS as u32 + 1)
                        .await
                        .map_err(unavailable)?,
                ));
            }
        }
        check_snapshot(client, version).await?;
        Ok(Plan::new(req, self.owner, &view, now).sorted(req, op)?.0)
    }
}
