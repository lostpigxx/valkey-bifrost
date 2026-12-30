//! Writers lock one stripe. Handoff locks all stripes, including absent ones.
use crate::cache::Cache;
use crate::group::{Admission, Batch, Lane};
use crate::protocol::{integer, Error, Operation, Reply, Request, Result};
use crate::reads::{Reads, RESPONSE_LIMIT};
use crate::record::{data_key, slot_key, stripe, stripe_key, stripes, Owner, Record, State};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
mod archive;
pub use archive::{shards, Archive, MAX_ARCHIVE_BYTES};
mod collection;
mod cross;
mod hash;
mod metrics;
mod object;
mod receipt;
mod recovery;
mod stamp;
pub(crate) use recovery::{ready_snapshot, try_ready_batch};
mod string;
mod sweep;
pub use cross::MAX_BATCH;
use metrics::Metrics;
use std::sync::atomic::Ordering::Relaxed;
use string::{change, visible, Effect};
use tikv_client::transaction::Mutation;
use tikv_client::TimestampExt;
use tikv_client::{CheckLevel, KvPair, Transaction, TransactionClient, TransactionOptions};
use tokio::sync::{Mutex, OnceCell};

pub(crate) type Map = HashMap<Vec<u8>, Vec<u8>>;

enum Backend {
    Memory(Mutex<Map>),
    TiKv {
        endpoints: Vec<String>,
        client: OnceCell<TransactionClient>,
    },
}

pub struct Store {
    #[cfg(test)]
    lose_ack: std::sync::atomic::AtomicBool,
    backend: Backend,
    cache: Option<Cache>,
    reads: Reads,
    metrics: Metrics,
    owner: Owner,
    // Local admission only. TiKV also serializes other processes on each stripe.
    lanes: Vec<Arc<Lane>>,
    cross: cross::Pool,
    grouped: std::sync::atomic::AtomicU64,
}

pub(crate) fn unavailable(e: tikv_client::Error) -> Error {
    eprintln!("bifrost storage: {e}");
    Error::Unavailable
}

fn now_ms() -> Result<u64> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| Error::Unavailable)?
        .as_millis() as u64)
}

struct Changes {
    changed: bool,
    replies: Vec<Result<Reply>>,
    value: Option<Vec<u8>>,
}

// One locked current read and one PD time for the whole group. Only
// adjacent increments share a transaction. A failed step leaves its exact
// predecessor intact (in particular, do not sum deltas across overflow).
fn apply(
    op: Operation,
    followers: impl Iterator<Item = i64>,
    state: &mut State,
    raw: Option<Vec<u8>>,
    now: u64,
) -> Result<Changes> {
    let mut current = raw.map(Record::decode).transpose()?;
    let mut replies = Vec::with_capacity(1 + followers.size_hint().0);
    let original = state.revision;
    for step in std::iter::once(op).chain(followers.map(Operation::IncrBy)) {
        let result = change(step, current.as_ref(), now).and_then(|(reply, next)| {
            let updated = match next {
                Effect::Keep => return Ok(reply),
                Effect::Put(r) => Some(r),
                Effect::Delete => None,
            };
            state.revision = state.revision.checked_add(1).ok_or(Error::Overflow)?;
            current = updated;
            Ok(reply)
        });
        replies.push(result);
    }
    if original == state.revision && replies[0].is_err() {
        // All steps failed on the same input. Roll back without creating a stripe.
        return Err(replies[0].as_ref().unwrap_err().to_owned());
    }
    Ok(Changes {
        changed: state.revision != original,
        replies,
        value: current.map(|r| r.encode()),
    })
}

// The root owns the slot. Only stripes accumulate revisions.
struct Authority {
    active: Vec<(Vec<u8>, State)>,
    total: State,
}

impl Authority {
    fn decode(slot: u16, mut values: Map) -> Result<Self> {
        let root = values.remove(&slot_key(slot));
        if root.is_none() && !values.is_empty() {
            return Err(Error::Corrupt);
        }
        let mut total = State::root(root)?;
        let mut active = Vec::with_capacity(values.len());
        for (key, raw) in values {
            let state = State::decode(Some(raw))?;
            if state.owner != total.owner {
                return Err(Error::Corrupt);
            }
            total.revision = total
                .revision
                .checked_add(state.revision)
                .ok_or(Error::Overflow)?;
            active.push((key, state));
        }
        Ok(Self { active, total })
    }
}

impl Store {
    pub fn memory() -> Self {
        use std::hash::{BuildHasher, RandomState};
        // An ephemeral incarnation per in-process store. Cluster zero is
        // reserved for memory. Reloads cannot reuse prior missing-key tokens.
        let id = RandomState::new().hash_one("bifrost memory").max(1);
        let db = Map::from([(vec![8], id.to_be_bytes().to_vec())]);
        Self::new(Backend::Memory(Mutex::new(db)), Owner::default())
    }

    pub fn tikv(endpoints: Vec<String>, owner: Owner) -> Self {
        Self::new(
            Backend::TiKv {
                endpoints,
                client: OnceCell::new(),
            },
            owner,
        )
    }

    fn new(backend: Backend, owner: Owner) -> Self {
        Self {
            #[cfg(test)]
            lose_ack: false.into(),
            backend,
            cache: None,
            reads: Reads::new(),
            metrics: Metrics::default(),
            owner,
            lanes: (0..16384).map(|_| Arc::new(Lane::default())).collect(),
            cross: cross::Pool::new(MAX_BATCH),
            grouped: 0.into(),
        }
    }

    pub(crate) fn with_point_cleanup(mut self, enabled: bool) -> Self {
        self.reads.locks = Arc::new(tikv_client::transaction::ReadLocks::new(enabled));
        self
    }

    pub fn with_cache(mut self, entries: usize) -> Self {
        self.cache = std::num::NonZeroUsize::new(entries).map(Cache::new);
        self
    }

    pub fn read_snapshots(&self) -> u64 {
        self.reads.snapshots()
    }

    pub fn grouped(&self) -> u64 {
        self.grouped.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn cache_stats(&self) -> (u64, u64, u64) {
        self.cache.as_ref().map(Cache::stats).unwrap_or_default()
    }

    async fn client(&self) -> Result<&TransactionClient> {
        // A sharded import stores a non-incarnation in 08 until the entire
        // validated namespace is present. Even a warm frontend must check it.
        let client = self.offline_client().await?;
        recovery::current(client).await?;
        Ok(client)
    }

    async fn offline_client(&self) -> Result<&TransactionClient> {
        let Backend::TiKv { endpoints, client } = &self.backend else {
            return Err(Error::Unavailable);
        };
        client
            .get_or_try_init(|| async {
                TransactionClient::new_with_config(
                    endpoints.clone(),
                    tikv_client::Config::default()
                        .with_grpc_max_decoding_message_size(RESPONSE_LIMIT),
                )
                .await
                .map_err(unavailable)
            })
            .await
    }

    /// Read the current authority without requiring the caller to own the slot.
    pub async fn status(&self, slot: u16) -> Result<State> {
        if slot >= 16384 {
            return Err(Error::Arguments);
        }
        let client = self.offline_client().await?;
        let ts = client.current_timestamp().await.map_err(unavailable)?;
        let (mut snapshot, _) = ready_snapshot(client, ts).await?;
        let mut keys = stripes(slot);
        keys.push(slot_key(slot));
        let values = by_key(snapshot.batch_get(keys).await.map_err(unavailable)?);
        Ok(Authority::decode(slot, values)?.total)
    }

    /// Called only by a coordinator with the expected owner and epoch.
    /// Update every materialized stripe and the fallback root atomically.
    pub async fn transfer(&self, slot: u16, next_id: u64) -> Result<State> {
        if slot >= 16384 || next_id == 0 || next_id == self.owner.id {
            return Err(Error::Arguments);
        }
        let epoch = self.owner.epoch.checked_add(1).ok_or(Error::Overflow)?;
        let owner = Owner { id: next_id, epoch };
        let (mut tx, values) =
            lock_current(&self.metrics, self.offline_client().await?, slot, None).await?;
        let staged = async {
            let authority = Authority::decode(slot, values)?;
            authority.total.check(self.owner)?;
            let mut changes = vec![Mutation::Put(slot_key(slot).into(), owner.encode())];
            for (k, state) in authority.active {
                changes.push(Mutation::Put(k.into(), State { owner, ..state }.encode()));
            }
            self.metrics.stage(&mut tx, changes)?;
            Ok(State {
                owner,
                ..authority.total
            })
        }
        .await;
        finish(&self.metrics, tx, staged).await
    }

    pub async fn execute(&self, req: Request) -> Result<Reply> {
        #[cfg(feature = "bench-metrics")]
        let phase = if req.is_read() {
            &self.metrics.execute_read
        } else {
            &self.metrics.execute_write
        };
        let work = self.execute_request(req);
        #[cfg(feature = "bench-metrics")]
        let work = phase.time(work);
        work.await
    }

    async fn execute_request(&self, req: Request) -> Result<Reply> {
        match &req.op {
            Operation::Compare(op, _) => return self.conditional(&req, op).await,
            Operation::Versioned(read) => return self.versioned(&req, read).await,
            Operation::SlotScan(scan) => return self.slot_scan(&req, scan).await,
            Operation::List(op, _) => return self.list(&req, op).await,
            Operation::Sorted(op) => return self.sorted(&req, op).await,
            Operation::Members(op) => return self.members(&req, op).await,
            Operation::MGet(_)
            | Operation::MSet(_)
            | Operation::ExistsMany(_)
            | Operation::Keys(..) => return self.whole(&req).await,
            _ => {}
        }
        let id = stripe(&req.key);
        let meta = stripe_key(req.slot, id);
        let key = match &req.op {
            Operation::Result(id) | Operation::ResultStatus(id) => {
                receipt::key(req.slot, &req.key, id)
            }
            _ => data_key(req.slot, &req.key),
        };
        if let Backend::Memory(store) = &self.backend {
            let mut db = store.lock().await;
            let mut state = State::decode(db.get(&meta).cloned())?;
            state.check(self.owner)?;
            let now = now_ms()?;
            let raw = db.get(&key).cloned();
            if let Operation::Hash(op) = &req.op {
                if let (Some(cache), crate::protocol::HashOp::Get(f), Some(object::HASH)) =
                    (&self.cache, op, raw.as_deref())
                {
                    let bytes = db.get(&object::header_key(req.slot, &req.key));
                    let h =
                        object::Header::checked(bytes.map(Vec::as_slice), state, raw.as_deref())?;
                    if !h.live(now) {
                        return Ok(Reply::Value(None));
                    }
                    let key = object::field_key(&req, h.generation, f);
                    let value = db.get(&key).cloned();
                    drop(db);
                    return cache
                        .read(&key, state, now, async {
                            Ok(value.map(|value| {
                                Record {
                                    expires: h.expires,
                                    value,
                                }
                                .encode()
                            }))
                        })
                        .await;
                }
                return hash::memory(&mut db, &req, op, state, now);
            }
            if req.is_read() {
                if !matches!(req.op, Operation::Result(_) | Operation::ResultStatus(_))
                    && object::is_collection(raw.as_deref())
                {
                    let bytes = db.get(&object::header_key(req.slot, &req.key));
                    let h =
                        object::Header::checked(bytes.map(Vec::as_slice), state, raw.as_deref())?;
                    return object::generic_read(&req.op, h, now);
                }
                drop(db);
                if let (Operation::Get, Some(cache)) = (&req.op, &self.cache) {
                    return cache.read(&key, state, now, async { Ok(raw) }).await;
                }
                return visible(&req.op, raw, now);
            }
            let receipt = receipt::write_key(&req);
            if let Some((k, _)) = &receipt {
                if let Some(reply) = receipt::lookup(&req.op, db.get(k).map(Vec::as_slice), now)? {
                    return Ok(reply);
                }
            }
            let header_key = object::header_key(req.slot, &req.key);
            let h = if object::is_collection(raw.as_deref()) {
                Some(object::Header::checked(
                    db.get(&header_key).map(Vec::as_slice),
                    state,
                    raw.as_deref(),
                )?)
            } else {
                None
            };
            let (mut changes, updated) =
                object::apply_any(req.op, std::iter::empty(), &mut state, raw, h, now)?;
            if !changes.changed {
                return changes.replies.pop().unwrap();
            }
            if let Some((k, delta)) = receipt {
                db.insert(k, receipt::encode(delta, &changes.replies[0])?);
            }
            if h.is_some() {
                if let Some(updated) = updated {
                    db.insert(header_key, updated.encode());
                } else {
                    db.remove(&header_key);
                    object::discard_fields(&mut db, req.slot, &req.key);
                }
            }
            db.insert(stamp::key(&key), state.revision.to_be_bytes().to_vec());
            db.insert(meta, state.encode());
            match changes.value {
                Some(v) => {
                    db.insert(key, v);
                }
                None => {
                    db.remove(&key);
                }
            }
            return changes.replies.pop().unwrap();
        }

        if req.is_read() {
            let client = self.offline_client().await?;
            let is_get = matches!(req.op, Operation::Get);
            let data = (self.cache.is_none() || !is_get).then_some(key.as_slice());
            let batch = self.reads.register(&meta, data, is_get);
            let view = self.reads.view(&batch, client).await?;
            let now = view.ts.physical as u64;
            let snapshot = || {
                client
                    .snapshot(
                        view.ts.clone(),
                        TransactionOptions::new_optimistic().read_only(),
                    )
                    .with_read_locks(self.reads.locks.clone())
            };
            let state = match view.values.get(&meta) {
                Some(raw) => State::decode(Some(raw.clone()))?,
                None => State::root(
                    snapshot()
                        .get(slot_key(req.slot))
                        .await
                        .map_err(unavailable)?,
                )?,
            };
            state.check(self.owner)?;
            if let Operation::Hash(op) = &req.op {
                return self
                    .read_hash(
                        &req,
                        op,
                        state,
                        view.values.get(&key),
                        (now, view.incarnation),
                        snapshot(),
                    )
                    .await;
            }
            let marker = if let (Operation::Get, Some(cache)) = (&req.op, &self.cache) {
                let reply = cache
                    .read(
                        &recovery::cache_key(view.incarnation, &key),
                        state,
                        now,
                        async {
                            #[cfg(feature = "fault-injection")]
                            tikv_client::test_gate::pause("string_fill").await;
                            let raw = snapshot().get(key.clone()).await.map_err(unavailable)?;
                            if object::is_collection(raw.as_deref()) {
                                return Err(Error::WrongType);
                            }
                            Ok(raw)
                        },
                    )
                    .await;
                if reply != Err(Error::WrongType) {
                    return reply;
                }
                snapshot().get(key.clone()).await.map_err(unavailable)?
            } else if !matches!(req.op, Operation::Result(_) | Operation::ResultStatus(_)) {
                view.values
                    .get(&key)
                    .filter(|v| object::is_collection(Some(v)))
                    .cloned()
            } else {
                None
            };
            if let Some(marker) = marker {
                let raw = snapshot()
                    .get(object::header_key(req.slot, &req.key))
                    .await
                    .map_err(unavailable)?;
                let h = object::Header::checked(raw.as_deref(), state, Some(&marker))?;
                return object::generic_read(&req.op, h, now);
            }
            return visible(&req.op, view.values.get(&key).cloned(), now);
        }

        // Bound local queue memory. Collisions only reduce concurrency.
        let lane = lane_index(req.slot, id);
        let waiting = std::time::Instant::now();
        let batch = match self.lanes[lane].enter(&req).await {
            Admission::Finished(reply) => return reply,
            Admission::Lead(batch) => batch,
        };
        let selected = std::time::Instant::now();
        self.metrics.lane_wait.record(selected - waiting);
        self.metrics.lane_member_wait.record(selected - waiting);
        for queued in batch.follower_starts() {
            self.metrics.lane_member_wait.record(selected - queued);
        }
        // No restore I/O until the FIFO and the cross-key window are sealed.
        // Cancellation must never detach a follower from its original leader.
        let outcome = self.dispatch(req, meta, key, &batch).await;
        if let Ok(replies) = &outcome {
            self.grouped.fetch_add(
                (replies.len() - 1) as u64,
                std::sync::atomic::Ordering::Relaxed,
            );
        }
        batch.complete(outcome)
    }

    async fn write(
        &self,
        req: Request,
        meta: Vec<u8>,
        key: Vec<u8>,
        batch: &Batch,
        admitted: Option<u64>,
    ) -> Result<Vec<Result<Reply>>> {
        let client = self.offline_client().await?;
        // Keep split groups on their original recovery admission and lock path.
        let batch_stamp = cfg!(feature = "single-lock-batch")
            && admitted.is_none()
            && matches!(&req.op, Operation::Set(_, options) if *options == Default::default());
        let (mut tx, mut values) = lock_set(
            &self.metrics,
            client,
            req.slot,
            Targets::Single {
                meta: &meta,
                key: &key,
                batch_stamp,
            },
            admitted,
        )
        .await?;
        let staged = async {
            // A snapshot get here could predate the transaction that just released the slot.
            let mut changes = Vec::with_capacity(3);
            let mut state = locked_state(req.slot, &meta, &mut values, &mut changes)?;
            state.check(self.owner)?;
            stamp::revision(values.get(&stamp::key(&key)), state)?;
            let raw = values.remove(&key);
            if let Operation::Hash(op) = &req.op {
                let (reply, updates) = hash::write(client, &mut tx, &req, op, state, raw).await?;
                if updates.is_empty() {
                    return Ok((vec![Ok(reply)], false));
                }
                changes.extend(updates.into_iter().map(|(key, value)| match value {
                    Some(v) => Mutation::Put(key.into(), v),
                    None => Mutation::Delete(key.into()),
                }));
                self.metrics.stage(&mut tx, changes)?;
                return Ok((vec![Ok(reply)], true));
            }
            let receipt = receipt::write_key(&req);
            let previous = match &receipt {
                Some((k, _)) => tx.get_for_update(k.clone()).await.map_err(unavailable)?,
                None => None,
            };
            let header_key = object::header_key(req.slot, &req.key);
            let h = if object::is_collection(raw.as_deref()) {
                let bytes = tx
                    .get_for_update(header_key.clone())
                    .await
                    .map_err(unavailable)?;
                Some(object::Header::checked(
                    bytes.as_deref(),
                    state,
                    raw.as_deref(),
                )?)
            } else {
                None
            };
            let now = self
                .metrics
                .txn_clock
                .time(client.current_timestamp())
                .await
                .map_err(unavailable)?
                .physical as u64;
            if let Some(reply) = receipt::lookup(&req.op, previous.as_deref(), now)? {
                return Ok((vec![Ok(reply)], false));
            }
            let (result, updated) =
                object::apply_any(req.op, batch.deltas(), &mut state, raw, h, now)?;
            if !result.changed {
                return Ok((result.replies, false));
            }
            if h.is_some() {
                changes.push(match updated {
                    Some(h) => Mutation::Put(header_key.into(), h.encode()),
                    None => Mutation::Delete(header_key.into()),
                });
            }
            if let Some((k, delta)) = receipt {
                changes.push(Mutation::Put(
                    k.into(),
                    receipt::encode(delta, &result.replies[0])?,
                ));
            }
            changes.push(stamp::put(&key, state));
            let data = match result.value {
                Some(v) => Mutation::Put(key.into(), v),
                None => Mutation::Delete(key.into()),
            };
            changes.push(Mutation::Put(meta.into(), state.encode()));
            changes.push(data);
            self.metrics.stage(&mut tx, changes)?;
            Ok((result.replies, true))
        }
        .await;
        if let Ok((replies, false)) = staged {
            self.metrics.rollback(&mut tx).await?;
            return Ok(replies);
        }
        let result = finish(&self.metrics, tx, staged.map(|(replies, _)| replies)).await;
        #[cfg(test)]
        if result.is_ok() && self.lose_ack.swap(false, Relaxed) {
            return Err(Error::Unknown);
        }
        result
    }
}

fn locked_state(
    slot: u16,
    meta: &[u8],
    values: &mut Map,
    changes: &mut Vec<Mutation>,
) -> Result<State> {
    if let Some(raw) = values.remove(meta) {
        return State::decode(Some(raw));
    }
    let root = slot_key(slot);
    if let Some(raw) = values.remove(&root) {
        return State::root(Some(raw));
    }
    let state = State::default();
    changes.push(Mutation::Put(root.into(), state.owner.encode()));
    Ok(state)
}

// Check after reading. A pre-scan check alone cannot protect a long scan.
async fn check_snapshot(client: &TransactionClient, version: u64) -> Result<()> {
    if version <= client.gc_safe_point().await.map_err(unavailable)? {
        return Err(Error::SnapshotExpired);
    }
    Ok(())
}

async fn begin(client: &TransactionClient) -> Result<Transaction> {
    // Dropping a request at its deadline must not panic across the module boundary.
    client
        // The client disables 1PC if prewrite spans multiple Regions or batches.
        .begin_with_options(
            TransactionOptions::new_pessimistic()
                .try_one_pc()
                .drop_check(CheckLevel::Warn),
        )
        .await
        .map_err(unavailable)
}

// A split or sweep already has an admission, including generation zero.
// A fresh admission needs a snapshot, never a read in the write buffer.
async fn begin_admitted(
    metrics: &Metrics,
    client: &TransactionClient,
    prior: Option<u64>,
) -> Result<(Transaction, u64)> {
    let admitted = match prior {
        None if !cfg!(feature = "reuse-admission-ts") => Some(recovery::current(client).await?),
        other => other,
    };
    let tx = metrics.txn_begin.time(begin(client)).await?;
    if let Some(id) = admitted {
        return Ok((tx, id));
    }
    #[cfg(feature = "fault-injection")]
    tikv_client::test_gate::pause("admission_ts").await;
    match recovery::ready_snapshot(client, tx.start_timestamp()).await {
        Ok((_, id)) => Ok((tx, id)),
        Err(err) => finish(metrics, tx, Err(err)).await,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LockFailure {
    Conflict,
    Deadlock,
}

// Only call on errors from the initial current read. The SDK rolls back
// partial successes before unwrapping them. Never retry an uncleaned shard,
// mixed/unknown error, or a message that merely contains "deadlock".
fn lock_failure(e: &tikv_client::Error) -> Option<LockFailure> {
    use tikv_client::Error::*;
    match e {
        PessimisticLockError {
            inner,
            success_keys,
        } if success_keys.is_empty() => lock_failure(inner),
        MultipleKeyErrors(errors) | ExtractedErrors(errors) if !errors.is_empty() => {
            let mut kind = LockFailure::Conflict;
            for error in errors {
                if lock_failure(error)? == LockFailure::Deadlock {
                    kind = LockFailure::Deadlock;
                }
            }
            Some(kind)
        }
        // The SDK can exhaust lock resolution before a crashed writer's
        // 20s pessimistic lock expires. This is still the initial current
        // read, before staging. Never classify prewrite locks this way.
        ResolveLockError(locks)
            if !locks.is_empty()
                && locks
                    .iter()
                    .all(|l| l.lock_type().as_str_name() == "PessimisticLock") =>
        {
            Some(LockFailure::Conflict)
        }
        KeyError(e) if e.abort.is_empty() && e.deadlock.is_some() => Some(LockFailure::Deadlock),
        KeyError(e) if e.abort.is_empty() && e.conflict.is_some() => Some(LockFailure::Conflict),
        _ => None,
    }
}

// Contending single-key writers may need to wait out several consecutive
// commits from a peer. Sleep at most 895 ms total, still bounded by the
// outer request deadline. Handoff keeps its existing retry budget.
const WRITE_LOCK_RETRIES: usize = 32;
const TRANSFER_LOCK_RETRIES: usize = 12;

// Only existing keys are returned, potentially reordered across Regions.
pub(crate) fn by_key(pairs: impl IntoIterator<Item = KvPair>) -> Map {
    pairs
        .into_iter()
        .map(|KvPair(k, v)| (k.into(), v))
        .collect()
}

fn lane_index(slot: u16, id: u8) -> usize {
    usize::from(slot ^ (u16::from(id) << 6))
}

enum Targets<'a> {
    Single {
        meta: &'a [u8],
        key: &'a [u8],
        batch_stamp: bool,
    },
    Many(Vec<Vec<u8>>, Vec<Vec<u8>>),
    Handoff,
}

impl<'a> Targets<'a> {
    fn single(meta: &'a [u8], key: &'a [u8]) -> Self {
        Self::Single {
            meta,
            key,
            batch_stamp: false,
        }
    }
}

async fn lock_current(
    metrics: &Metrics,
    client: &TransactionClient,
    slot: u16,
    target: Option<(&[u8], &[u8])>,
) -> Result<(Transaction, Map)> {
    let targets = match target {
        Some((meta, key)) => Targets::single(meta, key),
        None => Targets::Handoff,
    };
    lock_set(metrics, client, slot, targets, None).await
}

async fn lock_set(
    metrics: &Metrics,
    client: &TransactionClient,
    slot: u16,
    targets: Targets<'_>,
    admitted: Option<u64>,
) -> Result<(Transaction, Map)> {
    // Keep the original admission across every lock retry and group split.
    let (mut tx, admitted) = begin_admitted(metrics, client, admitted).await?;
    // Another process may commit between fetching for_update_ts and taking the
    // first lock, or concurrent Region requests can form a wait cycle.
    let retries = if !matches!(targets, Targets::Handoff) {
        WRITE_LOCK_RETRIES
    } else {
        TRANSFER_LOCK_RETRIES
    };
    for attempt in 0..=retries {
        #[cfg(feature = "fault-injection")]
        tikv_client::test_gate::pause("locking").await;
        let locked = metrics
            .txn_lock
            .time(async {
                // A contended cross-Region pair can repeatedly win one
                // shard each. After a confirmed rollback, serialize on
                // authority first, then take a fresh current read of data
                // while still holding that stripe. Never reuse prior values.
                let mut values = match &targets {
                    Targets::Single { meta, key, .. } if attempt > 0 => {
                        let mut current = Map::new();
                        for k in [meta, key] {
                            if let Some(value) = tx.get_for_update(k.to_vec()).await? {
                                current.insert(k.to_vec(), value);
                            }
                        }
                        current
                    }
                    // The SDK chooses the first input key as the primary.
                    Targets::Single {
                        meta,
                        key,
                        batch_stamp: true,
                    } => by_key(
                        tx.batch_get_for_update([meta.to_vec(), key.to_vec(), stamp::key(key)])
                            .await?,
                    ),
                    Targets::Single { meta, key, .. } => by_key(
                        tx.batch_get_for_update([meta.to_vec(), key.to_vec()])
                            .await?,
                    ),
                    Targets::Handoff => by_key(tx.batch_get_for_update(stripes(slot)).await?),
                    Targets::Many(metadata, data) => {
                        let mut current = by_key(tx.batch_get_for_update(metadata.clone()).await?);
                        current.extend(by_key(tx.batch_get_for_update(data.clone()).await?));
                        current
                    }
                };
                let versions: Vec<_> = match &targets {
                    Targets::Single {
                        key, batch_stamp, ..
                    } if (attempt > 0 || !batch_stamp) && key.first() == Some(&2) => {
                        vec![stamp::key(key)]
                    }
                    Targets::Many(_, keys) => keys.iter().map(|k| stamp::key(k)).collect(),
                    _ => vec![],
                };
                if !versions.is_empty() {
                    values.extend(by_key(tx.batch_get_for_update(versions).await?));
                }
                // Acquire the root after stripes, including during handoff.
                if !matches!(targets, Targets::Single { meta, .. } if values.contains_key(meta)) {
                    let root = slot_key(slot);
                    if let Some(raw) = tx.get_for_update(root.clone()).await? {
                        values.insert(root, raw);
                    } else {
                        // No durable root yet. Hold the creation barrier through
                        // prewrite, including for a handoff of an empty slot.
                        tx.lock_keys([recovery::barrier(slot as u8)]).await?;
                    }
                }
                Ok(values)
            })
            .await;
        match locked {
            Ok(values) => {
                if let Err(err) = recovery::check(client, admitted).await {
                    return finish(metrics, tx, Err(err)).await;
                }
                #[cfg(feature = "fault-injection")]
                tikv_client::test_gate::pause("locked").await;
                return Ok((tx, values));
            }
            Err(e) => {
                let kind = metrics.classify(&e);
                metrics.rollback(&mut tx).await?;
                if kind.is_none() {
                    return Err(unavailable(e));
                }
                if attempt == retries {
                    metrics.lock_exhausted.fetch_add(1, Relaxed);
                    return Err(unavailable(e));
                }
                metrics.lock_retries.fetch_add(1, Relaxed);
                tokio::time::sleep(std::time::Duration::from_millis(1 << attempt.min(5))).await;
                tx = metrics.txn_begin.time(begin(client)).await?;
            }
        }
    }
    Err(Error::Unavailable)
}

// Every successful write must have a commit timestamp. In particular a
// OnePcFailure is not permission to start a second transaction.
fn confirmed<T>(outcome: tikv_client::Result<Option<T>>) -> Result<()> {
    match outcome {
        Ok(Some(_)) => Ok(()),
        _ => Err(Error::Unknown),
    }
}

async fn finish<T>(metrics: &Metrics, mut tx: Transaction, staged: Result<T>) -> Result<T> {
    match staged {
        Ok(reply) => {
            #[cfg(feature = "fault-injection")]
            tikv_client::test_gate::pause("staged").await;
            // Never resubmit an increment on a missing commit acknowledgement.
            metrics.commit(&mut tx).await?;
            Ok(reply)
        }
        Err(err) => {
            let _ = metrics.rollback(&mut tx).await;
            Err(err)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_retry_explicit_lock_failures_after_cleanup() {
        use tikv_client::Error as E;
        let key_error = |deadlock: bool| {
            let mut e = E::KeyError(Default::default());
            if let E::KeyError(k) = &mut e {
                if deadlock {
                    k.deadlock = Some(Default::default());
                } else {
                    k.conflict = Some(Default::default());
                }
            }
            e
        };
        let wrapped = |success_keys| E::PessimisticLockError {
            inner: Box::new(E::MultipleKeyErrors(vec![
                key_error(true),
                key_error(false),
            ])),
            success_keys,
        };
        assert_eq!(lock_failure(&key_error(false)), Some(LockFailure::Conflict));
        assert_eq!(lock_failure(&wrapped(vec![])), Some(LockFailure::Deadlock));
        assert_eq!(lock_failure(&wrapped(vec![b"a".to_vec()])), None);
        for errors in [
            vec![E::StringError("unknown".into()), key_error(false)],
            vec![key_error(false), E::StringError("unknown".into())],
        ] {
            assert_eq!(lock_failure(&E::ExtractedErrors(errors)), None);
        }
        let abandoned = tikv_client::ProtoLockInfo {
            lock_type: 5,
            ..Default::default()
        };
        assert_eq!(
            lock_failure(&E::ResolveLockError(vec![abandoned.clone()])),
            Some(LockFailure::Conflict)
        );
        for err in [
            E::ResolveLockError(vec![]),
            E::ResolveLockError(vec![abandoned, Default::default()]),
            E::KeyError(Default::default()),
            E::MultipleKeyErrors(vec![]),
            E::ExtractedErrors(vec![key_error(true), E::OnePcFailure]),
            E::StringError("deadlock".into()),
        ] {
            assert_eq!(lock_failure(&err), None);
        }
    }

    #[tokio::test]
    #[ignore = "requires isolated TiKV via tests/stack.py"]
    async fn handoff_waits_for_writer_and_fences_old_generation() {
        use std::time::Duration;
        let pd = std::env::var("BIFROST_TEST_PD").unwrap();
        let old = Store::tikv(vec![pd.clone()], Owner::default());
        let coordinator = Store::tikv(vec![pd.clone()], Owner::default());
        let slot = 1200;
        old.execute(Request::parse(slot, &[b"BR.SET", b"k", b"first"]).unwrap())
            .await
            .unwrap();
        let meta = stripe_key(slot, stripe(b"k"));
        let key = data_key(slot, b"k");
        let (mut tx, mut values) = lock_current(
            &old.metrics,
            old.client().await.unwrap(),
            slot,
            Some((&meta, &key)),
        )
        .await
        .unwrap();
        let mut state = State::decode(values.remove(&meta)).unwrap();
        let mut transfer = tokio::spawn(async move { coordinator.transfer(slot, 2).await });
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut transfer)
                .await
                .is_err()
        );
        state.revision += 1;
        tx.put(meta, state.encode()).await.unwrap();
        tx.put(
            data_key(slot, b"k"),
            Record {
                expires: 0,
                value: b"written".to_vec(),
            }
            .encode(),
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
        let new = transfer.await.unwrap().unwrap();
        assert_eq!(new.revision, 2);
        assert_eq!(new.owner, Owner { id: 2, epoch: 2 });
        assert_eq!(old.transfer(slot, 3).await, Err(Error::Fenced));
        assert_eq!(
            old.execute(Request::parse(slot, &[b"BR.SET", b"other", b"x"]).unwrap())
                .await,
            Err(Error::Fenced)
        );
        let get = || Request::parse(slot, &[b"BR.GET", b"k"]).unwrap();
        assert_eq!(old.execute(get()).await, Err(Error::Fenced));
        let current = Store::tikv(vec![pd.clone()], new.owner);
        assert_eq!(
            current.execute(get()).await,
            Ok(Reply::Value(Some(b"written".to_vec())))
        );
        let back = current.transfer(slot, 1).await.unwrap();
        assert_eq!(back.owner, Owner { id: 1, epoch: 3 });
        assert_eq!(old.execute(get()).await, Err(Error::Fenced));
        assert_eq!(old.status(slot).await, Ok(back));
    }

    #[tokio::test]
    #[ignore = "requires isolated TiKV via tests/stack.py"]
    async fn sparse_stripes_advance_independently_and_transfer_atomically() {
        let pd = std::env::var("BIFROST_TEST_PD").unwrap();
        let slot = 1201;
        let owner = Owner { id: 8, epoch: 3 };
        let db = Store::tikv(vec![pd.clone()], owner).with_cache(8);
        let client = db.client().await.unwrap();
        let mut tx = begin(client).await.unwrap();
        let base = State {
            owner,
            revision: 16,
        };
        tx.put(slot_key(slot), owner.encode()).await.unwrap();
        tx.put(stripe_key(slot, stripe(b"a")), base.encode())
            .await
            .unwrap();
        tx.put(
            data_key(slot, b"a"),
            Record {
                expires: 0,
                value: b"1".to_vec(),
            }
            .encode(),
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
        let get = |k: &[u8]| Request::parse(slot, &[b"BR.GET", k]).unwrap();
        let inc = |k: &[u8]| Request::parse(slot, &[b"BR.INCRBY", k, b"1"]).unwrap();
        assert_eq!(db.status(slot).await, Ok(base));
        assert_eq!(
            db.execute(get(b"a")).await,
            Ok(Reply::Value(Some(b"1".to_vec())))
        );
        assert_eq!(db.execute(get(b"c")).await, Ok(Reply::Value(None)));
        let (a, b) = tokio::join!(db.execute(inc(b"a")), db.execute(inc(b"b")));
        assert_eq!(a, Ok(Reply::Number(2)));
        assert_eq!(b, Ok(Reply::Number(1)));
        assert_eq!(
            db.execute(get(b"a")).await,
            Ok(Reply::Value(Some(b"2".to_vec())))
        );
        // Holding stripe a must not delay an already materialized stripe b.
        let (mut held, _) = lock_current(
            &db.metrics,
            client,
            slot,
            Some((&stripe_key(slot, stripe(b"a")), &data_key(slot, b"a"))),
        )
        .await
        .unwrap();
        assert_eq!(
            tokio::time::timeout(std::time::Duration::from_secs(2), db.execute(inc(b"b")))
                .await
                .unwrap(),
            Ok(Reply::Number(2))
        );
        held.rollback().await.unwrap();
        let next = db.transfer(slot, 9).await.unwrap();
        assert_eq!(next.revision, 19);
        assert_eq!(db.status(slot).await, Ok(next));
        for key in [b"a", b"b", b"c"] {
            assert_eq!(db.execute(get(key)).await, Err(Error::Fenced));
            assert_eq!(db.execute(inc(key)).await, Err(Error::Fenced));
        }
        let new = Store::tikv(vec![pd], next.owner);
        assert_eq!(new.execute(inc(b"c")).await, Ok(Reply::Number(1)));
        assert_eq!(new.status(slot).await.unwrap().revision, 20);
    }

    #[tokio::test]
    #[ignore = "requires isolated TiKV via tests/stack.py"]
    async fn blocked_increment_observes_expiration_after_lock_acquisition() {
        use std::time::Duration;
        let pd = std::env::var("BIFROST_TEST_PD").unwrap();
        let writer = Store::tikv(vec![pd.clone()], Owner::default());
        let reader = Store::tikv(vec![pd], Owner::default()).with_cache(16);
        let slot = 1240;
        let get = || Request::parse(slot, &[b"BR.GET", b"ttl"]).unwrap();
        writer
            .execute(Request::parse(slot, &[b"BR.SET", b"ttl", b"90", b"EX", b"1"]).unwrap())
            .await
            .unwrap();
        assert_eq!(
            reader.execute(get()).await,
            Ok(Reply::Value(Some(b"90".to_vec())))
        );
        let meta = stripe_key(slot, stripe(b"ttl"));
        let key = data_key(slot, b"ttl");
        let (mut held, _) = lock_current(
            &writer.metrics,
            writer.client().await.unwrap(),
            slot,
            Some((&meta, &key)),
        )
        .await
        .unwrap();
        let mut waiting =
            Box::pin(reader.execute(Request::parse(slot, &[b"BR.INCRBY", b"ttl", b"1"]).unwrap()));
        assert!(
            tokio::time::timeout(Duration::from_millis(1100), &mut waiting)
                .await
                .is_err()
        );
        held.rollback().await.unwrap();
        assert_eq!(waiting.await, Ok(Reply::Number(1)));
        for db in [&writer, &reader] {
            assert_eq!(
                db.execute(get()).await,
                Ok(Reply::Value(Some(b"1".to_vec())))
            );
        }
    }

    #[test]
    fn increments_preserve_ttl_and_individual_overflows() {
        let mut state = State::default();
        let max = i64::MAX;
        let old = Record {
            expires: 10,
            value: max.to_string().into_bytes(),
        }
        .encode();
        let result = apply(
            Operation::IncrBy(1),
            [-2, 3, 1].into_iter(),
            &mut state,
            Some(old),
            9,
        )
        .unwrap();
        assert_eq!(
            result.replies,
            [
                Err(Error::Overflow),
                Ok(Reply::Number(max - 2)),
                Err(Error::Overflow),
                Ok(Reply::Number(max - 1))
            ]
        );
        assert_eq!(state.revision, 2);
        assert_eq!(
            Record::decode(result.value.clone().unwrap())
                .unwrap()
                .expires,
            10
        );
        let expired = apply(
            Operation::IncrBy(-1),
            [2].into_iter(),
            &mut state,
            result.value,
            10,
        )
        .unwrap();
        assert_eq!(
            expired.replies,
            [Ok(Reply::Number(-1)), Ok(Reply::Number(1))]
        );
        assert_eq!(Record::decode(expired.value.unwrap()).unwrap().expires, 0);
        let bad = Record {
            expires: 0,
            value: b"1.2".to_vec(),
        }
        .encode();
        assert!(matches!(
            apply(
                Operation::IncrBy(0),
                [2].into_iter(),
                &mut state,
                Some(bad),
                11
            ),
            Err(Error::Integer)
        ));
        assert_eq!(state.revision, 4);
    }

    #[tokio::test]
    #[ignore = "requires isolated TiKV via tests/stack.py"]
    async fn queued_increments_do_not_cross_set_or_delete() {
        let pd = std::env::var("BIFROST_TEST_PD").unwrap();
        let db = Store::tikv(vec![pd], Owner::default()).with_cache(8);
        db.client().await.unwrap();
        let slot = 1202;
        let key = b"ordered";
        let inc = |delta: &[u8]| Request::parse(slot, &[b"BR.INCRBY", key, delta]).unwrap();
        let set = Request::parse(slot, &[b"BR.SET", key, b"40"]).unwrap();
        let del = Request::parse(slot, &[b"BR.DEL", key]).unwrap();
        let lane = &db.lanes[usize::from(slot ^ (u16::from(stripe(key)) << 6))];
        let head = lane.enter(&set).await;
        let max = i64::MAX;
        let (a, b, c, d, e, f, g, ()) = tokio::join!(biased;
            db.execute(inc(b"9223372036854775807")),db.execute(inc(b"1")),
            db.execute(inc(b"-1")),db.execute(set),db.execute(inc(b"2")),
            db.execute(del),db.execute(inc(b"1")),async {drop(head)});
        assert_eq!(a, Ok(Reply::Number(max)));
        assert_eq!(b, Err(Error::Overflow));
        assert_eq!(c, Ok(Reply::Number(max - 1)));
        assert_eq!(d, Ok(Reply::Ok));
        assert_eq!(e, Ok(Reply::Number(42)));
        assert_eq!(f, Ok(Reply::Number(1)));
        assert_eq!(g, Ok(Reply::Number(1)));
        assert_eq!(db.status(slot).await.unwrap().revision, 6);
        assert_eq!(db.grouped(), 2);
    }

    #[tokio::test]
    #[ignore = "requires isolated TiKV via tests/stack.py"]
    async fn read_batches_cover_full_values_and_do_not_reuse_a_pre_write_snapshot() {
        use crate::protocol::MAX_VALUE;
        let pd = std::env::var("BIFROST_TEST_PD").unwrap();
        let db = Store::tikv(vec![pd.clone()], Owner::default());
        let slot = 1203;
        let mut held = vec![];
        // Force a full read batch whose values exceed the client's default
        // decoding limit, without relying on incidental scheduler timing.
        for i in 0u8..16 {
            let value = vec![i; MAX_VALUE];
            let set = Request::parse(slot, &[b"BR.SET", &[i], &value]).unwrap();
            assert_eq!(db.execute(set).await, Ok(Reply::Ok));
            let data = data_key(slot, &[i]);
            held.push(
                db.reads
                    .register(&stripe_key(slot, stripe(&[i])), Some(&data), true),
            );
        }
        let client = db.client().await.unwrap();
        let view = db.reads.view(&held[0], client).await.unwrap();
        for i in 0u8..16 {
            let raw = &view.values[&data_key(slot, &[i])];
            assert_eq!(&raw[8..], vec![i; MAX_VALUE]);
        }
        for cache_size in [0, 16] {
            let reader = Store::tikv(vec![pd.clone()], Owner::default()).with_cache(cache_size);
            let get = || Request::parse(slot, &[b"BR.GET", &[0]]).unwrap();
            let writes = async {
                for n in 1..=40 {
                    let set = Request::parse(slot, &[b"BR.SET", &[0], &[n]]).unwrap();
                    assert_eq!(db.execute(set).await, Ok(Reply::Ok));
                    assert_eq!(reader.execute(get()).await, Ok(Reply::Value(Some(vec![n]))));
                }
            };
            let reads = async {
                for _ in 0..100 {
                    assert!(matches!(
                        reader.execute(get()).await,
                        Ok(Reply::Value(Some(_)))
                    ));
                }
            };
            tokio::join!(writes, reads);
            assert_eq!(
                db.execute(Request::parse(slot, &[b"BR.DEL", &[0]]).unwrap())
                    .await,
                Ok(Reply::Number(1))
            );
            assert_eq!(reader.execute(get()).await, Ok(Reply::Value(None)));
            db.execute(Request::parse(slot, &[b"BR.SET", &[0], b"x"]).unwrap())
                .await
                .unwrap();
        }
        // Keep the old group alive across writes and handoff.
        db.transfer(slot, 2).await.unwrap();
        assert_eq!(
            db.execute(Request::parse(slot, &[b"BR.GET", &[0]]).unwrap())
                .await,
            Err(Error::Fenced)
        );
    }

    #[test]
    fn never_acknowledge_a_missing_commit_timestamp() {
        assert_eq!(confirmed(Ok(Some(1))), Ok(()));
        assert_eq!(confirmed::<u64>(Ok(None)), Err(Error::Unknown));
        assert_eq!(
            confirmed::<u64>(Err(tikv_client::Error::OnePcFailure)),
            Err(Error::Unknown)
        );
    }

    #[test]
    fn sparse_or_reordered_batches_keep_data_separate_from_authority() {
        let meta = slot_key(7);
        let key = data_key(7, b"k");
        let data = KvPair(key.clone().into(), vec![9]);
        let mut values = by_key([data.clone()]);
        assert_eq!(values.remove(&meta), None);
        assert_eq!(values.remove(&key), Some(vec![9]));
        let mut values = by_key([data, KvPair(meta.clone().into(), vec![8])]);
        assert_eq!(values.remove(&meta), Some(vec![8]));
        assert_eq!(values.remove(&key), Some(vec![9]));
    }

    #[test]
    fn expiration_and_integer_boundaries() {
        use crate::protocol::{Expiry, SetOptions};
        let rec = || {
            Some(Record {
                value: b"123".to_vec(),
                expires: 9,
            })
        };
        let (_, new) = change(Operation::IncrBy(-1), rec().as_ref(), 8).unwrap();
        assert_eq!(
            new,
            Effect::Put(Record {
                value: b"122".to_vec(),
                expires: 9
            })
        );
        let (_, new) = change(Operation::IncrBy(5), rec().as_ref(), 9).unwrap();
        assert_eq!(
            new,
            Effect::Put(Record {
                value: b"5".to_vec(),
                expires: 0
            })
        );
        assert_eq!(
            change(Operation::Del, rec().as_ref(), 9),
            Ok((Reply::Number(0), Effect::Delete))
        );
        assert_eq!(
            change(
                Operation::Set(
                    vec![],
                    SetOptions {
                        expiry: Expiry::After(1),
                        ..Default::default()
                    }
                ),
                None,
                u64::MAX
            ),
            Err(Error::Expiration)
        );
        let (_, new) = change(
            Operation::Set(vec![], Default::default()),
            rec().as_ref(),
            8,
        )
        .unwrap();
        assert!(matches!(new, Effect::Put(Record { expires: 0, .. })));
    }
}
