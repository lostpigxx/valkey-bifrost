//! Only lane heads can join. The first request drives the transaction.
//! An admission deadline can relax the weight, never the hard concurrency cap.
use super::*;
use crate::group::Ticket;
use std::sync::{
    atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed},
    Mutex as StdMutex, Weak,
};
use std::time::{Duration, Instant};
use tokio::sync::{oneshot, Semaphore, SemaphorePermit};

// The client can decode 16 previous 1 MiB values plus metadata and framing.
// Limit new SET payloads to 64 KiB per batch.
pub const MAX_BATCH: usize = 16;
const MAX_SET: usize = 4096;
// 24 units divide evenly into 4, 6 or 8 concurrent transactions.
// Always reserve a hard slot before trying to acquire the full weight.
const UNITS: u32 = 24;
const MAX_PARALLEL: usize = 8;
const INPUT_BYTES: usize = 64 * 1024;
const WAIT_US: u64 = 2_000;
const _: () = assert!((MAX_BATCH + 1) * crate::protocol::MAX_VALUE <= RESPONSE_LIMIT);

struct Demand<'a>(&'a AtomicUsize);

impl Drop for Demand<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Relaxed);
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Plan {
    units: u32,
    cap: usize,
}

enum Decision {
    Split(u64),
    Finished(Vec<Result<Reply>>),
}

enum Outcome {
    Done(Result<Reply>),
    Single(u64),
}

struct Member {
    queued: Instant,
    meta: Vec<u8>,
    key: Vec<u8>,
    op: Operation,
    // The caller can time out while another task is committing this member.
    // Keep its lane reserved until that task also finishes.
    _ticket: Arc<Ticket>,
    send: oneshot::Sender<Outcome>,
}

struct Group {
    members: Vec<Member>,
    cap: usize,
    bytes: usize,
}

type Window = StdMutex<Option<Group>>;

struct AdmissionPermits<'a> {
    _hard: SemaphorePermit<'a>,
    _weight: Option<SemaphorePermit<'a>>,
}

pub(super) struct Pool {
    limit: usize,
    adaptive: bool,
    active: AtomicUsize,
    wait_us: AtomicU64,
    budget: Duration,
    hard: Semaphore,
    relaxed: AtomicU64,
    waiting: StdMutex<std::collections::BTreeSet<(Instant, u64)>>,
    next_id: AtomicU64,
    slots: Semaphore,
    tail: StdMutex<Weak<Window>>,
    batches: AtomicU64,
    keys: AtomicU64,
    splits: AtomicU64,
    isolated: AtomicU64,
    #[cfg(test)]
    lose_ack: std::sync::atomic::AtomicBool,
}

// A cancelled leader must immediately disappear from the queue gauge.
struct Waiting<'a>(&'a Pool, (Instant, u64));

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.waiting.lock().unwrap().remove(&self.1);
    }
}

impl Pool {
    pub(super) fn queue_stats(&self) -> (u64, u64, u64) {
        let q = self.waiting.lock().unwrap();
        let age = q
            .first()
            .map_or(0, |(start, _)| start.elapsed().as_micros() as u64);
        (q.len() as u64, age, self.relaxed.load(Relaxed))
    }

    pub(super) fn new(limit: usize) -> Self {
        Self {
            limit,
            adaptive: true,
            active: 0.into(),
            wait_us: 0.into(),
            budget: Duration::from_millis(1),
            hard: Semaphore::new(MAX_PARALLEL),
            relaxed: 0.into(),
            waiting: StdMutex::default(),
            next_id: 0.into(),
            slots: Semaphore::new(UNITS as usize),
            tail: StdMutex::default(),
            batches: 0.into(),
            keys: 0.into(),
            splits: 0.into(),
            isolated: 0.into(),
            #[cfg(test)]
            lose_ack: false.into(),
        }
    }

    // Count eligible lane heads including followers. Sampling is advisory:
    // neither cancellation nor a stale observation can exceed the hard caps.
    fn enter(&self) -> (Demand<'_>, Plan) {
        let active = self.active.fetch_add(1, Relaxed) + 1;
        let guard = Demand(&self.active);
        let plan =
            if !self.adaptive || active <= MAX_PARALLEL || self.wait_us.load(Relaxed) >= WAIT_US {
                Plan {
                    units: UNITS / MAX_PARALLEL as u32,
                    cap: self.limit,
                }
            } else {
                let parallel = match active.div_ceil(self.limit) {
                    0..=4 => 4,
                    5..=6 => 6,
                    _ => 8,
                };
                // Leave room for multiple windows; never wait for a target fill.
                Plan {
                    units: UNITS / parallel,
                    cap: self.limit.min(active.div_ceil(2)),
                }
            };
        (guard, plan)
    }

    fn try_admit(&self, units: u32) -> Option<AdmissionPermits<'_>> {
        let hard = self.hard.try_acquire().ok()?;
        let weight = self.slots.try_acquire_many(units).ok()?;
        Some(AdmissionPermits {
            _hard: hard,
            _weight: Some(weight),
        })
    }

    async fn admit(&self, units: u32, start: Instant) -> AdmissionPermits<'_> {
        // Keep FIFO order at the hard limit, including after budget expiry.
        // Only the weighted wait is cancellable. No transaction exists yet.
        let id = (start, self.next_id.fetch_add(1, Relaxed));
        self.waiting.lock().unwrap().insert(id);
        let _waiting = Waiting(self, id);
        let hard = self.hard.acquire().await.unwrap();
        let acquire = self.slots.acquire_many(units);
        // A backlog of more than two full groups benefits from coalescing.
        // The 8-way plan already has the smallest weight. Avoid setting
        // timers for either case, especially during sustained write pressure.
        let can_relax = self.adaptive
            && !self.budget.is_zero()
            && units > UNITS / MAX_PARALLEL as u32
            && self.active.load(Relaxed) <= 2 * self.limit;
        let weight = if can_relax {
            match tokio::time::timeout_at((start + self.budget).into(), acquire).await {
                Ok(permit) => Some(permit.unwrap()),
                Err(_) => {
                    self.relaxed.fetch_add(1, Relaxed);
                    None
                }
            }
        } else {
            Some(acquire.await.unwrap())
        };
        AdmissionPermits {
            _hard: hard,
            _weight: weight,
        }
    }

    fn observe_wait(&self, us: u64) {
        // EWMA over queued leaders only. A slow queue restores full
        // parallelism. A single outlier must not dominate forever.
        let sample = us.min(16 * WAIT_US);
        let previous = self.wait_us.load(Relaxed);
        self.wait_us.store((previous * 7 + sample) / 8, Relaxed);
    }

    // None means a previous leader now owns this member. Only a leader
    // holds a strong reference to its window while waiting for a permit.
    fn register(&self, member: Member, cap: usize) -> Option<Arc<Window>> {
        let bytes = member.meta.len()
            + member.key.len()
            + match &member.op {
                Operation::Set(value, _) => value.len(),
                _ => std::mem::size_of::<i64>(),
            };
        debug_assert!(bytes <= INPUT_BYTES);
        let mut tail = self.tail.lock().unwrap();
        if let Some(window) = tail.upgrade() {
            if let Some(group) = window.lock().unwrap().as_mut() {
                if group.members.len() < group.cap && group.bytes + bytes <= INPUT_BYTES {
                    group.bytes += bytes;
                    group.members.push(member);
                    return None;
                }
            }
        }
        let window = Arc::new(StdMutex::new(Some(Group {
            members: vec![member],
            cap,
            bytes,
        })));
        *tail = Arc::downgrade(&window);
        Some(window)
    }
}

impl Store {
    pub(crate) fn with_write_batch(mut self, limit: usize) -> Self {
        assert!((1..=MAX_BATCH).contains(&limit));
        self.cross = Pool::new(limit);
        self
    }

    pub(crate) fn with_adaptive_writes(mut self, enabled: bool) -> Self {
        self.cross.adaptive = enabled;
        self
    }

    pub(crate) fn with_write_wait(mut self, budget: Duration) -> Self {
        self.cross.budget = budget;
        self
    }

    pub fn cross_stats(&self) -> (u64, u64, u64, u64) {
        let pool = &self.cross;
        (
            pool.batches.load(Relaxed),
            pool.keys.load(Relaxed),
            pool.splits.load(Relaxed),
            pool.isolated.load(Relaxed),
        )
    }

    pub(super) async fn dispatch(
        &self,
        req: Request,
        meta: Vec<u8>,
        key: Vec<u8>,
        batch: &Batch,
    ) -> Result<Vec<Result<Reply>>> {
        let pool = &self.cross;
        let eligible = match &req.op {
            Operation::IncrBy(_) => batch.deltas().next().is_none(),
            Operation::Set(v, options) => *options == Default::default() && v.len() <= MAX_SET,
            _ => false,
        };
        if !eligible || pool.limit == 1 {
            return self.write(req, meta, key, batch, None).await;
        }
        // No backlog: spend a permit on a normal single-key transaction.
        let (_demand, plan) = pool.enter();
        if let Some(_permit) = pool.try_admit(plan.units) {
            return self.write(req, meta, key, batch, None).await;
        }

        let (send, recv) = oneshot::channel();
        let member = Member {
            queued: Instant::now(),
            meta: meta.clone(),
            key: key.clone(),
            op: req.op.clone(),
            _ticket: batch.ticket.clone(),
            send,
        };
        if let Some(window) = pool.register(member, plan.cap) {
            let start = Instant::now();
            let _permit = pool.admit(plan.units, start).await;
            let mut group = window.lock().unwrap().take().unwrap().members;
            let sealed = Instant::now();
            for member in &group {
                self.metrics
                    .cross_member_wait
                    .record(sealed - member.queued);
            }
            let elapsed = sealed - start;
            self.metrics.cross_wait.record(elapsed);
            pool.observe_wait(elapsed.as_micros() as u64);
            group.retain(|m| !m.send.is_closed());
            if group.len() == 1 {
                return self.write(req, meta, key, batch, None).await;
            }
            let result = self.commit_group(&group).await;
            match result {
                Ok(Decision::Finished(replies)) => {
                    debug_assert_eq!(group.len(), replies.len());
                    for (m, reply) in group.into_iter().zip(replies) {
                        let _ = m.send.send(Outcome::Done(reply));
                    }
                }
                Ok(Decision::Split(admitted)) => {
                    #[cfg(feature = "fault-injection")]
                    tikv_client::test_gate::pause("cross_split").await;
                    pool.splits.fetch_add(1, Relaxed);
                    for m in group {
                        let _ = m.send.send(Outcome::Single(admitted));
                    }
                }
                Err(e) => {
                    for m in group {
                        let _ = m.send.send(Outcome::Done(Err(e)));
                    }
                }
            }
        }

        // If the leader is cancelled, it may already have submitted commit.
        // A closed channel is never permission to run a second transaction.
        match recv.await.map_err(|_| Error::Unknown)? {
            Outcome::Done(answer) => answer.map(|reply| vec![Ok(reply)]),
            Outcome::Single(admitted) => self.write(req, meta, key, batch, Some(admitted)).await,
        }
    }

    // Split is only possible before staging, with no transaction left active.
    async fn commit_group(&self, group: &[Member]) -> Result<Decision> {
        let mut keys: Vec<_> = group
            .iter()
            .flat_map(|m| [m.meta.clone(), m.key.clone(), stamp::key(&m.key)])
            .collect();
        keys.sort_unstable();
        keys.dedup();
        let client = self.offline_client().await?;
        if keys.len() != 3 * group.len() {
            // No group transaction to borrow a timestamp from.
            return Ok(Decision::Split(recovery::current(client).await?));
        }
        let metrics = &self.metrics;
        let (mut tx, admitted) = begin_admitted(metrics, client, None).await?;
        #[cfg(feature = "fault-injection")]
        tikv_client::test_gate::pause("cross_admitted").await;
        let mut current = match metrics.txn_lock.time(tx.batch_get_for_update(keys)).await {
            Ok(pairs) => by_key(pairs),
            Err(e) => {
                let kind = metrics.classify(&e);
                metrics.rollback(&mut tx).await?;
                return if kind.is_some() {
                    metrics.cross_lock_splits.fetch_add(1, Relaxed);
                    Ok(Decision::Split(admitted))
                } else {
                    Err(unavailable(e))
                };
            }
        };
        if let Err(err) = recovery::check(client, admitted).await {
            return finish(metrics, tx, Err(err)).await;
        }
        // Only the single-key path can safely initialize an absent stripe
        // while holding the fallback root. Split before buffering writes.
        // Replacing a Hash also requires its header lock. Split before staging.
        if group.iter().any(|m| {
            !current.contains_key(&m.meta)
                || object::is_collection(current.get(&m.key).map(Vec::as_slice))
        }) {
            metrics.rollback(&mut tx).await?;
            metrics.cross_cold_splits.fetch_add(1, Relaxed);
            return Ok(Decision::Split(admitted));
        }
        let now = match metrics.txn_clock.time(client.current_timestamp()).await {
            Ok(ts) => ts.physical as u64,
            Err(e) => return finish(metrics, tx, Err(unavailable(e))).await,
        };
        let mut mutations = Vec::with_capacity(group.len() * 3);
        let mut replies = Vec::with_capacity(group.len());
        for m in group {
            // All stripes and data keys are distinct and already locked.
            // Leave failed members locked but unmodified through commit.
            let reply = self
                .prepare(m, &mut current, now)
                .map(|(state, value, reply)| {
                    mutations.push(Mutation::Put(m.meta.clone().into(), state.encode()));
                    mutations.push(Mutation::Put(m.key.clone().into(), value));
                    mutations.push(stamp::put(&m.key, state));
                    reply
                });
            replies.push(reply);
        }
        let valid = mutations.len() / 3;
        self.cross
            .isolated
            .fetch_add((group.len() - valid) as u64, Relaxed);
        if valid == 0 {
            metrics.rollback(&mut tx).await?;
            return Ok(Decision::Finished(replies));
        }
        // A commit error applies to all candidate writes. Already rejected
        // commands have no mutations and retain their individual errors.
        let staged = metrics.stage(&mut tx, mutations);
        let status = finish(metrics, tx, staged).await;
        #[cfg(test)]
        let status = if self.cross.lose_ack.swap(false, Relaxed) {
            status.unwrap();
            Err(Error::Unknown)
        } else {
            status
        };
        match status {
            Ok(()) => {
                self.cross.batches.fetch_add(1, Relaxed);
                self.cross.keys.fetch_add(valid as u64, Relaxed);
            }
            Err(e) => {
                for reply in &mut replies {
                    if reply.is_ok() {
                        *reply = Err(e);
                    }
                }
            }
        }
        Ok(Decision::Finished(replies))
    }

    fn prepare(
        &self,
        member: &Member,
        current: &mut Map,
        now: u64,
    ) -> Result<(State, Vec<u8>, Reply)> {
        let raw = current.remove(&member.meta).ok_or(Error::Unavailable)?;
        let mut state = State::decode(Some(raw))?;
        stamp::revision(current.get(&stamp::key(&member.key)), state)?;
        state.check(self.owner)?;
        let old = current
            .remove(&member.key)
            .map(Record::decode)
            .transpose()?;
        let (reply, next) = change(member.op.clone(), old.as_ref(), now)?;
        state.revision = state.revision.checked_add(1).ok_or(Error::Overflow)?;
        let Effect::Put(r) = next else {
            return Err(Error::Arguments);
        };
        Ok((state, r.encode(), reply))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(slot: u16, op: Operation) -> Request {
        Request {
            slot,
            key: b"n".to_vec(),
            op,
        }
    }

    fn inc(slot: u16) -> Request {
        request(slot, Operation::IncrBy(1))
    }

    fn set(slot: u16, value: &[u8]) -> Request {
        request(slot, Operation::Set(value.to_vec(), Default::default()))
    }

    fn store() -> Store {
        Store::tikv(
            vec![std::env::var("BIFROST_TEST_PD").unwrap()],
            Owner::default(),
        )
        .with_cache(32)
    }

    #[tokio::test]
    async fn expired_weights_never_exceed_the_hard_limit() {
        let pool = Pool::new(MAX_BATCH);
        let mut active = Vec::new();
        for _ in 0..4 {
            active.push(pool.try_admit(6).unwrap());
        }
        let expired = Instant::now() - Duration::from_secs(1);
        for _ in 4..MAX_PARALLEL {
            assert!(pool.try_admit(6).is_none());
            active.push(pool.admit(6, expired).await);
        }
        assert_eq!(pool.relaxed.load(Relaxed), 4);
        assert!(
            tokio::time::timeout(Duration::from_millis(5), pool.admit(6, expired))
                .await
                .is_err()
        );
        assert!(pool.try_admit(3).is_none());
        drop(active);
        assert_eq!(pool.hard.available_permits(), MAX_PARALLEL);
        assert_eq!(pool.slots.available_permits(), UNITS as usize);
    }

    #[tokio::test]
    async fn cancellation_returns_reservations_and_disabled_budget_never_bypasses() {
        for adaptive in [true, false] {
            let mut pool = Pool::new(MAX_BATCH);
            pool.adaptive = adaptive;
            if adaptive {
                pool.budget = Duration::ZERO;
            }
            let held = pool.slots.acquire_many(UNITS).await.unwrap();
            assert!(
                tokio::time::timeout(Duration::from_millis(5), pool.admit(6, Instant::now()))
                    .await
                    .is_err()
            );
            assert_eq!(pool.hard.available_permits(), MAX_PARALLEL);
            assert_eq!(pool.queue_stats(), (0, 0, 0));
            drop(held);
            assert!(pool.try_admit(3).is_some());
        }
    }

    #[tokio::test]
    async fn saturated_pool_keeps_weights_and_reports_wait_until_cancelled() {
        let pool = Pool::new(MAX_BATCH);
        let held = pool.slots.acquire_many(UNITS).await.unwrap();
        let heads: Vec<_> = (0..=2 * MAX_BATCH).map(|_| pool.enter()).collect();
        let expired = Instant::now() - Duration::from_millis(10);
        let mut pending = Box::pin(pool.admit(6, expired));
        assert!(tokio::time::timeout(Duration::from_millis(5), &mut pending)
            .await
            .is_err());
        let (waiting, age, relaxed) = pool.queue_stats();
        assert_eq!((waiting, relaxed), (1, 0));
        assert!(age >= 10000);
        drop(pending);
        drop(heads);
        assert_eq!(pool.queue_stats(), (0, 0, 0));
        assert!(
            tokio::time::timeout(Duration::from_millis(5), pool.admit(3, expired))
                .await
                .is_err()
        );
        drop(held);
        assert_eq!(pool.hard.available_permits(), MAX_PARALLEL);
    }

    #[test]
    fn pressure_and_queue_delay_only_change_admission() {
        let mut pool = Pool::new(MAX_BATCH);
        let mut heads = Vec::new();
        for n in 1..=100 {
            let (guard, plan) = pool.enter();
            heads.push(guard);
            match n {
                1..=8 | 97..=100 => assert_eq!(plan.units, 3),
                9..=64 => assert_eq!(plan.units, 6),
                _ => assert_eq!(plan.units, 4),
            }
            if n == 9 {
                assert_eq!(plan.cap, 5);
            }
            assert!(plan.cap <= MAX_BATCH);
        }
        heads.truncate(31);
        pool.observe_wait(8 * WAIT_US);
        assert_eq!(pool.enter().1.units, 3);
        pool.observe_wait(0);
        assert_eq!(pool.enter().1.units, 6);
        drop(heads);
        assert_eq!(pool.active.load(Relaxed), 0);

        pool.adaptive = false;
        let fixed: Vec<_> = (0..32).map(|_| pool.enter()).collect();
        assert!(fixed
            .iter()
            .all(|(_, p)| p.units == 3 && p.cap == MAX_BATCH));
    }

    #[tokio::test]
    async fn new_window_on_input_byte_limit_even_when_member_count_fits() {
        let pool = Pool::new(MAX_BATCH);
        let mut leaders = vec![];
        for slot in 0..8 {
            let req = set(slot, &vec![1; MAX_SET]);
            let lane = Arc::new(Lane::default());
            let Admission::Lead(batch) = lane.enter(&req).await else {
                panic!()
            };
            let member = Member {
                queued: Instant::now(),
                meta: stripe_key(slot, 0),
                key: data_key(slot, &vec![0; crate::protocol::MAX_KEY]),
                op: req.op,
                _ticket: batch.ticket,
                send: oneshot::channel().0,
            };
            if let Some(window) = pool.register(member, MAX_BATCH) {
                leaders.push(window);
            }
        }
        assert_eq!(leaders.len(), 2);
        let window = leaders[0].lock().unwrap();
        let group = window.as_ref().unwrap();
        assert_eq!(group.members.len(), 7);
        assert!(group.bytes <= INPUT_BYTES);
    }

    #[tokio::test]
    #[ignore = "requires isolated TiKV via tests/stack.py"]
    async fn largest_window_reads_all_old_values_before_overwriting() {
        let db = store();
        let slots = 1300..1300 + MAX_BATCH as u16;
        let old = vec![b'x'; crate::protocol::MAX_VALUE];
        for slot in slots.clone() {
            assert_eq!(db.execute(set(slot, &old)).await, Ok(Reply::Ok));
        }
        // Prevent early sealing. Only the small replacement values are
        // eligible for grouping. The locked read still returns all 16 MiB.
        let held = db.cross.slots.acquire_many(UNITS).await.unwrap();
        let mut writes = Vec::new();
        for slot in slots.clone() {
            let mut task = Box::pin(db.execute(set(slot, b"new")));
            tokio::select! {
                biased;
                _ = &mut task => panic!("early execution"),
                _ = std::future::ready(()) => {}
            }
            writes.push(task);
        }
        drop(held);
        for task in writes {
            assert_eq!(task.await, Ok(Reply::Ok));
        }
        assert_eq!(db.cross_stats(), (1, MAX_BATCH as u64, 0, 0));
        for slot in slots {
            assert_eq!(
                db.execute(request(slot, Operation::Get)).await,
                Ok(Reply::Value(Some(b"new".to_vec())))
            );
        }
    }

    #[tokio::test]
    async fn cancelled_member_cannot_release_selected_lane_early() {
        let lane = Arc::new(Lane::default());
        let req = inc(1);
        let Admission::Lead(batch) = lane.enter(&req).await else {
            panic!()
        };
        let lease = batch.ticket.clone();
        drop(batch);
        let mut next = std::pin::pin!(lane.enter(&req));
        tokio::select! {
            biased;
            _ = &mut next => panic!("lane released during commit"),
            _ = std::future::ready(()) => {}
        }
        drop(lease);
        assert!(matches!(next.await, Admission::Lead(_)));
    }

    #[tokio::test]
    #[ignore = "requires isolated TiKV via tests/stack.py"]
    async fn cross_commit_preserves_lane_order_ttl_cache_and_versions() {
        let db = store();
        let (a, b) = (1210, 1211);
        db.execute(request(
            a,
            Operation::Set(
                b"6".to_vec(),
                crate::protocol::SetOptions {
                    expiry: crate::protocol::Expiry::After(60_000),
                    ..Default::default()
                },
            ),
        ))
        .await
        .unwrap();
        db.execute(set(b, b"before")).await.unwrap();
        for slot in [a, b] {
            db.execute(request(slot, Operation::Get)).await.unwrap();
        }
        // Force both lane heads into one window before the first lock request.
        let held = db.cross.slots.acquire_many(UNITS).await.unwrap();
        let (first, second, third, ()) = tokio::join!(biased;
            db.execute(inc(a)), db.execute(set(b,b"after")), db.execute(inc(a)),
            async {drop(held)});
        assert_eq!(first, Ok(Reply::Number(7)));
        assert_eq!(second, Ok(Reply::Ok));
        assert_eq!(third, Ok(Reply::Number(8)));
        assert_eq!(db.cross_stats(), (1, 2, 0, 0));
        assert_eq!(db.status(a).await.unwrap().revision, 3);
        assert_eq!(db.status(b).await.unwrap().revision, 2);
        for (slot, val) in [(a, b"8".as_slice()), (b, b"after")] {
            assert_eq!(
                db.execute(request(slot, Operation::Get)).await,
                Ok(Reply::Value(Some(val.to_vec())))
            );
        }
        let client = db.client().await.unwrap();
        let ts = client.current_timestamp().await.unwrap();
        let mut snap = client.snapshot(ts, TransactionOptions::new_optimistic().read_only());
        assert_ne!(
            Record::decode(snap.get(data_key(a, b"n")).await.unwrap().unwrap())
                .unwrap()
                .expires,
            0
        );
    }

    #[tokio::test]
    #[ignore = "requires isolated TiKV via tests/stack.py"]
    async fn leader_cancellation_cannot_cause_a_second_submission() {
        let db = store();
        let (a, b) = (1212, 1213);
        db.execute(set(a, b"0")).await.unwrap();
        db.execute(set(b, b"0")).await.unwrap();
        let held = db.cross.slots.acquire_many(UNITS).await.unwrap();
        let mut lead = Box::pin(db.execute(inc(a)));
        let mut other = Box::pin(db.execute(inc(b)));
        tokio::select! {
            biased;
            _ = &mut lead => panic!(),
            _ = &mut other => panic!(),
            _ = std::future::ready(()) => {}
        }
        drop(lead);
        drop(held);
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), other)
                .await
                .unwrap(),
            Err(Error::Unknown)
        );
        for slot in [a, b] {
            assert_eq!(db.execute(inc(slot)).await, Ok(Reply::Number(1)));
        }
    }

    #[tokio::test]
    #[ignore = "requires isolated TiKV via tests/stack.py"]
    async fn cold_stripe_and_invalid_values_do_not_poison_neighbors() {
        let db = store();
        let (a, b, c) = (1214, 1215, 1216);
        db.execute(set(a, b"0")).await.unwrap();
        db.execute(set(b, b"bad")).await.unwrap();
        let held = db.cross.slots.acquire_many(UNITS).await.unwrap();
        let (ok, bad, cold, ()) = tokio::join!(biased;
            db.execute(inc(a)),db.execute(inc(b)),db.execute(inc(c)),async {drop(held)});
        assert_eq!(ok, Ok(Reply::Number(1)));
        assert_eq!(bad, Err(Error::Integer));
        assert_eq!(cold, Ok(Reply::Number(1)));
        assert_eq!(db.status(a).await.unwrap().revision, 2);
        assert_eq!(db.status(b).await.unwrap().revision, 1);
        assert_eq!(db.status(c).await.unwrap().revision, 1);
        assert_eq!(db.cross_stats(), (0, 0, 1, 0));
    }

    #[tokio::test]
    #[ignore = "requires isolated TiKV via tests/stack.py"]
    async fn isolate_bad_number_overflow_and_revoked_writer_without_bumping_versions() {
        let db = store();
        let (bad, full, revoked, good) = (1217, 1218, 1219, 1220);
        for (slot, value) in [
            (bad, b"x".as_slice()),
            (full, b"9223372036854775807"),
            (revoked, b"4"),
            (good, b"8"),
        ] {
            db.execute(set(slot, value)).await.unwrap();
        }
        db.transfer(revoked, 2).await.unwrap();
        let held = db.cross.slots.acquire_many(UNITS).await.unwrap();
        let (a, b, c, d, ()) = tokio::join!(biased;
            db.execute(inc(bad)),db.execute(inc(full)),db.execute(inc(revoked)),
            db.execute(inc(good)),async {drop(held)});
        assert_eq!(a, Err(Error::Integer));
        assert_eq!(b, Err(Error::Overflow));
        assert_eq!(c, Err(Error::Fenced));
        assert_eq!(d, Ok(Reply::Number(9)));
        assert_eq!(db.cross_stats(), (1, 1, 0, 3));
        for slot in [bad, full, revoked] {
            assert_eq!(db.status(slot).await.unwrap().revision, 1);
        }
        assert_eq!(db.status(good).await.unwrap().revision, 2);
        let held = db.cross.slots.acquire_many(UNITS).await.unwrap();
        let (a, b, ()) =
            tokio::join!(biased; db.execute(inc(bad)),db.execute(inc(full)),async {drop(held)});
        assert_eq!(a, Err(Error::Integer));
        assert_eq!(b, Err(Error::Overflow));
        assert_eq!(db.cross_stats(), (1, 1, 0, 5));
        assert_eq!(
            db.execute(request(bad, Operation::Get)).await,
            Ok(Reply::Value(Some(b"x".to_vec())))
        );
    }

    #[tokio::test]
    #[ignore = "requires isolated TiKV via tests/stack.py"]
    async fn hidden_commit_ack_never_authorizes_replay() {
        let db = store();
        let (a, b, bad) = (1221, 1222, 1223);
        db.execute(set(a, b"0")).await.unwrap();
        db.execute(set(b, b"0")).await.unwrap();
        db.execute(set(bad, b"x")).await.unwrap();
        let held = db.cross.slots.acquire_many(UNITS).await.unwrap();
        db.cross.lose_ack.store(true, Relaxed);
        let (first, second, invalid, ()) = tokio::join!(biased;
            db.execute(inc(a)),db.execute(inc(b)),db.execute(inc(bad)),async {drop(held)});
        assert_eq!(first, Err(Error::Unknown));
        assert_eq!(second, Err(Error::Unknown));
        assert_eq!(invalid, Err(Error::Integer));
        assert_eq!(db.cross_stats(), (0, 0, 0, 1));
        for slot in [a, b] {
            assert_eq!(
                db.execute(request(slot, Operation::Get)).await,
                Ok(Reply::Value(Some(b"1".to_vec())))
            );
            assert_eq!(db.status(slot).await.unwrap().revision, 2);
        }
    }

    #[tokio::test]
    #[ignore = "requires isolated TiKV via tests/stack.py"]
    async fn batch_limits_and_cancelled_waiters() {
        let db = store().with_write_batch(2);
        let (a, b, c) = (1224, 1225, 1226);
        for slot in [a, b, c] {
            db.execute(set(slot, b"0")).await.unwrap();
        }
        let held = db.cross.slots.acquire_many(UNITS).await.unwrap();
        let (a1, b1, c1, ()) = tokio::join!(biased;
            db.execute(inc(a)),db.execute(inc(b)),db.execute(inc(c)),async{drop(held)});
        for reply in [a1, b1, c1] {
            assert_eq!(reply, Ok(Reply::Number(1)));
        }
        assert_eq!(db.cross_stats(), (1, 2, 0, 0));
        let held = db.cross.slots.acquire_many(UNITS).await.unwrap();
        let mut lead = Box::pin(db.execute(inc(a)));
        let mut follower = Box::pin(db.execute(inc(b)));
        tokio::select! {
            biased;
            _=&mut lead=>panic!(),
            _=&mut follower=>panic!(),
            _=std::future::ready(())=>{}
        }
        drop(follower);
        drop(held);
        assert_eq!(lead.await, Ok(Reply::Number(2)));
        assert_eq!(db.cross.active.load(Relaxed), 0);
        assert_eq!(db.cross.slots.available_permits(), UNITS as usize);
        assert_eq!(db.execute(inc(b)).await, Ok(Reply::Number(2)));
        assert_eq!(db.cross_stats(), (1, 2, 0, 0));
        let off = store().with_write_batch(1);
        let _held = off.cross.slots.acquire_many(UNITS).await.unwrap();
        let result = tokio::time::timeout(Duration::from_secs(3), off.execute(inc(c)))
            .await
            .unwrap();
        assert_eq!(result, Ok(Reply::Number(2)));
        assert_eq!(off.cross_stats(), (0, 0, 0, 0));
    }

    #[cfg(feature = "fault-injection")]
    #[tokio::test]
    #[ignore = "requires a private empty cluster and cross_admitted or cross_split gate"]
    async fn restore_after_group_admission() {
        let db = store();
        let dir = std::path::PathBuf::from(std::env::var_os("BIFROST_TEST_DIR").unwrap());
        let held = db.cross.slots.acquire_many(UNITS).await.unwrap();
        let (first, second, ()) = tokio::join!(biased;
        db.execute(inc(3101)), db.execute(set(3102,b"old")),
        async {
            drop(held);
            tokio::time::timeout(Duration::from_secs(15), async {
                while !dir.join("reached").exists() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }).await.unwrap();
            db.restore(Archive::default()).await.unwrap();
            std::fs::write(dir.join("resume"), []).unwrap();
        });
        assert_eq!((first, second), (Err(Error::Corrupt), Err(Error::Corrupt)));
        assert_eq!(db.export().await.unwrap().count(), 0);
        let splits = u64::from(tikv_client::test_gate::selected("cross_split"));
        assert_eq!(db.cross_stats(), (0, 0, splits, 0));
    }
}
