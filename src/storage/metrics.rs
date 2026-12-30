//! Per-store write diagnostics. These counters never decide whether to retry,
//! authorize, or acknowledge a transaction. Timers count completed calls,
//! including errors. A cancelled future supplies no elapsed sample.
use super::*;
use std::ffi::{CStr, CString};
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};
use tikv_client::transaction::CommitStats;

// Exclusive storage, cumulative export. Only INFO scans the buckets.
const UPPER_US: [u64; 30] = [
    1, 4, 16, 64, 125, 250, 500, 750, 1000, 1500, 2000, 3000, 4000, 5000, 6000, 8000, 10000, 12000,
    15000, 20000, 25000, 30000, 40000, 50000, 75000, 100000, 250000, 500000, 1000000, 5000000,
];

#[derive(Default)]
pub(super) struct Phase {
    buckets: [AtomicU64; UPPER_US.len() + 1],
    overflow_max: AtomicU64,
    calls: AtomicU64,
    ns: AtomicU64,
}

impl Phase {
    pub(super) fn record(&self, elapsed: Duration) {
        let us = elapsed.as_nanos().div_ceil(1000) as u64;
        let index = UPPER_US.partition_point(|limit| *limit < us);
        if index == UPPER_US.len() {
            self.overflow_max.fetch_max(us, Relaxed);
        }
        self.buckets[index].fetch_add(1, Relaxed);
        self.ns.fetch_add(elapsed.as_nanos() as u64, Relaxed);
        self.calls.fetch_add(1, Relaxed);
    }

    fn histogram(&self, prefix: &str, emit: &mut impl FnMut(&CStr, u64)) {
        let mut total = 0;
        let cumulative = self.buckets.each_ref().map(|n| {
            total += n.load(Relaxed);
            total
        });
        let rank = total - total / 100;
        let mut p99 = 0;
        for (i, count) in cumulative.into_iter().enumerate() {
            let bound = UPPER_US.get(i);
            let name = match bound {
                Some(us) => format!("{prefix}_le_{us}us"),
                None => format!("{prefix}_le_inf"),
            };
            emit(&CString::new(name).unwrap(), count);
            if rank > 0 && count >= rank && p99 == 0 {
                p99 = bound
                    .copied()
                    .unwrap_or_else(|| self.overflow_max.load(Relaxed));
            }
        }
        emit(&CString::new(format!("{prefix}_p99_us")).unwrap(), p99);
    }

    pub(super) async fn time<F: Future>(&self, f: F) -> F::Output {
        let start = Instant::now();
        let output = f.await;
        self.record(start.elapsed());
        output
    }
}

#[derive(Default)]
pub(super) struct Metrics {
    #[cfg(feature = "bench-metrics")]
    pub execute_read: Phase,
    #[cfg(feature = "bench-metrics")]
    pub execute_write: Phase,
    pub lane_wait: Phase,
    pub cross_wait: Phase,
    pub lane_member_wait: Phase,
    pub cross_member_wait: Phase,
    pub txn_begin: Phase,
    pub txn_lock: Phase,
    pub txn_clock: Phase,
    txn_stage: Phase,
    txn_commit: Phase,
    txn_prewrite: Phase,
    txn_primary: Phase,
    txn_rollback: Phase,
    prewrite_responses: AtomicU64,
    commit_1pc: AtomicU64,
    commit_2pc: AtomicU64,
    commit_unconfirmed: AtomicU64,
    rollback_failed: AtomicU64,
    reused_locks: AtomicU64,
    lock_deadlocks: AtomicU64,
    lock_conflicts: AtomicU64,
    pub lock_retries: AtomicU64,
    pub lock_exhausted: AtomicU64,
    pub cross_lock_splits: AtomicU64,
    pub cross_cold_splits: AtomicU64,
}

impl Metrics {
    pub(super) fn classify(&self, e: &tikv_client::Error) -> Option<LockFailure> {
        let kind = lock_failure(e)?;
        match kind {
            LockFailure::Conflict => &self.lock_conflicts,
            LockFailure::Deadlock => &self.lock_deadlocks,
        }
        .fetch_add(1, Relaxed);
        Some(kind)
    }

    pub(super) fn stage(&self, tx: &mut Transaction, changes: Vec<Mutation>) -> Result<()> {
        let count = changes.len();
        let start = Instant::now();
        let result = tx.batch_mutate_locked(changes);
        self.txn_stage.record(start.elapsed());
        result.map_err(unavailable)?;
        self.reused_locks.fetch_add(count as u64, Relaxed);
        Ok(())
    }

    pub(super) async fn rollback(&self, tx: &mut Transaction) -> Result<()> {
        self.txn_rollback.time(tx.rollback()).await.map_err(|e| {
            self.rollback_failed.fetch_add(1, Relaxed);
            unavailable(e)
        })
    }

    pub(super) async fn commit(&self, tx: &mut Transaction) -> Result<()> {
        let mut stats = CommitStats::default();
        let result = confirmed(self.txn_commit.time(tx.commit_with_stats(&mut stats)).await);
        if let Some(elapsed) = stats.prewrite {
            self.txn_prewrite.record(elapsed);
            self.prewrite_responses
                .fetch_add(stats.prewrite_responses as u64, Relaxed);
        }
        if let Some(elapsed) = stats.primary {
            self.txn_primary.record(elapsed);
        }
        // Bifrost never enables async commit. Count only confirmed protocols.
        let counter = if result.is_err() {
            &self.commit_unconfirmed
        } else if stats.one_pc {
            &self.commit_1pc
        } else {
            &self.commit_2pc
        };
        counter.fetch_add(1, Relaxed);
        result
    }
}

impl Store {
    /// Sample only between trials, after draining all client connections.
    #[cfg(feature = "bench-metrics")]
    pub fn benchmark_info(&self) -> String {
        use std::fmt::Write;
        let mut out = String::new();
        self.write_metrics(|name, value| {
            write!(out, "bifrost_{}:{value}\r\n", name.to_string_lossy()).unwrap();
        });
        out
    }

    pub(crate) fn write_metrics(&self, mut emit: impl FnMut(&CStr, u64)) {
        let m = &self.metrics;
        macro_rules! name {
            ($field:ident, $suffix:literal) => {
                CStr::from_bytes_with_nul(concat!(stringify!($field), $suffix, "\0").as_bytes())
                    .unwrap()
            };
        }
        macro_rules! phases {
            ($($field:ident),*) => {$(
                emit(name!($field, "_calls"), m.$field.calls.load(Relaxed));
                emit(name!($field, "_ns"), m.$field.ns.load(Relaxed));
                m.$field.histogram(stringify!($field), &mut emit);
            )*};
        }
        macro_rules! counters {
            ($($field:ident),*) => {$(
                emit(name!($field, ""), m.$field.load(Relaxed));
            )*};
        }
        let (checks, resolutions, points) = self.reads.locks.counts();
        #[cfg(all(feature = "bench-metrics", feature = "fault-injection"))]
        emit(c"sdk_timestamp_requests", tikv_client::timestamp_requests());
        emit(c"read_lock_checks", checks);
        emit(c"read_lock_resolves", resolutions);
        emit(c"read_lock_points", points);
        let (waiting, age, relaxed) = self.cross.queue_stats();
        emit(c"cross_waiting", waiting);
        emit(c"cross_oldest_us", age);
        emit(c"cross_relaxed", relaxed);
        #[cfg(feature = "bench-metrics")]
        phases!(execute_read, execute_write);
        phases!(
            lane_wait,
            lane_member_wait,
            cross_member_wait,
            cross_wait,
            txn_begin,
            txn_lock,
            txn_clock,
            txn_stage,
            txn_commit,
            txn_prewrite,
            txn_primary,
            txn_rollback
        );
        counters!(
            prewrite_responses,
            commit_1pc,
            commit_2pc,
            commit_unconfirmed,
            rollback_failed,
            reused_locks,
            lock_deadlocks,
            lock_conflicts,
            lock_retries,
            lock_exhausted,
            cross_lock_splits,
            cross_cold_splits
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cumulative_buckets_include_boundary_and_use_nearest_rank() {
        let phase = Phase::default();
        let field = |name: &str| {
            let mut found = None;
            phase.histogram("x", &mut |key, value| {
                if key.to_bytes() == name.as_bytes() {
                    found = Some(value);
                }
            });
            found.unwrap()
        };
        assert_eq!(field("x_p99_us"), 0);
        for _ in 0..98 {
            phase.record(Duration::from_micros(500));
        }
        phase.record(Duration::from_nanos(500001));
        phase.record(Duration::from_secs(7));
        assert_eq!(field("x_le_500us"), 98);
        assert_eq!(field("x_le_750us"), 99);
        assert_eq!(field("x_le_inf"), 100);
        assert_eq!(field("x_p99_us"), 750);
        phase.record(Duration::from_secs(6));
        assert_eq!(field("x_p99_us"), 7000000);
    }
}
