//! Bound concurrent TiKV reads. Only callers registered *before* requesting
//! a timestamp may share it. Completed and in-flight snapshots never accept
//! later requests, even for the same key and a warm cache.
use crate::protocol::{Result, MAX_VALUE};
use crate::storage::{by_key, unavailable, Map};
use std::sync::{
    atomic::{AtomicU64, Ordering::Relaxed},
    Arc, Mutex, Weak,
};
use tikv_client::{Timestamp, TransactionClient};
use tokio::sync::{OnceCell, Semaphore};

const LIMIT: usize = 16;
// Include space for the keys, metadata and protobuf framing.
pub const RESPONSE_LIMIT: usize = (LIMIT + 1) * MAX_VALUE;

pub struct View {
    pub ts: Timestamp,
    pub values: Map,
    pub incarnation: u64,
}

#[derive(Default)]
struct Members {
    count: usize,
    keys: Vec<Vec<u8>>,
    sealed: bool,
    has_non_get: bool,
}

#[derive(Default)]
pub struct Batch {
    members: Mutex<Members>,
    result: OnceCell<Result<View>>,
}

impl Batch {
    fn add(&self, meta: &[u8], data: Option<&[u8]>, is_get: bool) -> bool {
        let mut m = self.members.lock().unwrap();
        if m.sealed || m.count == LIMIT {
            return false;
        }
        m.count += 1;
        m.has_non_get |= !is_get;
        m.keys.push(meta.to_vec());
        if let Some(k) = data {
            m.keys.push(k.to_vec());
        }
        true
    }

    fn seal(&self) -> (Vec<Vec<u8>>, bool) {
        let mut m = self.members.lock().unwrap();
        m.sealed = true;
        // Retain the list if the initializing reader is cancelled. A surviving
        // reader may start a fresh snapshot for this same closed group.
        m.keys.sort_unstable();
        m.keys.dedup();
        (m.keys.clone(), !m.has_non_get)
    }
}

pub struct Reads {
    pub locks: Arc<tikv_client::transaction::ReadLocks>,
    tail: Mutex<Weak<Batch>>,
    permits: Semaphore,
    snapshots: AtomicU64,
}

impl Reads {
    pub fn new() -> Self {
        Self {
            locks: Arc::new(tikv_client::transaction::ReadLocks::new(true)),
            tail: Mutex::new(Weak::new()),
            permits: Semaphore::new(8),
            snapshots: 0.into(),
        }
    }

    pub fn snapshots(&self) -> u64 {
        self.snapshots.load(Relaxed)
    }

    pub fn register(&self, meta: &[u8], data: Option<&[u8]>, is_get: bool) -> Arc<Batch> {
        let mut tail = self.tail.lock().unwrap();
        if let Some(batch) = tail.upgrade() {
            if batch.add(meta, data, is_get) {
                return batch;
            }
        }
        let batch = Arc::new(Batch::default());
        batch.add(meta, data, is_get);
        *tail = Arc::downgrade(&batch);
        batch
    }

    pub async fn view<'a>(&self, batch: &'a Batch, client: &TransactionClient) -> Result<&'a View> {
        batch
            .result
            .get_or_init(|| async {
                let _permit = self.permits.acquire().await.unwrap();
                let (keys, only_get) = batch.seal();
                self.snapshots.fetch_add(1, Relaxed);
                let ts = client.current_timestamp().await.map_err(unavailable)?;
                if cfg!(feature = "batch-get-incarnation") && only_get {
                    if let Some((values, incarnation)) =
                        crate::storage::try_ready_batch(client, &ts, &keys).await?
                    {
                        return Ok(View {
                            ts,
                            values,
                            incarnation,
                        });
                    }
                }
                let (view, incarnation) =
                    crate::storage::ready_snapshot(client, ts.clone()).await?;
                let mut snapshot = view.with_read_locks(self.locks.clone());
                let values = if keys.len() == 1 {
                    let mut values = Map::new();
                    let key = keys.into_iter().next().unwrap();
                    if let Some(raw) = snapshot.get(key.clone()).await.map_err(unavailable)? {
                        values.insert(key, raw);
                    }
                    values
                } else {
                    by_key(snapshot.batch_get(keys).await.map_err(unavailable)?)
                };
                Ok(View {
                    ts,
                    values,
                    incarnation,
                })
            })
            .await
            .as_ref()
            .map_err(|e| *e)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn close_before_tso_never_reuse_completed_or_cancelled_view() {
        let reads = Reads::new();
        let first = reads.register(b"m", Some(b"k"), true);
        let second = reads.register(b"m", Some(b"k"), true);
        assert!(Arc::ptr_eq(&first, &second));
        let (keys, only_get) = first.seal();
        assert!(only_get);
        assert_eq!(keys, [b"k".to_vec(), b"m".to_vec()]);
        let later = reads.register(b"m", Some(b"k"), true);
        assert!(!Arc::ptr_eq(&first, &later));
        assert_eq!(second.seal(), (keys, true));
        for _ in 1..LIMIT {
            assert!(Arc::ptr_eq(&later, &reads.register(b"m", None, false)));
        }
        assert!(!Arc::ptr_eq(&later, &reads.register(b"m", None, true)));
        assert!(!later.seal().1);
        assert!(first.seal().1);
    }
}
