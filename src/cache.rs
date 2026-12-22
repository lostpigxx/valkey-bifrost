//! A slot revision identifies an immutable value, including absence.
//! A GET must authorize its snapshot before consulting this cache.
use crate::protocol::{Reply, Result};
use crate::record::{Record, State};
use lru::LruCache;
use std::{
    future::Future,
    num::NonZeroUsize,
    sync::{
        atomic::{AtomicU64, Ordering::Relaxed},
        Arc, Mutex,
    },
};
use tokio::sync::OnceCell;

type Flight = Arc<OnceCell<Option<Record>>>;

pub struct Cache {
    entries: Mutex<LruCache<Vec<u8>, (State, Flight)>>,
    hits: AtomicU64,
    loads: AtomicU64,
    joined: AtomicU64,
}

impl Cache {
    pub fn new(size: NonZeroUsize) -> Self {
        Self {
            entries: Mutex::new(LruCache::new(size)),
            hits: 0.into(),
            loads: 0.into(),
            joined: 0.into(),
        }
    }

    // The lock protects only the index. Each load fills its own cell, never
    // writing back into the index after an await or resurrecting evicted data.
    fn cell(&self, key: &[u8], state: State) -> Flight {
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((current, cell)) = entries.get(key) {
            if state == *current {
                if cell.initialized() {
                    self.hits.fetch_add(1, Relaxed);
                } else {
                    self.joined.fetch_add(1, Relaxed);
                }
                return cell.clone();
            }
            if (state.owner.epoch, state.revision) < (current.owner.epoch, current.revision) {
                return Flight::default();
            }
        }
        let cell = Flight::default();
        entries.put(key.to_vec(), (state, cell.clone()));
        cell
    }

    pub async fn read<F>(&self, key: &[u8], state: State, now: u64, fetch: F) -> Result<Reply>
    where
        F: Future<Output = Result<Option<Vec<u8>>>>,
    {
        let cell = self.cell(key, state);
        let record = cell
            .get_or_try_init(|| async {
                self.loads.fetch_add(1, Relaxed);
                fetch.await?.map(Record::decode).transpose()
            })
            .await?;
        Ok(Reply::Value(
            record
                .as_ref()
                .filter(|r| r.live(now))
                .map(|r| r.value.clone()),
        ))
    }
    pub fn stats(&self) -> (u64, u64, u64) {
        (
            self.hits.load(Relaxed),
            self.loads.load(Relaxed),
            self.joined.load(Relaxed),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::Error;
    fn data(n: u8) -> Option<Vec<u8>> {
        Some(
            Record {
                expires: 10,
                value: vec![n],
            }
            .encode(),
        )
    }
    #[tokio::test]
    async fn old_fill_cannot_resurrect_delete() {
        let cache = Cache::new(NonZeroUsize::new(1).unwrap());
        let old = State::default();
        let new = State { revision: 1, ..old };
        let (tx, rx) = tokio::sync::oneshot::channel();
        let slow = cache.read(b"k", old, 1, async {
            rx.await.unwrap();
            Ok(data(1))
        });
        let fast = async {
            assert_eq!(
                cache.read(b"k", new, 1, async { Ok(None) }).await,
                Ok(Reply::Value(None))
            );
            tx.send(()).unwrap();
        };
        let (first, ()) = tokio::join!(biased;slow,fast);
        assert_eq!(first, Ok(Reply::Value(Some(vec![1]))));
        assert_eq!(
            cache
                .read(b"k", new, 1, async { panic!("newer entry lost") })
                .await,
            Ok(Reply::Value(None))
        );
    }

    #[tokio::test]
    async fn same_revision_shares_only_success_and_rechecks_expiry() {
        let cache = Cache::new(NonZeroUsize::new(1).unwrap());
        let s = State::default();
        assert_eq!(
            cache
                .read(b"k", s, 1, async { Err(Error::Unavailable) })
                .await,
            Err(Error::Unavailable)
        );
        let a = cache.read(b"k", s, 9, async {
            tokio::task::yield_now().await;
            Ok(data(2))
        });
        let b = cache.read(b"k", s, 10, async { panic!("duplicate fetch") });
        let (a, b) = tokio::join!(biased;a,b);
        assert_eq!(a, Ok(Reply::Value(Some(vec![2]))));
        assert_eq!(b, Ok(Reply::Value(None)));
        assert_eq!(cache.stats().1, 2);
        let mut moved = s;
        moved.owner.epoch += 1;
        assert_eq!(
            cache.read(b"k", moved, 1, async { Ok(data(3)) }).await,
            Ok(Reply::Value(Some(vec![3])))
        );
    }
}
