//! Slot metadata is the lock shared by data writers and the handoff tool.
use crate::cache::Cache;
use crate::protocol::{integer, Error, Operation, Reply, Request, Result};
use crate::record::{data_key, slot_key, Owner, Record, State};
use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};
use tikv_client::{CheckLevel, Transaction, TransactionClient, TransactionOptions};
use tokio::sync::{Mutex, OnceCell};

type Map = HashMap<Vec<u8>, Vec<u8>>;

enum Backend {
    Memory(Mutex<Map>),
    TiKv {
        endpoints: Vec<String>,
        client: OnceCell<TransactionClient>,
    },
}

pub struct Store {
    backend: Backend,
    cache: Option<Cache>,
    owner: Owner,
    // Local admission only. TiKV also serializes other processes on the slot record.
    lanes: Vec<Mutex<()>>,
}

fn unavailable(e: tikv_client::Error) -> Error {
    eprintln!("bifrost storage: {e}");
    Error::Unavailable
}

fn now_ms() -> Result<u64> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| Error::Unavailable)?
        .as_millis() as u64)
}

fn change(op: Operation, old: Option<Record>, now: u64) -> Result<(Reply, Option<Record>)> {
    let live = old.filter(|r| r.live(now));
    match op {
        Operation::Set(value, ttl) => {
            let expires = match ttl {
                Some(ms) => now.checked_add(ms).ok_or(Error::Expiration)?,
                None => 0,
            };
            Ok((Reply::Ok, Some(Record { expires, value })))
        }
        Operation::Del => Ok((Reply::Number(i64::from(live.is_some())), None)),
        Operation::IncrBy(delta) => {
            let (value, expires) = match live {
                Some(r) => (integer(&r.value)?, r.expires),
                None => (0, 0),
            };
            let n = value.checked_add(delta).ok_or(Error::Overflow)?;
            Ok((
                Reply::Number(n),
                Some(Record {
                    expires,
                    value: n.to_string().into_bytes(),
                }),
            ))
        }
        Operation::Get => Err(Error::Arguments),
    }
}

fn apply(
    op: Operation,
    state: &mut State,
    raw: Option<Vec<u8>>,
    now: u64,
) -> Result<(Reply, Option<Vec<u8>>)> {
    let (reply, new) = change(op, raw.map(Record::decode).transpose()?, now)?;
    state.revision = state.revision.checked_add(1).ok_or(Error::Overflow)?;
    Ok((reply, new.map(|r| r.encode())))
}

fn visible(raw: Option<Vec<u8>>, now: u64) -> Result<Reply> {
    Ok(Reply::Value(
        raw.map(Record::decode)
            .transpose()?
            .filter(|r| r.live(now))
            .map(|r| r.value),
    ))
}

impl Store {
    pub fn memory() -> Self {
        Self::new(Backend::Memory(Mutex::new(Map::new())), Owner::default())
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
            backend,
            cache: None,
            owner,
            lanes: (0..16384).map(|_| Mutex::new(())).collect(),
        }
    }

    pub fn with_cache(mut self, entries: usize) -> Self {
        self.cache = std::num::NonZeroUsize::new(entries).map(Cache::new);
        self
    }

    pub fn cache_stats(&self) -> (u64, u64, u64) {
        self.cache.as_ref().map(Cache::stats).unwrap_or_default()
    }

    async fn client(&self) -> Result<&TransactionClient> {
        let Backend::TiKv { endpoints, client } = &self.backend else {
            return Err(Error::Unavailable);
        };
        client
            .get_or_try_init(|| async {
                TransactionClient::new(endpoints.clone())
                    .await
                    .map_err(unavailable)
            })
            .await
    }

    pub async fn execute(&self, req: Request) -> Result<Reply> {
        let meta = slot_key(req.slot);
        let key = data_key(req.slot, &req.key);
        let _guard = if req.is_read() {
            None
        } else {
            Some(self.lanes[req.slot as usize].lock().await)
        };
        if let Backend::Memory(store) = &self.backend {
            let mut db = store.lock().await;
            let mut state = State::decode(db.get(&meta).cloned())?;
            state.check(self.owner)?;
            let now = now_ms()?;
            let raw = db.get(&key).cloned();
            if req.is_read() {
                drop(db);
                if let Some(cache) = &self.cache {
                    return cache.read(&key, state, now, async { Ok(raw) }).await;
                }
                return visible(raw, now);
            }
            let (reply, next) = apply(req.op, &mut state, raw, now)?;
            db.insert(meta, state.encode());
            match next {
                Some(v) => {
                    db.insert(key, v);
                }
                None => {
                    db.remove(&key);
                }
            }
            return Ok(reply);
        }

        let client = self.client().await?;
        if req.is_read() {
            let ts = client.current_timestamp().await.map_err(unavailable)?;
            let now = ts.physical as u64;
            let mut snapshot =
                client.snapshot(ts, TransactionOptions::new_optimistic().read_only());
            let state = State::decode(snapshot.get(meta).await.map_err(unavailable)?)?;
            state.check(self.owner)?;
            if let Some(cache) = &self.cache {
                return cache
                    .read(&key, state, now, async {
                        snapshot.get(key.clone()).await.map_err(unavailable)
                    })
                    .await;
            }
            return visible(snapshot.get(key).await.map_err(unavailable)?, now);
        }

        let (mut tx, mut state) = lock_state(client, &meta, self.owner).await?;
        let staged = async {
            // A snapshot get here could predate the transaction that just released the slot.
            let raw = tx.get_for_update(key.clone()).await.map_err(unavailable)?;
            let now = client
                .current_timestamp()
                .await
                .map_err(unavailable)?
                .physical as u64;
            let (reply, next) = apply(req.op, &mut state, raw, now)?;
            tx.put(meta, state.encode()).await.map_err(unavailable)?;
            match next {
                Some(v) => tx.put(key, v).await,
                None => tx.delete(key).await,
            }
            .map_err(unavailable)?;
            Ok(reply)
        }
        .await;
        finish(tx, staged).await
    }
}

async fn begin(client: &TransactionClient) -> Result<Transaction> {
    // Dropping a request at its deadline must not panic across the module boundary.
    client
        .begin_with_options(TransactionOptions::new_pessimistic().drop_check(CheckLevel::Warn))
        .await
        .map_err(unavailable)
}

fn lock_conflict(e: &tikv_client::Error) -> bool {
    use tikv_client::Error::*;
    match e {
        PessimisticLockError { inner, .. } => lock_conflict(inner),
        MultipleKeyErrors(errors) | ExtractedErrors(errors) => {
            !errors.is_empty() && errors.iter().all(lock_conflict)
        }
        KeyError(e) => e.conflict.is_some(),
        _ => false,
    }
}

async fn lock_state(
    client: &TransactionClient,
    meta: &[u8],
    expected: Owner,
) -> Result<(Transaction, State)> {
    // Another process may commit between fetching for_update_ts and taking the
    // first lock. Only this pre-mutation conflict can restart the transaction.
    for attempt in 0..=12 {
        let mut tx = begin(client).await?;
        let raw = match tx.get_for_update(meta.to_vec()).await {
            Ok(v) => v,
            Err(e) => {
                let _ = tx.rollback().await;
                if !lock_conflict(&e) {
                    return Err(unavailable(e));
                }
                tokio::time::sleep(std::time::Duration::from_millis(1 << attempt.min(5))).await;
                continue;
            }
        };
        match State::decode(raw).and_then(|s| s.check(expected).map(|()| s)) {
            Ok(state) => return Ok((tx, state)),
            Err(e) => {
                let _ = tx.rollback().await;
                return Err(e);
            }
        }
    }
    Err(Error::Unavailable)
}

async fn finish<T>(mut tx: Transaction, staged: Result<T>) -> Result<T> {
    match staged {
        Ok(reply) => {
            // Never resubmit an increment on a missing commit acknowledgement.
            tx.commit().await.map_err(|_| Error::Unknown)?;
            Ok(reply)
        }
        Err(err) => {
            let _ = tx.rollback().await;
            Err(err)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expiration_and_integer_boundaries() {
        let rec = || {
            Some(Record {
                value: b"123".to_vec(),
                expires: 9,
            })
        };
        let (_, new) = change(Operation::IncrBy(-1), rec(), 8).unwrap();
        assert_eq!(
            new,
            Some(Record {
                value: b"122".to_vec(),
                expires: 9
            })
        );
        let (_, new) = change(Operation::IncrBy(5), rec(), 9).unwrap();
        assert_eq!(
            new,
            Some(Record {
                value: b"5".to_vec(),
                expires: 0
            })
        );
        assert_eq!(
            change(Operation::Del, rec(), 9),
            Ok((Reply::Number(0), None))
        );
        assert_eq!(
            change(Operation::Set(vec![], Some(1)), None, u64::MAX),
            Err(Error::Expiration)
        );
        let (_, new) = change(Operation::Set(vec![], None), rec(), 8).unwrap();
        assert_eq!(new.unwrap().expires, 0);
    }
}
