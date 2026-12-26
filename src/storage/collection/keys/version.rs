//! One version and one result from exactly the same view, bypassing the value cache.
use super::*;
use crate::protocol::{Version, VersionRead};

impl Plan<'_> {
    pub(super) fn version(
        &self,
        name: &[u8],
        live: &Option<Live>,
        cluster: u64,
    ) -> Result<Version> {
        let state = self.state(name)?;
        let (kind, expires) = match live {
            None => (0, 0),
            Some(Live::String(v)) => (1, v.expires),
            Some(Live::Collection(h)) => (
                match h.kind {
                    Kind::Hash => 2,
                    Kind::Set => 3,
                    Kind::ZSet => 4,
                    Kind::List => 5,
                },
                h.expires,
            ),
        };
        let revision = stamp::revision(
            self.view.get(&stamp::key(&data_key(self.slot, name))),
            state,
        )?;
        Ok(Version {
            cluster,
            restore: stamp::incarnation(self.view.get([8u8].as_slice()))?,
            owner: state.owner.id,
            epoch: state.owner.epoch,
            revision,
            expires,
            kind,
        })
    }

    fn read_versioned(&self, req: &Request, read: &VersionRead, cluster: u64) -> Result<Reply> {
        let pair = |name: &[u8]| {
            let live = self.live_key(name)?;
            let token = self.version(name, &live, cluster)?.encode(name);
            let value = match (read, live) {
                (VersionRead::Type, value) => Reply::Type(match value {
                    None => "none",
                    Some(Live::String(_)) => "string",
                    Some(Live::Collection(h)) => h.kind.name(),
                }),
                (_, None) => Reply::Value(None),
                (VersionRead::Field(field), Some(Live::Collection(h))) if h.kind == Kind::Hash => {
                    let v = self
                        .view
                        .get(&object::field_key(req, h.generation, field))
                        .cloned();
                    if v.as_ref()
                        .is_some_and(|r| r.len() > crate::protocol::MAX_VALUE)
                    {
                        return Err(Error::Corrupt);
                    }
                    Reply::Value(v)
                }
                (VersionRead::Get | VersionRead::Many(_), Some(Live::String(v))) => {
                    Reply::Value(Some(v.value))
                }
                _ => return Err(Error::WrongType),
            };
            Ok(Reply::Array(vec![value, Reply::Value(Some(token))]))
        };
        if let VersionRead::Many(names) = read {
            return Ok(Reply::Array(
                names.iter().map(|n| pair(n)).collect::<Result<_>>()?,
            ));
        }
        pair(&req.key)
    }
}

impl Store {
    pub(in crate::storage) async fn versioned(
        &self,
        req: &Request,
        read: &VersionRead,
    ) -> Result<Reply> {
        if let Backend::Memory(db) = &self.backend {
            let db = db.lock().await;
            return Plan::new(req, self.owner, &db, now_ms()?).read_versioned(req, read, 0);
        }
        let slot = req.slot;
        let mut keys = BTreeSet::from([vec![8], slot_key(slot)]);
        let names = match read {
            VersionRead::Many(names) => names.as_slice(),
            _ => std::slice::from_ref(&req.key),
        };
        for name in names {
            let data = data_key(slot, name);
            keys.insert(stamp::key(&data));
            keys.insert(data);
            keys.insert(stripe_key(slot, stripe(name)));
            keys.insert(header_key(slot, name));
        }
        let client = self.client().await?;
        let cluster = client.cluster_id().await;
        let ts = client.current_timestamp().await.map_err(unavailable)?;
        let (now, version) = (ts.physical as u64, ts.version());
        let mut snapshot = client
            .snapshot(ts, TransactionOptions::new_optimistic().read_only())
            .with_read_locks(self.reads.locks.clone());
        let mut view = by_key(snapshot.batch_get(keys).await.map_err(unavailable)?);
        if let VersionRead::Field(f) = read {
            if let Some(h) = Plan::new(req, self.owner, &view, now)
                .header(&req.key)?
                .filter(|h| h.kind == Kind::Hash && h.live(now))
            {
                #[cfg(feature = "fault-injection")]
                tikv_client::test_gate::pause("version_field").await;
                let key = object::field_key(req, h.generation, f);
                if let Some(v) = snapshot.get(key.clone()).await.map_err(unavailable)? {
                    view.insert(key, v);
                }
            }
        }
        check_snapshot(client, version).await?;
        Plan::new(req, self.owner, &view, now).read_versioned(req, read, cluster)
    }
}
