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
            let version = self.version(name, &live, cluster)?;
            let token = Reply::Value(Some(version.encode(name)));
            let value = match (read, live) {
                (VersionRead::Protection, _) => {
                    Reply::Number(if protection::reserved(name) { 20 } else { 0 })
                }
                (VersionRead::Type | VersionRead::Metadata(_), value) => Reply::Type(match value {
                    None => "none",
                    Some(Live::String(_)) => "string",
                    Some(Live::Collection(h)) => h.kind.name(),
                }),
                (VersionRead::Fields(fields, multi), value) => {
                    let generation = match value {
                        None => None,
                        Some(Live::Collection(h)) if h.kind == Kind::Hash => Some(h.generation),
                        _ => return Err(Error::WrongType),
                    };
                    let field = |f: &Vec<u8>| {
                        let v =
                            generation.and_then(|g| self.view.get(&object::field_key(req, g, f)));
                        if v.is_some_and(|r| r.len() > crate::protocol::MAX_VALUE) {
                            return Err(Error::Corrupt);
                        }
                        Ok(Reply::Value(v.cloned()))
                    };
                    if *multi {
                        Reply::Array(fields.iter().map(field).collect::<Result<_>>()?)
                    } else {
                        field(&fields[0])?
                    }
                }
                (_, None) => Reply::Value(None),
                (VersionRead::Get | VersionRead::Many(_), Some(Live::String(v))) => {
                    Reply::Value(Some(v.value))
                }
                _ => return Err(Error::WrongType),
            };
            let mut row = vec![value, token];
            if matches!(read, VersionRead::Metadata(_)) {
                let ttl = match (version.kind, version.expires) {
                    (0, _) => -2,
                    (_, 0) => -1,
                    (_, expires) => {
                        i64::try_from(expires - self.now).map_err(|_| Error::Overflow)?
                    }
                };
                row.push(Reply::Number(ttl));
            }
            Ok(Reply::Array(row))
        };
        if let VersionRead::Many(names) | VersionRead::Metadata(names) = read {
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
            VersionRead::Many(names) | VersionRead::Metadata(names) => names.as_slice(),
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
        if let VersionRead::Fields(fields, _) = read {
            if let Some(h) = Plan::new(req, self.owner, &view, now)
                .header(&req.key)?
                .filter(|h| h.kind == Kind::Hash && h.live(now))
            {
                #[cfg(feature = "fault-injection")]
                tikv_client::test_gate::pause("version_field").await;
                let keys: BTreeSet<_> = fields
                    .iter()
                    .map(|f| object::field_key(req, h.generation, f))
                    .collect();
                view.extend(by_key(snapshot.batch_get(keys).await.map_err(unavailable)?));
            }
        }
        check_snapshot(client, version).await?;
        Plan::new(req, self.owner, &view, now).read_versioned(req, read, cluster)
    }
}
