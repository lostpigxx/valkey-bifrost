//! Keyset pagination. A page has one read timestamp, not a lease on a snapshot.
use super::*;
use crate::protocol::{key_slot, SlotScan, MAX_KEY};
use std::fmt::Write;

impl SlotScan {
    fn checksum(&self, bytes: &[u8]) -> u32 {
        let mut crc = crc32fast::Hasher::new();
        for arg in [&self.kind, &self.pattern] {
            match arg {
                None => crc.update(&u32::MAX.to_be_bytes()),
                Some(v) => {
                    crc.update(&(v.len() as u32).to_be_bytes());
                    crc.update(v);
                }
            }
        }
        crc.update(bytes);
        crc.finalize()
    }

    fn prefix(slot: u16, owner: Owner) -> Vec<u8> {
        [
            b"S1".as_slice(),
            &slot.to_be_bytes(),
            &owner.id.to_be_bytes(),
            &owner.epoch.to_be_bytes(),
        ]
        .concat()
    }

    fn next(&self, slot: u16, owner: Owner, name: &[u8]) -> Vec<u8> {
        let mut bytes = Self::prefix(slot, owner);
        bytes.extend(name);
        bytes.extend(self.checksum(&bytes).to_be_bytes());
        let mut s = String::new();
        for b in bytes {
            write!(s, "{b:02x}").unwrap();
        }
        s.into_bytes()
    }

    fn start(&self, slot: u16, owner: Owner) -> Result<Vec<u8>> {
        if self.cursor == b"0" {
            return Ok(data_key(slot, b""));
        }
        let (pairs, tail) = self.cursor.as_chunks::<2>();
        if !tail.is_empty() || !self.cursor.iter().all(u8::is_ascii_hexdigit) || pairs.len() < 24 {
            return Err(Error::StaleCursor);
        }
        let bytes: Vec<_> = pairs
            .iter()
            .map(|p| {
                let hex = std::str::from_utf8(p).map_err(|_| Error::StaleCursor)?;
                u8::from_str_radix(hex, 16).map_err(|_| Error::StaleCursor)
            })
            .collect::<Result<_>>()?;
        let (body, crc) = bytes.split_at(bytes.len() - 4);
        let prefix = Self::prefix(slot, owner);
        let name = body
            .strip_prefix(prefix.as_slice())
            .ok_or(Error::StaleCursor)?;
        if crc != self.checksum(body).to_be_bytes()
            || name.len() > MAX_KEY
            || key_slot(name) != slot
        {
            return Err(Error::StaleCursor);
        }
        let mut k = data_key(slot, name);
        k.push(0);
        Ok(k)
    }

    fn page(&self, plan: Plan<'_>, mut keys: Vec<Vec<u8>>) -> Result<Reply> {
        let mut cursor = b"0".to_vec();
        if keys.len() > self.filter.count {
            keys.truncate(self.filter.count);
            cursor = self.next(
                plan.slot,
                plan.owner,
                &keys.last().ok_or(Error::Corrupt)?[3..],
            );
        }
        let mut items = Vec::new();
        for k in keys {
            let name = &k[3..];
            if name.len() > MAX_KEY || key_slot(name) != plan.slot || !plan.view.contains_key(&k) {
                return Err(Error::Corrupt);
            }
            let kind = match plan.live_key(name)? {
                None => continue,
                Some(Live::String(_)) => "string",
                Some(Live::Collection(h)) => h.kind.name(),
            };
            if self.kind.as_ref().is_none_or(|v| v == kind.as_bytes()) && self.filter.matches(name)
            {
                items.push(name.to_vec());
            }
        }
        Ok(Reply::Scan(cursor, items))
    }
}

impl Store {
    pub(in crate::storage) async fn slot_scan(
        &self,
        req: &Request,
        scan: &SlotScan,
    ) -> Result<Reply> {
        let slot = req.slot;
        let root = slot_key(slot);
        let end = data_key(slot + 1, b"");
        let limit = scan.filter.count + 1;
        if let Backend::Memory(db) = &self.backend {
            let db = db.lock().await;
            State::root(db.get(&root).cloned())?.check(self.owner)?;
            let range = scan.start(slot, self.owner)?..end;
            let mut keys = BTreeSet::new();
            for k in db.keys().filter(|k| range.contains(*k)) {
                keys.insert(k);
                if keys.len() > limit {
                    keys.pop_last();
                }
            }
            return scan.page(
                Plan::new(req, self.owner, &db, now_ms()?),
                keys.into_iter().cloned().collect(),
            );
        }
        let client = self.client().await?;
        let ts = client.current_timestamp().await.map_err(unavailable)?;
        let (now, version) = (ts.physical as u64, ts.version());
        let mut snapshot = client
            .snapshot(ts, TransactionOptions::new_optimistic().read_only())
            .with_read_locks(self.reads.locks.clone());
        let mut view = by_key(
            snapshot
                .batch_get([root.clone()])
                .await
                .map_err(unavailable)?,
        );
        State::root(view.get(&root).cloned())?.check(self.owner)?;
        let range = scan.start(slot, self.owner)?..end;
        let keys: Vec<Vec<u8>> = snapshot
            .scan_keys(range, limit as u32)
            .await
            .map_err(unavailable)?
            .map(Into::into)
            .collect();
        #[cfg(feature = "fault-injection")]
        tikv_client::test_gate::pause("slot_page").await;
        let mut wanted = BTreeSet::new();
        for k in keys.iter().take(limit - 1) {
            let name = &k[3..];
            wanted.insert(k.clone());
            wanted.insert(stripe_key(slot, stripe(name)));
            wanted.insert(header_key(slot, name));
        }
        let wanted: Vec<_> = wanted.into_iter().collect();
        for chunk in wanted.chunks(8) {
            view.extend(by_key(
                snapshot
                    .batch_get(chunk.iter().cloned())
                    .await
                    .map_err(unavailable)?,
            ));
        }
        check_snapshot(client, version).await?;
        scan.page(Plan::new(req, self.owner, &view, now), keys)
    }
}
