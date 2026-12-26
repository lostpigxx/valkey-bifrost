//! Bounded offline restore. Validate every record before contacting the target.
//! A file includes the entire Bifrost namespace at one timestamp, including
//! expired records. Absolute deadlines are never rebased at import.
use super::*;
use crate::protocol::key_slot;
use std::collections::BTreeMap;

const LEGACY: &[u8; 8] = b"BFRST001";
const SETS: &[u8; 8] = b"BFRST003";
const TYPED: &[u8; 8] = b"BFRST002";
const MAX_RECORDS: usize = 65_536;
pub const MAX_ARCHIVE_BYTES: usize = 64 * 1024 * 1024;
const FRAMING: usize = 16; // magic, count, CRC32

#[derive(Clone, Default, Debug, PartialEq, Eq)]
pub struct Archive {
    rows: BTreeMap<Vec<u8>, Vec<u8>>,
}

fn take<'a>(bytes: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    let (head, rest) = bytes.split_at_checked(n).ok_or(Error::Corrupt)?;
    *bytes = rest;
    Ok(head)
}

fn length(bytes: &mut &[u8]) -> Result<usize> {
    Ok(u32::from_be_bytes(take(bytes, 4)?.try_into().unwrap()) as usize)
}

impl Archive {
    fn magic(&self) -> &'static [u8; 8] {
        if self.rows.iter().any(|(k, v)| {
            (k.first() == Some(&2) && v == object::SET)
                || (k.first() == Some(&3) && receipt::is_move(v))
        }) {
            return SETS;
        }
        if self.rows.iter().any(|(k, v)| match k.first() {
            Some(2) => object::is_collection(Some(v)),
            Some(3) => v.len() != 16,
            Some(4 | 5) => true,
            _ => false,
        }) {
            TYPED
        } else {
            LEGACY
        }
    }

    pub fn count(&self) -> usize {
        self.rows.len()
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = self.magic().to_vec();
        out.extend((self.count() as u32).to_be_bytes());
        for (key, value) in &self.rows {
            out.extend((key.len() as u32).to_be_bytes());
            out.extend((value.len() as u32).to_be_bytes());
            out.extend(key);
            out.extend(value);
        }
        out.extend(crc32fast::hash(&out).to_be_bytes());
        out
    }

    pub fn decode(file: &[u8]) -> Result<Self> {
        if file.len() > MAX_ARCHIVE_BYTES {
            return Err(Error::ArchiveLimit);
        }
        if file.len() < FRAMING {
            return Err(Error::Corrupt);
        }
        let (mut bytes, checksum) = file.split_at(file.len() - 4);
        if crc32fast::hash(bytes).to_be_bytes() != checksum {
            return Err(Error::Corrupt);
        }
        let magic = take(&mut bytes, LEGACY.len())?;
        let count = length(&mut bytes)?;
        if count > MAX_RECORDS {
            return Err(Error::ArchiveLimit);
        }
        let mut archive = Self::default();
        for _ in 0..count {
            let k = length(&mut bytes)?;
            let v = length(&mut bytes)?;
            let key = take(&mut bytes, k)?;
            let value = take(&mut bytes, v)?;
            if archive
                .rows
                .last_key_value()
                .is_some_and(|(prev, _)| prev.as_slice() >= key)
            {
                return Err(Error::Corrupt);
            }
            archive.rows.insert(key.to_vec(), value.to_vec());
        }
        if !bytes.is_empty() || archive.magic() != magic {
            return Err(Error::Corrupt);
        }
        archive.validate()?;
        Ok(archive)
    }

    // Header and stripe sort before every field. Exclude retired generations
    // during export only. Import must reject any such rows in the file.
    fn current_field(&self, key: &[u8], raw: &[u8]) -> Result<bool> {
        let (name, generation, _) = object::field_parts(key)?;
        let slot = u16::from_be_bytes([key[1], key[2]]);
        if slot != key_slot(name) || raw.len() > crate::protocol::MAX_VALUE {
            return Err(Error::Corrupt);
        }
        let meta = self
            .rows
            .get(&stripe_key(slot, stripe(name)))
            .ok_or(Error::Corrupt)?;
        let state = State::decode(Some(meta.clone()))?;
        let header = self.rows.get(&object::header_key(slot, name));
        if let Some(bytes) = header {
            let h = object::Header::checked(
                Some(bytes),
                state,
                self.rows.get(&data_key(slot, name)).map(Vec::as_slice),
            )?;
            if generation == h.generation && h.kind == object::Kind::Set && !raw.is_empty() {
                return Err(Error::Corrupt);
            }
            if generation > h.generation {
                return Err(Error::Corrupt);
            }
            return Ok(generation == h.generation);
        }
        if generation >= state.revision {
            return Err(Error::Corrupt);
        }
        Ok(false)
    }

    fn validate(&self) -> Result<()> {
        let mut metadata: BTreeMap<u16, Map> = BTreeMap::new();
        let mut remaining = BTreeMap::new();
        for (key, raw) in &self.rows {
            let [kind, hi, lo, ..] = key.as_slice() else {
                return Err(Error::Corrupt);
            };
            let slot = u16::from_be_bytes([*hi, *lo]);
            if slot >= 16384 {
                return Err(Error::Corrupt);
            }
            if *kind == 1 {
                if !matches!(key.len(), 3 | 4) {
                    return Err(Error::Corrupt);
                }
                metadata
                    .entry(slot)
                    .or_default()
                    .insert(key.clone(), raw.clone());
                continue;
            }
            let name = match kind {
                2 if object::is_collection(Some(raw)) => {
                    let name = &key[3..];
                    if !self.rows.contains_key(&object::header_key(slot, name)) {
                        return Err(Error::Corrupt);
                    }
                    name
                }
                4 => {
                    let name = &key[3..];
                    if !object::is_collection(
                        self.rows.get(&data_key(slot, name)).map(Vec::as_slice),
                    ) {
                        return Err(Error::Corrupt);
                    }
                    let state =
                        State::decode(self.rows.get(&stripe_key(slot, stripe(name))).cloned())?;
                    let h = object::Header::checked(
                        Some(raw),
                        state,
                        self.rows.get(&data_key(slot, name)).map(Vec::as_slice),
                    )?;
                    remaining.insert(key.clone(), (h.count as usize, h.bytes as usize));
                    name
                }
                5 => {
                    let (name, _, field) = object::field_parts(key)?;
                    if !self.current_field(key, raw)? {
                        return Err(Error::Corrupt);
                    }
                    let (count, bytes) = remaining
                        .get_mut(&object::header_key(slot, name))
                        .ok_or(Error::Corrupt)?;
                    *count = count.checked_sub(1).ok_or(Error::Corrupt)?;
                    *bytes = bytes
                        .checked_sub(field.len() + raw.len())
                        .ok_or(Error::Corrupt)?;
                    name
                }
                _ => sweep::entry(key, raw)?.0,
            };
            if name.len() > crate::protocol::MAX_KEY || key_slot(name) != slot {
                return Err(Error::Corrupt);
            }
            let root = self.rows.get(&slot_key(slot)).ok_or(Error::Corrupt)?;
            // Legacy data may inherit a v1 revision even after another stripe
            // promotes the root. Receipts always require an explicit stripe.
            if !self.rows.contains_key(&stripe_key(slot, stripe(name)))
                && (*kind != 2
                    || object::is_collection(Some(raw))
                    || State::root(Some(root.clone()))?.revision == 0)
            {
                return Err(Error::Corrupt);
            }
        }
        if remaining.values().any(|v| *v != (0, 0)) {
            return Err(Error::Corrupt);
        }
        for (slot, states) in metadata {
            let root = states.get(&slot_key(slot)).ok_or(Error::Corrupt)?;
            if states.len() > 1 && root.len() != 25 {
                return Err(Error::Corrupt);
            }
            Authority::decode(slot, states)?;
        }
        Ok(())
    }
}

impl Store {
    pub async fn export(&self) -> Result<Archive> {
        let client = self.client().await?;
        let ts = client.current_timestamp().await.map_err(unavailable)?;
        let version = ts.version();
        let mut snapshot = client.snapshot(ts, TransactionOptions::new_optimistic().read_only());
        let mut archive = Archive::default();
        let mut start = vec![1u8];
        let mut bytes = FRAMING;
        loop {
            let mut done = true;
            for KvPair(k, v) in snapshot
                .scan(start.clone()..vec![6u8], 8)
                .await
                .map_err(unavailable)?
            {
                let key: Vec<u8> = k.into();
                if key < start {
                    return Err(Error::Corrupt);
                }
                done = false;
                start = key.clone();
                start.push(0);
                if key.first() == Some(&5) && !archive.current_field(&key, &v)? {
                    continue;
                }
                bytes += 8 + key.len() + v.len();
                if archive.count() >= MAX_RECORDS || bytes > MAX_ARCHIVE_BYTES {
                    return Err(Error::ArchiveLimit);
                }
                archive.rows.insert(key, v);
            }
            #[cfg(feature = "fault-injection")]
            tikv_client::test_gate::pause("export_page").await;
            if done {
                break;
            }
        }
        check_snapshot(client, version).await?;
        archive.validate()?;
        Ok(archive)
    }

    /// Only for an offline, empty target. A shared pessimistic lock on the
    /// slot-zero root serializes even imports with disjoint key sets.
    pub async fn restore(&self, archive: Archive) -> Result<()> {
        archive.validate()?;
        let client = self.client().await?;
        let mut tx = begin(client).await?;
        let staged = async {
            let guard = slot_key(0);
            if tx
                .get_for_update(guard.clone())
                .await
                .map_err(unavailable)?
                .is_some()
            {
                return Err(Error::NotEmpty);
            }
            let ts = client.current_timestamp().await.map_err(unavailable)?;
            let version = ts.version();
            let mut view = client.snapshot(ts, TransactionOptions::new_optimistic().read_only());
            if view
                .scan_keys(vec![1u8]..vec![6u8], 1)
                .await
                .map_err(unavailable)?
                .next()
                .is_some()
            {
                return Err(Error::NotEmpty);
            }
            check_snapshot(client, version).await?;
            let keys: Vec<_> = archive
                .rows
                .keys()
                .filter(|k| **k != guard)
                .cloned()
                .collect();
            for chunk in keys.chunks(128) {
                if !tx
                    .batch_get_for_update(chunk.iter().cloned())
                    .await
                    .map_err(unavailable)?
                    .is_empty()
                {
                    return Err(Error::NotEmpty);
                }
            }
            if archive.rows.is_empty() {
                return Ok(false);
            }
            let changes = archive
                .rows
                .into_iter()
                .map(|(k, v)| Mutation::Put(k.into(), v))
                .collect();
            self.metrics.stage(&mut tx, changes)?;
            Ok(true)
        }
        .await;
        if staged == Ok(false) {
            return self.metrics.rollback(&mut tx).await;
        }
        finish(&self.metrics, tx, staged.map(|_| ())).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_legacy_and_reject_inconsistent_authority() {
        let mut file = Archive::default();
        let slot = key_slot(b"");
        let state = State {
            owner: Owner::default(),
            revision: 2,
        };
        let data = Record {
            expires: 11,
            value: vec![0, 255],
        }
        .encode();
        file.rows.insert(data_key(slot, b""), data);
        assert_eq!(file.validate(), Err(Error::Corrupt));
        file.rows.insert(slot_key(slot), state.encode());
        assert_eq!(Archive::decode(&file.encode()), Ok(file.clone()));
        let stripe = stripe_key(slot, stripe(b""));
        file.rows.insert(
            stripe.clone(),
            State {
                revision: 3,
                ..state
            }
            .encode(),
        );
        assert_eq!(file.validate(), Err(Error::Corrupt)); // unsealed
        file.rows.insert(slot_key(slot), state.encode_root());
        assert_eq!(file.validate(), Ok(()));
        file.rows.insert(stripe.clone(), state.encode());
        assert_eq!(file.validate(), Err(Error::Corrupt)); // no revision increase
        file.rows.insert(
            stripe,
            State {
                owner: Owner { id: 2, epoch: 2 },
                revision: 3,
            }
            .encode(),
        );
        assert_eq!(file.validate(), Err(Error::Corrupt));
    }
}
