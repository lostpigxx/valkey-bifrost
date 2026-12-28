//! Bounded offline restore. Validate every record before contacting the target.
//! A file includes portable Bifrost records at one timestamp, including expired
//! records. Local concurrency stamps expire on restore. Absolute deadlines do not.
use super::*;
pub mod shards;
use crate::protocol::key_slot;
use std::collections::BTreeMap;

const PROTECTED: &[u8; 8] = b"BFRST009";
const LEGACY: &[u8; 8] = b"BFRST001";
const VERSIONED: &[u8; 8] = b"BFRST008";
const CONDITIONS: &[u8; 8] = b"BFRST007";
const KEYS: &[u8; 8] = b"BFRST006";
const LISTS: &[u8; 8] = b"BFRST005";
const SORTED: &[u8; 8] = b"BFRST004";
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
        if self
            .rows
            .keys()
            .any(|k| matches!(k.as_slice(), [2, _, _, name @ ..] if protection::reserved(name)))
        {
            return PROTECTED;
        }
        if self
            .rows
            .iter()
            .any(|(k, v)| k.first() == Some(&3) && receipt::is_versioned(v))
        {
            return VERSIONED;
        }
        if self
            .rows
            .iter()
            .any(|(k, v)| k.first() == Some(&3) && receipt::is_compare(v))
        {
            return CONDITIONS;
        }
        if self
            .rows
            .iter()
            .any(|(k, v)| k.first() == Some(&3) && receipt::is_keys(v))
        {
            return KEYS;
        }
        if self.rows.iter().any(|(k, v)| {
            matches!(k.first(), Some(7))
                || (k.first() == Some(&2) && v == object::LIST)
                || (k.first() == Some(&3) && receipt::is_list(v))
        }) {
            return LISTS;
        }
        if self.rows.iter().any(|(k, v)| {
            matches!(k.first(), Some(6))
                || (k.first() == Some(&2) && v == object::ZSET)
                || (k.first() == Some(&3) && receipt::is_score(v))
        }) {
            return SORTED;
        }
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
        let (name, generation, field) = object::field_parts(key)?;
        let slot = u16::from_be_bytes([key[1], key[2]]);
        if slot != key_slot(name) || raw.len() > crate::protocol::MAX_VALUE {
            return Err(Error::Corrupt);
        }
        if key[0] == 6 && !raw.is_empty() || key[0] == 7 && raw.len() > crate::protocol::MAX_FIELD {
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
            if generation == h.generation {
                match (h.kind, key[0]) {
                    // Keys are unique. Exactly count records with positions
                    // in 0..count imply a dense list with no gaps.
                    (object::Kind::List, 7) if object::position(field)? < h.count as usize => {}
                    (object::Kind::List, _) | (_, 7) => return Err(Error::Corrupt),
                    (object::Kind::ZSet, 5) => {
                        crate::protocol::Score::decode(raw)?;
                    }
                    (object::Kind::ZSet, 6) => {}
                    (_, 6) => return Err(Error::Corrupt),
                    (object::Kind::Set, _) if !raw.is_empty() => return Err(Error::Corrupt),
                    _ => {}
                }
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
                6 => {
                    let (name, generation, member) = object::field_parts(key)?;
                    if !self.current_field(key, raw)? {
                        return Err(Error::Corrupt);
                    }
                    let mut forward = object::prefix(slot, name, generation);
                    let score = &key[forward.len()..forward.len() + 8];
                    forward.extend_from_slice(member);
                    if self.rows.get(&forward).map(Vec::as_slice) != Some(score) {
                        return Err(Error::Corrupt);
                    }
                    name
                }
                5 | 7 => {
                    let (name, generation, field) = object::field_parts(key)?;
                    if !self.current_field(key, raw)? {
                        return Err(Error::Corrupt);
                    }
                    if self.rows.get(&data_key(slot, name)).map(Vec::as_slice) == Some(object::ZSET)
                    {
                        let reverse = object::order_key(
                            slot,
                            name,
                            generation,
                            crate::protocol::Score::decode(raw)?,
                            field,
                        );
                        if self.rows.get(&reverse).map(Vec::as_slice) != Some(&[]) {
                            return Err(Error::Corrupt);
                        }
                    }
                    let (count, bytes) = remaining
                        .get_mut(&object::header_key(slot, name))
                        .ok_or(Error::Corrupt)?;
                    *count = count.checked_sub(1).ok_or(Error::Corrupt)?;
                    *bytes = bytes
                        .checked_sub(if *kind == 7 {
                            raw.len()
                        } else {
                            field.len() + raw.len()
                        })
                        .ok_or(Error::Corrupt)?;
                    name
                }
                _ => sweep::entry(key, raw)?.0,
            };
            if name.len() > crate::protocol::MAX_KEY || key_slot(name) != slot {
                return Err(Error::Corrupt);
            }
            if protection::reserved(name) {
                let marker = protection::marker_name(name)?;
                let current = self
                    .rows
                    .get(&data_key(slot, &marker))
                    .ok_or(Error::Corrupt)?;
                match kind {
                    2 if !object::is_collection(Some(raw)) => {}
                    3 => receipt::validate_protected(raw, name, current)?,
                    _ => return Err(Error::Corrupt),
                }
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
        Ok(self.scan_namespace(None, None).await?.0)
    }

    /// Audit one slot at one timestamp. No sweep, repair or revision update.
    pub async fn check(&self, slot: u16) -> Result<(usize, usize)> {
        self.status(slot).await?.check(self.owner)?;
        let (archive, retired) = self.scan_namespace(Some(slot), None).await?;
        Ok((archive.count(), retired))
    }

    async fn scan_namespace(
        &self,
        slot: Option<u16>,
        source: Option<(u64, u64)>,
    ) -> Result<(Archive, usize)> {
        let client = self.client().await?;
        let now = client.current_timestamp().await.map_err(unavailable)?;
        let ts = if let Some((cluster, version)) = source {
            if cluster != client.cluster_id().await || version == 0 || version > now.version() {
                return Err(Error::Corrupt);
            }
            check_snapshot(client, version).await?;
            tikv_client::Timestamp::from_version(version)
        } else {
            now
        };
        let version = ts.version();
        let mut snapshot = client.snapshot(ts, TransactionOptions::new_optimistic().read_only());
        let mut archive = Archive::default();
        let mut bytes = FRAMING;
        let mut retired = 0;
        let ranges = match slot {
            Some(slot) => (1..=8)
                .map(|kind| (sweep::prefix(kind, slot), sweep::prefix(kind, slot + 1)))
                .collect::<Vec<_>>(),
            None => vec![(vec![1], vec![9])],
        };
        if slot.is_some() {
            let local = snapshot.get(vec![8u8]).await.map_err(unavailable)?;
            stamp::incarnation(local.as_ref())?;
        }
        for (mut start, end) in ranges {
            loop {
                let mut done = true;
                for KvPair(k, v) in snapshot
                    .scan(start.clone()..end.clone(), 8)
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
                    // Imported records receive a new token namespace. Validate
                    // source watermarks here without transporting old identities.
                    if key.first() == Some(&8) {
                        if key.len() == 1 {
                            stamp::incarnation(Some(&v))?;
                        } else {
                            let [8, hi, lo, name @ ..] = key.as_slice() else {
                                return Err(Error::Corrupt);
                            };
                            let s = u16::from_be_bytes([*hi, *lo]);
                            if name.len() > crate::protocol::MAX_KEY || key_slot(name) != s {
                                return Err(Error::Corrupt);
                            }
                            let state = State::decode(
                                archive.rows.get(&stripe_key(s, stripe(name))).cloned(),
                            )?;
                            stamp::revision(Some(&v), state)?;
                        }
                        continue;
                    }
                    if matches!(key.first(), Some(5..=7)) && !archive.current_field(&key, &v)? {
                        retired += 1;
                        continue;
                    }
                    bytes += 8 + key.len() + v.len();
                    if source.is_some() {
                        if archive.count() >= shards::ROWS || bytes > shards::BYTES {
                            return Err(Error::ShardLimit);
                        }
                    } else if archive.count() >= MAX_RECORDS || bytes > MAX_ARCHIVE_BYTES {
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
            if let Some(slot) = slot {
                State::root(archive.rows.get(&slot_key(slot)).cloned())?.check(self.owner)?;
            }
        }
        check_snapshot(client, version).await?;
        archive.validate()?;
        Ok((archive, retired))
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
            let previous = tx.get_for_update(vec![8u8]).await.map_err(unavailable)?;
            let ts = client.current_timestamp().await.map_err(unavailable)?;
            let version = ts.version();
            if stamp::incarnation(previous.as_ref())? >= version {
                return Err(Error::Corrupt);
            }
            let mut view = client.snapshot(ts, TransactionOptions::new_optimistic().read_only());
            if view
                .scan_keys(vec![1u8]..vec![8u8], 1)
                .await
                .map_err(unavailable)?
                .next()
                .is_some()
            {
                return Err(Error::NotEmpty);
            }
            if view
                .scan_keys(vec![8u8, 0]..vec![9], 1)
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
            // Even an empty archive invalidates a token for a missing key.
            let changes = archive
                .rows
                .into_iter()
                .map(|(k, v)| Mutation::Put(k.into(), v))
                .chain(std::iter::once(Mutation::Put(
                    vec![8u8].into(),
                    version.to_be_bytes().to_vec(),
                )))
                .collect();
            self.metrics.stage(&mut tx, changes)
        }
        .await;
        finish(&self.metrics, tx, staged).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "requires isolated TiKV via tests/stack.py"]
    async fn audit_missing_or_orphan_index_is_read_only() {
        let pd = std::env::var("BIFROST_TEST_PD").unwrap();
        let store = Store::tikv(vec![pd], Owner::default());
        let name = b"{p7-corrupt}z";
        let slot = key_slot(name);
        assert_eq!(store.check(slot).await, Ok((0, 0)));
        store
            .execute(Request::parse(slot, &[b"BR.ZADD", name, b"2", b"m"]).unwrap())
            .await
            .unwrap();
        let baseline = store.check(slot).await.unwrap();
        let state = store.status(slot).await.unwrap();
        let client = store.client().await.unwrap();
        let key =
            |n| object::order_key(slot, name, 1, crate::protocol::Score::new(n).unwrap(), b"m");
        for (score, add, valid) in [
            (2., false, false),
            (2., true, true),
            (3., true, false),
            (3., false, true),
        ] {
            let mut tx = begin(client).await.unwrap();
            let k = key(score);
            assert_eq!(tx.get_for_update(k.clone()).await.unwrap().is_none(), add);
            if add {
                tx.put(k, vec![]).await.unwrap();
            } else {
                tx.delete(k).await.unwrap();
            }
            confirmed(tx.commit().await).unwrap();
            let expected = if valid {
                Ok(baseline)
            } else {
                Err(Error::Corrupt)
            };
            assert_eq!(store.check(slot).await, expected);
            assert_eq!(store.check(slot).await, expected);
            assert_eq!(store.status(slot).await.unwrap(), state);
        }
    }

    #[tokio::test]
    #[ignore = "requires isolated TiKV via tests/stack.py"]
    async fn audit_list_gap_is_read_only() {
        let pd = std::env::var("BIFROST_TEST_PD").unwrap();
        let store = Store::tikv(vec![pd], Owner::default());
        let name = b"{p8-corrupt}l";
        let slot = key_slot(name);
        assert_eq!(store.check(slot).await, Ok((0, 0)));
        store
            .execute(Request::parse(slot, &[b"BR.RPUSH", name, b"a", b"", b"a"]).unwrap())
            .await
            .unwrap();
        let baseline = store.check(slot).await.unwrap();
        let state = store.status(slot).await.unwrap();
        let client = store.client().await.unwrap();
        for (from, to, valid) in [(1, 3, false), (3, 1, true)] {
            // Move an empty element without changing total bytes or row count.
            let src = object::position_key(slot, name, 1, from);
            let dst = object::position_key(slot, name, 1, to);
            let mut tx = begin(client).await.unwrap();
            assert_eq!(tx.get_for_update(src.clone()).await.unwrap(), Some(vec![]));
            assert_eq!(tx.get_for_update(dst.clone()).await.unwrap(), None);
            tx.delete(src).await.unwrap();
            tx.put(dst, vec![]).await.unwrap();
            confirmed(tx.commit().await).unwrap();
            let expected = if valid {
                Ok(baseline)
            } else {
                Err(Error::Corrupt)
            };
            assert_eq!(store.check(slot).await, expected);
            assert_eq!(store.check(slot).await, expected);
            assert_eq!(store.status(slot).await.unwrap(), state);
            let read = store
                .execute(Request::parse(slot, &[b"BR.LRANGE", name, b"0", b"-1"]).unwrap())
                .await;
            assert_eq!(read.is_ok(), valid);
        }
    }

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
