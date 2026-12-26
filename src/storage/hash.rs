//! A marker outside the legacy String length range. A valid String always
//! starts with an eight-byte deadline, even when the payload is empty.
use super::*;

pub(super) const MARKER: &[u8] = b"BFH\x01";
pub(super) const MAX_FIELDS: usize = 1024;
pub(super) const MAX_BYTES: usize = 4 * crate::protocol::MAX_VALUE;

pub(super) fn header_key(slot: u16, name: &[u8]) -> Vec<u8> {
    [&[4][..], &slot.to_be_bytes(), name].concat()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Header {
    pub generation: u64,
    pub expires: u64,
    pub count: u32,
    pub bytes: u32,
}

impl Header {
    pub fn decode(raw: Option<&[u8]>, state: State) -> Result<Self> {
        let h = Self::parse(raw)?;
        if h.generation > state.revision {
            return Err(Error::Corrupt);
        }
        Ok(h)
    }
    pub fn parse(raw: Option<&[u8]>) -> Result<Self> {
        let v: &[u8; 24] = raw
            .ok_or(Error::Corrupt)?
            .try_into()
            .map_err(|_| Error::Corrupt)?;
        let h = Self {
            generation: u64::from_be_bytes(v[..8].try_into().unwrap()),
            expires: u64::from_be_bytes(v[8..16].try_into().unwrap()),
            count: u32::from_be_bytes(v[16..20].try_into().unwrap()),
            bytes: u32::from_be_bytes(v[20..].try_into().unwrap()),
        };
        if h.generation == 0
            || !(1..=MAX_FIELDS).contains(&(h.count as usize))
            || h.bytes as usize > MAX_BYTES
        {
            return Err(Error::Corrupt);
        }
        Ok(h)
    }

    pub fn live(self, now: u64) -> bool {
        self.expires == 0 || self.expires > now
    }
}

use crate::protocol::{HashOp, MAX_VALUE};
use std::collections::BTreeMap;

pub(super) type Updates = BTreeMap<Vec<u8>, Option<Vec<u8>>>;

impl Header {
    pub fn encode(self) -> Vec<u8> {
        [
            &self.generation.to_be_bytes()[..],
            &self.expires.to_be_bytes(),
            &self.count.to_be_bytes(),
            &self.bytes.to_be_bytes(),
        ]
        .concat()
    }
}

pub(super) fn prefix(slot: u16, name: &[u8], generation: u64) -> Vec<u8> {
    [
        &[5][..],
        &slot.to_be_bytes(),
        &(name.len() as u16).to_be_bytes(),
        name,
        &generation.to_be_bytes(),
    ]
    .concat()
}

pub(super) fn field_key(req: &Request, generation: u64, field: &[u8]) -> Vec<u8> {
    let mut k = prefix(req.slot, &req.key, generation);
    k.extend_from_slice(field);
    k
}

pub(super) fn field_parts(key: &[u8]) -> Result<(&[u8], u64, &[u8])> {
    let [5, _, _, hi, lo, body @ ..] = key else {
        return Err(Error::Corrupt);
    };
    let len = u16::from_be_bytes([*hi, *lo]) as usize;
    let (name, rest) = body.split_at_checked(len).ok_or(Error::Corrupt)?;
    let (version, field) = rest.split_at_checked(8).ok_or(Error::Corrupt)?;
    let generation = u64::from_be_bytes(version.try_into().unwrap());
    if len > crate::protocol::MAX_KEY || field.len() > crate::protocol::MAX_FIELD || generation == 0
    {
        return Err(Error::Corrupt);
    }
    Ok((name, generation, field))
}

// The memory backend owns the entire map, so retirement is synchronous.
pub(super) fn discard_fields(db: &mut Map, slot: u16, name: &[u8]) {
    let mut start = prefix(slot, name, 0);
    start.truncate(start.len() - 8);
    db.retain(|k, _| !k.starts_with(&start));
}

fn header(data: Option<&Vec<u8>>, raw: Option<&Vec<u8>>, state: State) -> Result<Option<Header>> {
    if data.map(Vec::as_slice) == Some(MARKER) {
        Ok(Some(Header::decode(raw.map(Vec::as_slice), state)?))
    } else if raw.is_some() {
        Err(Error::Corrupt)
    } else {
        Ok(None)
    }
}

fn live(data: Option<&Vec<u8>>, h: Option<Header>, now: u64) -> Result<Option<Header>> {
    if h.is_none() {
        if let Some(raw) = data {
            if Record::decode(raw.clone())?.live(now) {
                return Err(Error::WrongType);
            }
        }
    }
    Ok(h.filter(|h| h.live(now)))
}

fn enumerate(req: &Request, h: Option<Header>, values: &Map) -> Result<BTreeMap<Vec<u8>, Vec<u8>>> {
    let mut fields = BTreeMap::new();
    let Some(h) = h else {
        return Ok(fields);
    };
    let start = prefix(req.slot, &req.key, h.generation);
    let mut bytes = 0;
    for (k, v) in values {
        if let Some(f) = k.strip_prefix(start.as_slice()) {
            if f.len() > crate::protocol::MAX_FIELD || v.len() > MAX_VALUE {
                return Err(Error::Corrupt);
            }
            bytes += f.len() + v.len();
            fields.insert(f.to_vec(), v.clone());
        }
    }
    if fields.len() != h.count as usize || bytes != h.bytes as usize {
        return Err(Error::Corrupt);
    }
    Ok(fields)
}

fn read(
    req: &Request,
    op: &HashOp,
    h: Option<Header>,
    values: &Map,
    state: State,
) -> Result<Reply> {
    let get = |f: &[u8]| h.and_then(|v| values.get(&field_key(req, v.generation, f)));
    match op {
        HashOp::Get(f) => Ok(Reply::Value(get(f).cloned())),
        HashOp::Scan(scan) => {
            let fields = enumerate(req, h, values)?;
            // Opaque decimal cursor. Authorize every page independently.
            let stamp =
                ((crc32fast::hash(&req.key) as u128) << 80) | ((state.revision as u128) << 16);
            let offset = (scan.cursor & 0xffff) as usize;
            if scan.cursor != 0
                && (scan.cursor != stamp | offset as u128 || offset == 0 || offset >= fields.len())
            {
                return Err(Error::StaleCursor);
            }
            let next = offset + scan.count;
            let cursor = if next < fields.len() {
                stamp | next as u128
            } else {
                0
            };
            let mut out = Vec::new();
            for (f, v) in fields.into_iter().skip(offset).take(scan.count) {
                if scan.matches(&f) {
                    out.push(f);
                    if !scan.names_only {
                        out.push(v);
                    }
                }
            }
            Ok(Reply::Scan(cursor.to_string().into_bytes(), out))
        }
        HashOp::Many(fields) => Ok(Reply::Values(
            fields.iter().map(|f| get(f).cloned()).collect(),
        )),
        HashOp::All => Ok(Reply::Map(enumerate(req, h, values)?.into_iter().collect())),
        HashOp::Keys => Ok(Reply::Values(
            enumerate(req, h, values)?.into_keys().map(Some).collect(),
        )),
        HashOp::Values => Ok(Reply::Values(
            enumerate(req, h, values)?.into_values().map(Some).collect(),
        )),
        HashOp::Exists(f) => Ok(Reply::Number(i64::from(get(f).is_some()))),
        HashOp::StrLen(f) => Ok(Reply::Number(get(f).map_or(0, Vec::len) as i64)),
        HashOp::Len => Ok(Reply::Number(h.map_or(0, |h| h.count as i64))),
        _ => Err(Error::Arguments),
    }
}

impl Store {
    pub(super) async fn read_hash(
        &self,
        req: &Request,
        op: &HashOp,
        state: State,
        data: Option<&Vec<u8>>,
        now: u64,
        mut snapshot: tikv_client::Snapshot,
    ) -> Result<Reply> {
        let raw = snapshot
            .get(header_key(req.slot, &req.key))
            .await
            .map_err(unavailable)?;
        let h = live(data, header(data, raw.as_ref(), state)?, now)?;
        if let (Some(cache), HashOp::Get(f), Some(h)) = (&self.cache, op, h) {
            // Only an authorized, live header may name a cache entry. Its
            // generation and the complete binary field are part of the key.
            let key = field_key(req, h.generation, f);
            return cache
                .read(&key, state, now, async {
                    #[cfg(feature = "fault-injection")]
                    tikv_client::test_gate::pause("hash_fill").await;
                    let value = snapshot.get(key.clone()).await.map_err(unavailable)?;
                    Ok(value.map(|value| {
                        Record {
                            expires: h.expires,
                            value,
                        }
                        .encode()
                    }))
                })
                .await;
        }
        let mut values = Map::new();
        if let Some(h) = h {
            let keys: std::collections::BTreeSet<_> = op
                .fields()
                .into_iter()
                .map(|f| field_key(req, h.generation, f))
                .collect();
            if op.enumerate() {
                let start = prefix(req.slot, &req.key, h.generation);
                let mut end = start.clone();
                while end.last() == Some(&255) {
                    end.pop();
                }
                *end.last_mut().unwrap() += 1;
                values = by_key(
                    snapshot
                        .scan(start..end, MAX_FIELDS as u32 + 1)
                        .await
                        .map_err(unavailable)?,
                );
            } else if !keys.is_empty() {
                values = by_key(snapshot.batch_get(keys).await.map_err(unavailable)?);
            }
        }
        read(req, op, h, &values, state)
    }
}

// Compute the complete mutation set before modifying either backend.
fn change(
    req: &Request,
    op: &HashOp,
    mut state: State,
    old: Option<Header>,
    values: &Map,
) -> Result<(Reply, Updates)> {
    let mut changes = Updates::new();
    let next = state.revision.checked_add(1).ok_or(Error::Overflow)?;
    let mut h = old.unwrap_or(Header {
        generation: next,
        expires: 0,
        count: 0,
        bytes: 0,
    });
    let mut affected = 0;
    let mut count = h.count as i64;
    let mut bytes = h.bytes as i64;
    for f in op.fields() {
        let key = field_key(req, h.generation, f);
        let current = values.get(&key);
        if old.is_none() && current.is_some() {
            return Err(Error::Corrupt);
        }
        let replacement = match op {
            HashOp::Increment(_, delta, id) => {
                let n = current.map(|v| integer(v)).transpose()?.unwrap_or(0);
                affected = n.checked_add(*delta).ok_or(Error::Overflow)?;
                if let Some(id) = id {
                    let mut raw = receipt::encode(*delta, &Ok(Reply::Number(affected)))?;
                    raw.extend((f.len() as u16).to_be_bytes());
                    raw.extend(f);
                    changes.insert(receipt::key(req.slot, &req.key, id), Some(raw));
                }
                Some(affected.to_string().into_bytes())
            }
            HashOp::Set(pairs, nx) => {
                if *nx && current.is_some() {
                    continue;
                }
                affected += i64::from(current.is_none());
                Some(pairs[f].clone())
            }
            HashOp::Delete(_) => {
                if current.is_none() {
                    continue;
                }
                affected += 1;
                None
            }
            _ => return Err(Error::Arguments),
        };
        if let Some(v) = current {
            if v.len() > MAX_VALUE {
                return Err(Error::Corrupt);
            }
            count -= 1;
            bytes -= (f.len() + v.len()) as i64;
        }
        if let Some(v) = &replacement {
            count += 1;
            bytes += (f.len() + v.len()) as i64;
        }
        changes.insert(key, replacement);
    }
    if changes.is_empty() {
        return Ok((Reply::Number(0), changes));
    }
    if count < 0 || bytes < 0 || (count == 0 && bytes != 0) {
        return Err(Error::Corrupt);
    }
    if count > MAX_FIELDS as i64 || bytes > MAX_BYTES as i64 {
        return Err(Error::TooLarge);
    }
    h.count = count as u32;
    h.bytes = bytes as u32;
    state.revision = next;
    changes.insert(stripe_key(req.slot, stripe(&req.key)), Some(state.encode()));
    changes.insert(
        data_key(req.slot, &req.key),
        (count > 0).then(|| MARKER.to_vec()),
    );
    changes.insert(
        header_key(req.slot, &req.key),
        (count > 0).then(|| h.encode()),
    );
    Ok((Reply::Number(affected), changes))
}

pub(super) fn memory(
    db: &mut Map,
    req: &Request,
    op: &HashOp,
    state: State,
    now: u64,
) -> Result<Reply> {
    let data = db.get(&data_key(req.slot, &req.key));
    if let Some((key, _)) = receipt::write_key(req) {
        if let Some(reply) = receipt::lookup(&req.op, db.get(&key).map(Vec::as_slice), now)? {
            return Ok(reply);
        }
    }
    let h = live(
        data,
        header(data, db.get(&header_key(req.slot, &req.key)), state)?,
        now,
    )?;
    if op.is_read() {
        return read(req, op, h, db, state);
    }
    let (reply, changes) = change(req, op, state, h, db)?;
    if h.is_none() && !changes.is_empty() && data.map(Vec::as_slice) == Some(MARKER) {
        discard_fields(db, req.slot, &req.key);
    }
    for (k, value) in changes {
        if let Some(v) = value {
            db.insert(k, v);
        } else {
            db.remove(&k);
        }
    }
    Ok(reply)
}

pub(super) async fn write(
    client: &TransactionClient,
    tx: &mut Transaction,
    req: &Request,
    op: &HashOp,
    state: State,
    data: Option<Vec<u8>>,
) -> Result<(Reply, Updates)> {
    let raw = tx
        .get_for_update(header_key(req.slot, &req.key))
        .await
        .map_err(unavailable)?;
    let h = header(data.as_ref(), raw.as_ref(), state)?;
    // Lock both possible generations for a TTL-bearing object. Its TTL may
    // elapse during the wait. Decide which one is current only after locking.
    let mut keys = Vec::new();
    for f in op.fields() {
        if let Some(h) = h {
            keys.push(field_key(req, h.generation, f));
        }
        if h.is_none_or(|v| v.expires != 0) {
            keys.push(field_key(
                req,
                state.revision.checked_add(1).ok_or(Error::Overflow)?,
                f,
            ));
        }
    }
    let receipt_key = receipt::write_key(req);
    if let Some((k, _)) = &receipt_key {
        keys.push(k.clone());
    }
    keys.sort_unstable();
    let values = by_key(tx.batch_get_for_update(keys).await.map_err(unavailable)?);
    let now = client
        .current_timestamp()
        .await
        .map_err(unavailable)?
        .physical as u64;
    if let Some((k, _)) = &receipt_key {
        if let Some(reply) = receipt::lookup(&req.op, values.get(k).map(Vec::as_slice), now)? {
            return Ok((reply, Updates::new()));
        }
    }
    let h = live(data.as_ref(), h, now)?;
    change(req, op, state, h, &values)
}

pub(super) fn generic_read(op: &Operation, h: Header, now: u64) -> Result<Reply> {
    if !h.live(now) {
        return visible(op, None, now);
    }
    match op {
        Operation::Type => Ok(Reply::Type("hash")),
        Operation::Exists => Ok(Reply::Number(1)),
        Operation::Ttl { .. } => visible(op, Some(h.expires.to_be_bytes().to_vec()), now),
        _ => Err(Error::WrongType),
    }
}

// Only generic operations may inspect a live Hash via the String evaluator.
// Supply its deadline without ever interpreting a field as the String value.
pub(super) fn apply_any(
    op: Operation,
    followers: impl Iterator<Item = i64>,
    state: &mut State,
    raw: Option<Vec<u8>>,
    h: Option<Header>,
    now: u64,
) -> Result<(Changes, Option<Header>)> {
    let Some(mut header) = h else {
        return Ok((apply(op, followers, state, raw, now)?, None));
    };
    let ttl_only = matches!(op, Operation::Expire(_) | Operation::Persist);
    if header.live(now) && !ttl_only && !matches!(op, Operation::Set(..) | Operation::Del) {
        return Err(Error::WrongType);
    }
    let mut result = apply(
        op,
        followers,
        state,
        Some(header.expires.to_be_bytes().to_vec()),
        now,
    )?;
    if ttl_only && result.changed {
        if let Some(v) = result.value.replace(MARKER.to_vec()) {
            header.expires = Record::decode(v)?.expires;
            return Ok((result, Some(header)));
        }
        result.value = None;
    }
    Ok((result, None))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_legacy_collision_or_unbound_header() {
        assert_eq!(Record::decode(MARKER.to_vec()), Err(Error::Corrupt));
        let record = Record {
            expires: u64::MAX,
            value: MARKER.to_vec(),
        };
        assert_eq!(Record::decode(record.encode()).unwrap(), record);
        let state = State {
            revision: 3,
            ..State::default()
        };
        let mut raw = [0u8; 24];
        raw[7] = 3;
        raw[15] = 10;
        raw[19] = 1;
        let header = Header::decode(Some(&raw), state).unwrap();
        assert!(header.live(9));
        assert!(!header.live(10));
        assert_eq!(Header::decode(None, state), Err(Error::Corrupt));
        assert_eq!(
            Header::decode(Some(&raw), State::default()),
            Err(Error::Corrupt)
        );
        raw[19] = 0;
        assert_eq!(Header::decode(Some(&raw), state), Err(Error::Corrupt));
    }
}
