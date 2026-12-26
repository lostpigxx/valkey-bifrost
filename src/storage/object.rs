//! A marker outside the legacy String length range. A valid String always
//! starts with an eight-byte deadline, even when the payload is empty.
use super::*;

pub(super) const LIST: &[u8] = b"BFL\x01";
pub(super) const ZSET: &[u8] = b"BFZ\x01";
pub(super) const SET: &[u8] = b"BFS\x01";
pub(super) const HASH: &[u8] = b"BFH\x01";
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Kind {
    Hash,
    Set,
    ZSet,
    List,
}
impl Kind {
    pub fn marker(self) -> &'static [u8] {
        match self {
            Self::Hash => HASH,
            Self::Set => SET,
            Self::ZSet => ZSET,
            Self::List => LIST,
        }
    }
    pub fn name(self) -> &'static str {
        match self {
            Self::Hash => "hash",
            Self::Set => "set",
            Self::ZSet => "zset",
            Self::List => "list",
        }
    }
}

pub(super) fn is_collection(data: Option<&[u8]>) -> bool {
    matches!(data, Some(HASH | SET | ZSET | LIST))
}

pub(super) const MAX_FIELDS: usize = 1024;
pub(super) const MAX_BYTES: usize = 4 * crate::protocol::MAX_VALUE;

pub(super) fn header_key(slot: u16, name: &[u8]) -> Vec<u8> {
    [&[4][..], &slot.to_be_bytes(), name].concat()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Header {
    pub kind: Kind,
    pub generation: u64,
    pub expires: u64,
    pub count: u32,
    pub bytes: u32,
}

impl Header {
    pub fn checked(raw: Option<&[u8]>, state: State, marker: Option<&[u8]>) -> Result<Self> {
        let h = Self::decode(raw, state)?;
        if marker != Some(h.kind.marker()) {
            return Err(Error::Corrupt);
        }
        Ok(h)
    }
    pub fn decode(raw: Option<&[u8]>, state: State) -> Result<Self> {
        let h = Self::parse(raw)?;
        if h.generation > state.revision {
            return Err(Error::Corrupt);
        }
        Ok(h)
    }
    pub fn parse(raw: Option<&[u8]>) -> Result<Self> {
        let (kind, bytes) = match raw.ok_or(Error::Corrupt)? {
            [b'L', bytes @ ..] if bytes.len() == 24 => (Kind::List, bytes),
            [b'Z', bytes @ ..] if bytes.len() == 24 => (Kind::ZSet, bytes),
            [b'S', bytes @ ..] if bytes.len() == 24 => (Kind::Set, bytes),
            bytes => (Kind::Hash, bytes),
        };
        let v: &[u8; 24] = bytes.try_into().map_err(|_| Error::Corrupt)?;
        let h = Self {
            kind,
            generation: u64::from_be_bytes(v[..8].try_into().unwrap()),
            expires: u64::from_be_bytes(v[8..16].try_into().unwrap()),
            count: u32::from_be_bytes(v[16..20].try_into().unwrap()),
            bytes: u32::from_be_bytes(v[20..].try_into().unwrap()),
        };
        if h.generation == 0
            || !(1..=MAX_FIELDS).contains(&(h.count as usize))
            || (h.kind == Kind::ZSet
                && !(8 * h.count as usize..=(8 + crate::protocol::MAX_FIELD) * h.count as usize)
                    .contains(&(h.bytes as usize)))
            || (matches!(h.kind, Kind::Set | Kind::List)
                && h.bytes as usize > h.count as usize * crate::protocol::MAX_FIELD)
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

use std::collections::BTreeMap;

pub(super) type Updates = BTreeMap<Vec<u8>, Option<Vec<u8>>>;

impl Header {
    pub fn encode(self) -> Vec<u8> {
        [
            if self.kind == Kind::List {
                &b"L"[..]
            } else if self.kind == Kind::ZSet {
                &b"Z"[..]
            } else if self.kind == Kind::Set {
                &b"S"[..]
            } else {
                &[]
            },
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

pub(super) fn field_range(slot: u16, name: &[u8], generation: u64) -> std::ops::Range<Vec<u8>> {
    let start = prefix(slot, name, generation);
    let mut end = start.clone();
    while end.last() == Some(&255) {
        end.pop();
    }
    *end.last_mut().unwrap() += 1;
    start..end
}

// Dense positions are exactly 0..count. Two equal values at different
// positions are distinct records, including two empty values.
pub(super) fn list_range(slot: u16, name: &[u8], generation: u64) -> std::ops::Range<Vec<u8>> {
    let mut range = field_range(slot, name, generation);
    range.start[0] = 7;
    range.end[0] = 7;
    range
}

pub(super) fn position_key(slot: u16, name: &[u8], generation: u64, index: usize) -> Vec<u8> {
    let mut k = prefix(slot, name, generation);
    k[0] = 7;
    k.extend_from_slice(&(index as u32).to_be_bytes());
    k
}

pub(super) fn position(raw: &[u8]) -> Result<usize> {
    let i = u32::from_be_bytes(raw.try_into().map_err(|_| Error::Corrupt)?) as usize;
    if i >= MAX_FIELDS {
        return Err(Error::Corrupt);
    }
    Ok(i)
}

pub(super) fn order_range(slot: u16, name: &[u8], generation: u64) -> std::ops::Range<Vec<u8>> {
    let mut range = field_range(slot, name, generation);
    range.start[0] = 6;
    range.end[0] = 6;
    range
}

pub(super) fn order_key(
    slot: u16,
    name: &[u8],
    generation: u64,
    score: crate::protocol::Score,
    member: &[u8],
) -> Vec<u8> {
    let mut key = prefix(slot, name, generation);
    key[0] = 6;
    key.extend_from_slice(&score.bytes());
    key.extend_from_slice(member);
    key
}

pub(super) fn field_key(req: &Request, generation: u64, field: &[u8]) -> Vec<u8> {
    let mut k = prefix(req.slot, &req.key, generation);
    k.extend_from_slice(field);
    k
}

pub(super) fn field_parts(key: &[u8]) -> Result<(&[u8], u64, &[u8])> {
    let [5..=7, _, _, hi, lo, body @ ..] = key else {
        return Err(Error::Corrupt);
    };
    let len = u16::from_be_bytes([*hi, *lo]) as usize;
    let (name, rest) = body.split_at_checked(len).ok_or(Error::Corrupt)?;
    let (version, field) = rest.split_at_checked(8).ok_or(Error::Corrupt)?;
    let generation = u64::from_be_bytes(version.try_into().unwrap());
    if key[0] == 7 {
        position(field)?;
    }
    let field = if key[0] == 6 {
        let (score, m) = field.split_at_checked(8).ok_or(Error::Corrupt)?;
        crate::protocol::Score::decode(score)?;
        m
    } else {
        field
    };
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
    let mut order = start.clone();
    order[0] = 6;
    let mut list = start.clone();
    list[0] = 7;
    db.retain(|k, _| !k.starts_with(&start) && !k.starts_with(&order) && !k.starts_with(&list));
}

pub(super) fn header(
    data: Option<&Vec<u8>>,
    raw: Option<&Vec<u8>>,
    state: State,
) -> Result<Option<Header>> {
    if is_collection(data.map(Vec::as_slice)) {
        Ok(Some(Header::checked(
            raw.map(Vec::as_slice),
            state,
            data.map(Vec::as_slice),
        )?))
    } else if raw.is_some() {
        Err(Error::Corrupt)
    } else {
        Ok(None)
    }
}

pub(super) fn generic_read(op: &Operation, h: Header, now: u64) -> Result<Reply> {
    if !h.live(now) {
        return visible(op, None, now);
    }
    match op {
        Operation::Type => Ok(Reply::Type(h.kind.name())),
        Operation::Exists => Ok(Reply::Number(1)),
        Operation::Ttl { .. } => visible(op, Some(h.expires.to_be_bytes().to_vec()), now),
        _ => Err(Error::WrongType),
    }
}

// Only generic operations may inspect a live collection via the String evaluator.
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
        if let Some(v) = result.value.replace(header.kind.marker().to_vec()) {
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
    fn list_positions_are_dense_and_framed() {
        let h = Header {
            kind: Kind::List,
            generation: u64::MAX,
            expires: 0,
            count: 1024,
            bytes: 1024,
        };
        assert_eq!(
            Header::checked(
                Some(&h.encode()),
                State {
                    revision: u64::MAX,
                    ..State::default()
                },
                Some(LIST)
            ),
            Ok(h)
        );
        assert!(Record::decode(LIST.to_vec()).is_err());
        assert_eq!(
            Header::parse(Some(
                &Header {
                    count: 1,
                    bytes: 1025,
                    ..h
                }
                .encode()
            )),
            Err(Error::Corrupt)
        );
        let name = b"l\0\xff";
        let range = list_range(9, name, h.generation);
        let mut last = range.start.clone();
        for i in 0..MAX_FIELDS {
            let k = position_key(9, name, h.generation, i);
            assert!(range.contains(&k) && k > last);
            assert!(!field_range(9, name, h.generation).contains(&k));
            let (n, g, raw) = field_parts(&k).unwrap();
            assert_eq!((n, g, position(raw).unwrap()), (&name[..], h.generation, i));
            last = k;
        }
        assert!(field_parts(&position_key(9, name, h.generation, 1024)).is_err());
        last.pop();
        assert!(field_parts(&last).is_err());
        assert!(!range.contains(&position_key(9, b"l\0", h.generation, 0)));
    }

    #[test]
    fn score_index_is_framed_and_ordered() {
        let h = Header {
            kind: Kind::ZSet,
            generation: u64::MAX,
            expires: 123,
            count: 1,
            bytes: 8,
        };
        assert_eq!(Header::parse(Some(&h.encode())), Ok(h));
        let key = |name: &[u8], m: &[u8]| {
            order_key(
                42,
                name,
                h.generation,
                crate::protocol::Score::new(0.).unwrap(),
                m,
            )
        };
        let range = order_range(42, b"k\0", h.generation);
        let first = key(b"k\0", b"");
        assert!(range.contains(&first));
        assert!(first < key(b"k\0", b"\xff"));
        assert!(!range.contains(&key(b"k", b"\0")));
        assert!(!range.contains(&key(b"k\0\0", b"")));
        assert!(!field_range(42, b"k\0", h.generation).contains(&first));
    }

    #[test]
    fn no_legacy_collision_or_unbound_header() {
        assert_eq!(Record::decode(HASH.to_vec()), Err(Error::Corrupt));
        let record = Record {
            expires: u64::MAX,
            value: HASH.to_vec(),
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
        assert_eq!(header.encode(), raw);
        assert_eq!(
            Header::checked(Some(&raw), state, Some(b"bad")),
            Err(Error::Corrupt)
        );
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
