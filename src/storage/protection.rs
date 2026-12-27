//! The prefix is part of the logical key. There is no process-local switch
//! that a restart, cache entry or slot handoff could silently disable.
use super::*;
use crate::protocol::{Action, Compare, CompareForm, Expiry, KeyOp, ListOp, SetOp, ZOp};

const TAG: &[u8] = b"{bfq20:";
const MARKER: &[u8] = b"dataset18";

pub(super) fn reserved(key: &[u8]) -> bool {
    key.starts_with(TAG)
}

fn namespace(key: &[u8]) -> Result<&[u8]> {
    let tag = key.strip_prefix(TAG).ok_or(Error::Protected)?;
    let n = tag
        .iter()
        .position(|b| *b == b'}')
        .ok_or(Error::Protected)?;
    if !(2..=256).contains(&n)
        || n % 2 != 0
        || !tag[..n]
            .iter()
            .all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f'))
        || tag.get(n + 1) != Some(&b':')
        || tag.len() <= n + 2
    {
        return Err(Error::Protected);
    }
    Ok(&key[..TAG.len() + n + 2])
}

// Check every operand of a mutating command before any lane can combine
// requests. A source, destination or CHECK dependency in another namespace
// would let a multi-key command cross a protection boundary.
pub(super) fn admit(req: &Request) -> Result<()> {
    if req.is_read() {
        return Ok(());
    }
    let multiple = |keys: &[Vec<u8>]| keys.iter().any(|k| reserved(k));
    let extra = match &req.op {
        Operation::Compare(op, id) => {
            if !op.terms.iter().any(|t| reserved(&t.name)) {
                return Ok(());
            }
            if id.is_none() {
                return Err(Error::Protected);
            }
            return guarded(&req.key, op);
        }
        Operation::MSet(map) => map.keys().any(|k| reserved(k)),
        Operation::Keys(op, _) => match op {
            KeyOp::Delete(keys) => multiple(keys),
            KeyOp::SetAbsent(pairs) => pairs.iter().any(|(k, _)| reserved(k)),
            KeyOp::Transfer { dest, .. } => reserved(dest),
        },
        Operation::Members(SetOp::Move { dest, .. })
        | Operation::List(ListOp::Move { dest, .. }, _) => reserved(dest),
        Operation::Members(SetOp::Store(_, keys)) => multiple(keys),
        Operation::Sorted(ZOp::Combine(calc)) => multiple(&calc.keys),
        _ => false,
    };
    if extra || reserved(&req.key) {
        return Err(Error::Protected);
    }
    Ok(())
}

fn guarded(key: &[u8], op: &Compare) -> Result<()> {
    let ns = namespace(key)?;
    let last = op.terms.last().ok_or(Error::Protected)?;
    if op.form != CompareForm::ApplyVersioned
        || last.name.strip_prefix(ns) != Some(MARKER)
        || !op
            .terms
            .iter()
            .all(|t| t.name.starts_with(ns) && t.name.len() > ns.len())
    {
        return Err(Error::Protected);
    }
    proposed(op).map(|_| ())
}

pub(super) fn marker_name(name: &[u8]) -> Result<Vec<u8>> {
    let prefix = namespace(name).map_err(|_| Error::Corrupt)?;
    Ok([prefix, MARKER].concat())
}

// Validate on the maintenance path as well. An invalid TTL on a protected
// marker must never turn into a request to erase its identity during sweep.
pub(super) fn check_value(name: &[u8], raw: &[u8]) -> Result<()> {
    if reserved(name) && marker_name(name)? == name {
        stored(raw)?;
    }
    Ok(())
}

pub(super) fn check_receipt(
    name: &[u8],
    op: &Compare,
    current: &[u8],
    success: bool,
) -> Result<()> {
    guarded(name, op).map_err(|_| Error::Corrupt)?;
    let observed = stored(current)?;
    if success {
        let committed = proposed(op).map_err(|_| Error::Corrupt)?;
        if committed.dataset != observed.dataset
            || committed.generation > observed.generation
            || committed.revision > observed.revision
            || (committed.revision == observed.revision && committed != observed)
        {
            return Err(Error::Corrupt);
        }
    }
    Ok(())
}

// DS18 mirrors clients/python/bifrost_dataset.py. Never take ownership of
// an arbitrary existing value, even if a caller presents its current V1.
#[derive(Debug, Eq, PartialEq)]
struct Stamp<'a> {
    dataset: &'a [u8],
    generation: u64,
    revision: u64,
    nonce: &'a [u8],
}

fn decode(raw: &[u8]) -> Result<Stamp<'_>> {
    if raw.len() != 56
        || &raw[..4] != b"DS18"
        || raw[52..] != crc32fast::hash(&raw[..52]).to_be_bytes()
    {
        return Err(Error::Corrupt);
    }
    let generation = u64::from_be_bytes(raw[20..28].try_into().unwrap());
    let revision = u64::from_be_bytes(raw[28..36].try_into().unwrap());
    if generation == 0 || revision == u64::MAX || generation > revision + 1 {
        return Err(Error::Corrupt);
    }
    Ok(Stamp {
        dataset: &raw[4..20],
        generation,
        revision,
        nonce: &raw[36..52],
    })
}

fn proposed(op: &Compare) -> Result<Stamp<'_>> {
    match &op.terms.last().ok_or(Error::Protected)?.action {
        Action::Put(bytes, Expiry::Permanent) => decode(bytes).map_err(|_| Error::Protected),
        _ => Err(Error::Protected),
    }
}

fn stored(bytes: &[u8]) -> Result<Stamp<'_>> {
    if bytes.get(..8) != Some(&[0; 8]) {
        return Err(Error::Corrupt);
    }
    decode(&bytes[8..])
}

// Called after receipt lookup and owner checks, on the same locked current
// view that supplies the comparison tokens. Stale versions remain a normal
// conditional conflict. No caller may create a receipt in an empty namespace
// by submitting a conflict before enrollment.
pub(super) fn transition(req: &Request, op: &Compare, view: &Map, matches: bool) -> Result<()> {
    if !reserved(&req.key) {
        return Ok(());
    }
    let last = op.terms.last().ok_or(Error::Protected)?;
    let raw = view.get(&data_key(req.slot, &last.name));
    let next = proposed(op)?;
    let alone = op.terms.len() == 1;
    let valid = if let Some(bytes) = raw {
        let old = stored(bytes)?;
        !matches
            || (old.dataset == next.dataset
                && old.nonce != next.nonce
                && next.revision == old.revision + 1
                && old.generation.checked_add(u64::from(alone)) == Some(next.generation))
    } else {
        matches && alone && last.version.revision == 0 && next.generation == 1 && next.revision == 0
    };
    if !valid {
        return Err(Error::Protected);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::key_slot;

    fn stamp(generation: u64, revision: u64) -> Vec<u8> {
        let mut bytes = b"DS18".to_vec();
        bytes.extend_from_slice(&[0xff; 16]);
        bytes.extend_from_slice(&generation.to_be_bytes());
        bytes.extend_from_slice(&revision.to_be_bytes());
        bytes.extend_from_slice(&[0; 16]);
        bytes.extend_from_slice(&crc32fast::hash(&bytes).to_be_bytes());
        bytes
    }

    #[test]
    fn require_canonical_dataset_and_namespace() {
        let mut bytes = stamp(5, 4);
        assert_eq!(decode(&bytes).unwrap().generation, 5);
        for index in 0..bytes.len() {
            bytes[index] ^= 1;
            assert_eq!(decode(&bytes), Err(Error::Corrupt));
            bytes[index] ^= 1;
        }
        for (generation, revision) in [(0, 0), (2, 0), (3, 1), (1, u64::MAX)] {
            assert_eq!(decode(&stamp(generation, revision)), Err(Error::Corrupt));
        }
        assert_eq!(namespace(b"{bfq20:00ff}:k").unwrap(), b"{bfq20:00ff}:");
        for key in [
            b"{bfq20:}:k".as_slice(),
            b"{bfq20:1}:a",
            b"{bfq20:AB}:k",
            b"{bfq20:aa}:",
            b"{bfq20:00}k",
            b"{bfq20:00",
        ] {
            assert!(reserved(key));
            assert_eq!(namespace(key), Err(Error::Protected));
        }
    }

    #[test]
    fn maintenance_cannot_treat_a_marker_as_an_expired_business_value() {
        let marker = b"{bfq20:00}:dataset18";
        let key = data_key(key_slot(marker), marker);
        let mut record = Record {
            expires: 0,
            value: stamp(1, 0),
        };
        assert_eq!(
            sweep::entry(&key, &record.encode()),
            Ok((marker.as_slice(), 0))
        );
        record.expires = 1;
        assert_eq!(sweep::entry(&key, &record.encode()), Err(Error::Corrupt));
        let lease = data_key(key_slot(marker), b"{bfq20:00}:lease:ff");
        assert_eq!(sweep::entry(&lease, &record.encode()).unwrap().1, 1);
    }

    #[tokio::test]
    async fn a_protected_secondary_always_fences_the_entire_write_set() {
        let inside = b"{bfq20:ff}:data:00".as_slice();
        let outside = b"plain{bfq20:ff}".as_slice();
        let db = Store::memory();
        let slot = key_slot(inside);
        let req = |args: &[&[u8]]| Request::parse(slot, args).unwrap();
        assert_eq!(
            db.execute(req(&[b"BR.SET", outside, b"9"])).await,
            Ok(Reply::Ok)
        );
        for args in [
            vec![b"BR.MSET".as_slice(), outside, b"0", inside, b"8"],
            vec![b"BR.MSETNX", outside, b"0", inside, b"8"],
            vec![b"BR.DEL", outside, inside],
            vec![b"BR.RENAME", outside, inside],
            vec![b"BR.LMOVE", outside, inside, b"RIGHT", b"LEFT"],
            vec![b"BR.SMOVE", outside, inside, b"m"],
            vec![b"BR.SUNIONSTORE", outside, inside],
            vec![b"BR.ZUNIONSTORE", outside, b"1", inside],
        ] {
            assert_eq!(db.execute(req(&args)).await, Err(Error::Protected));
        }
        assert_eq!(
            db.execute(req(&[b"BR.GET", outside])).await,
            Ok(Reply::Value(Some(b"9".to_vec())))
        );
        assert_eq!(
            db.execute(req(&[b"BR.GET", inside])).await,
            Ok(Reply::Value(None))
        );
    }
}
