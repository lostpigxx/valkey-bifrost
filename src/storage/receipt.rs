//! A receipt is immutable until its deadline. Never use a cached data value
//! as evidence for the outcome of an earlier write.
use super::*;
use crate::protocol::ListOp;
mod compare;
use crate::protocol::Compare;
pub(super) use compare::{encode_compare, is_compare, is_versioned};
mod keys;
mod list;
use crate::protocol::{key_slot, HashOp, RequestId, Score, SetOp, ZOp, MAX_FIELD, MAX_KEY};
use crate::protocol::{KeyOp, TransferMode};
pub(super) use keys::{encode_keys, is_keys};
pub(super) use list::{encode_list, is_list};

pub(super) fn key(slot: u16, name: &[u8], id: &RequestId) -> Vec<u8> {
    [
        &[3][..],
        &slot.to_be_bytes(),
        &(name.len() as u16).to_be_bytes(),
        name,
        &id.deadline.to_be_bytes(),
        &id.nonce,
    ]
    .concat()
}

pub(super) fn write_key(req: &Request) -> Option<(Vec<u8>, i64)> {
    match &req.op {
        Operation::IncrOnce(delta, id) => Some((key(req.slot, &req.key, id), *delta)),
        Operation::Hash(HashOp::Increment(_, delta, Some(id))) => {
            Some((key(req.slot, &req.key, id), *delta))
        }
        _ => None,
    }
}

pub(super) fn encode(delta: i64, reply: &Result<Reply>) -> Result<Vec<u8>> {
    let Ok(Reply::Number(n)) = reply else {
        return Err(Error::Corrupt);
    };
    Ok([delta.to_be_bytes(), n.to_be_bytes()].concat())
}

// Preserve the exact String and Hash encodings. FFFF cannot be the length
// of a valid Hash field. Length-prefix both binary SMOVE arguments.
#[derive(PartialEq, Eq)]
enum Binding<'a> {
    Keys(KeyOp),
    Compare(Compare),
    List(ListOp),
    Increment(i64, Option<&'a [u8]>),
    Sorted(Score, &'a [u8]),
    Move(&'a [u8], &'a [u8]),
}

pub(super) fn encode_move(dest: &[u8], member: &[u8], result: i64) -> Vec<u8> {
    let mut raw = 0i64.to_be_bytes().to_vec();
    raw.extend(result.to_be_bytes());
    raw.extend([255, 255]);
    for bytes in [dest, member] {
        raw.extend((bytes.len() as u16).to_be_bytes());
        raw.extend(bytes);
    }
    raw
}

pub(super) fn encode_score(delta: Score, member: &[u8], result: Score) -> Vec<u8> {
    [
        delta.bytes().as_slice(),
        &result.bytes(),
        &[255, 254],
        &(member.len() as u16).to_be_bytes(),
        member,
    ]
    .concat()
}

pub(super) fn is_score(raw: &[u8]) -> bool {
    raw.get(16..18) == Some(&[255, 254])
}

pub(super) fn is_move(raw: &[u8]) -> bool {
    raw.get(16..18) == Some(&[255, 255])
}

fn take_arg<'a>(bytes: &mut &'a [u8], bound: usize) -> Result<&'a [u8]> {
    let [hi, lo, rest @ ..] = *bytes else {
        return Err(Error::Corrupt);
    };
    let n = u16::from_be_bytes([*hi, *lo]) as usize;
    if n > bound {
        return Err(Error::Corrupt);
    }
    let (arg, tail) = rest.split_at_checked(n).ok_or(Error::Corrupt)?;
    *bytes = tail;
    Ok(arg)
}

fn decode(raw: &[u8]) -> Result<(Binding<'_>, Reply)> {
    let (pair, mut suffix) = raw.split_at_checked(16).ok_or(Error::Corrupt)?;
    if is_versioned(raw) {
        return compare::decode_versioned(raw);
    }
    if is_compare(raw) {
        return compare::decode(pair, &suffix[2..]);
    }
    if is_keys(raw) {
        return keys::decode(pair, &suffix[2..]);
    }
    if is_list(raw) {
        return list::decode(pair, &suffix[2..]);
    }
    if is_score(raw) {
        suffix = &suffix[2..];
        let member = take_arg(&mut suffix, MAX_FIELD)?;
        if !suffix.is_empty() {
            return Err(Error::Corrupt);
        }
        let delta = Score::decode(&pair[..8])?;
        let result = Score::decode(&pair[8..])?;
        if delta.value().is_infinite() && delta != result {
            return Err(Error::Corrupt);
        }
        return Ok((Binding::Sorted(delta, member), Reply::Score(Some(result))));
    }
    let delta = i64::from_be_bytes(pair[..8].try_into().unwrap());
    let result = i64::from_be_bytes(pair[8..].try_into().unwrap());
    let binding = if is_move(raw) {
        if delta != 0 || !matches!(result, 0 | 1) {
            return Err(Error::Corrupt);
        }
        suffix = &suffix[2..];
        Binding::Move(
            take_arg(&mut suffix, MAX_KEY)?,
            take_arg(&mut suffix, MAX_FIELD)?,
        )
    } else {
        result.checked_sub(delta).ok_or(Error::Corrupt)?;
        let field = if suffix.is_empty() {
            None
        } else {
            Some(take_arg(&mut suffix, MAX_FIELD)?)
        };
        Binding::Increment(delta, field)
    };
    if !suffix.is_empty() {
        return Err(Error::Corrupt);
    }
    Ok((binding, Reply::Number(result)))
}

pub(super) fn validate_protected(raw: &[u8], name: &[u8], current: &[u8]) -> Result<()> {
    let (Binding::Compare(op), Reply::Array(response)) = decode(raw)? else {
        return Err(Error::Corrupt);
    };
    protection::check_receipt(
        name,
        &op,
        current,
        response.first() == Some(&Reply::Number(1)),
    )
}

pub(super) fn validate(raw: &[u8], slot: u16, name: &[u8]) -> Result<()> {
    match decode(raw)?.0 {
        Binding::Compare(op) if op.terms[0].name != name || key_slot(name) != slot => {
            return Err(Error::Corrupt)
        }
        Binding::Keys(op) => keys::validate(&op, slot, name)?,
        Binding::Move(dest, _) if key_slot(dest) != slot => return Err(Error::Corrupt),
        Binding::List(ListOp::Move { dest, .. }) if key_slot(&dest) != slot => {
            return Err(Error::Corrupt)
        }
        _ => {}
    }
    Ok(())
}

pub(super) fn lookup(op: &Operation, raw: Option<&[u8]>, now: u64) -> Result<Option<Reply>> {
    let (expected, id) = match op {
        Operation::IncrOnce(n, id) => (Some(Binding::Increment(*n, None)), id),
        Operation::Hash(HashOp::Increment(f, n, Some(id))) => {
            (Some(Binding::Increment(*n, Some(f))), id)
        }
        Operation::Members(SetOp::Move {
            dest,
            member,
            id: Some(id),
        }) => (Some(Binding::Move(dest, member)), id),
        Operation::Sorted(ZOp::Increment(delta, m, Some(id))) => {
            (Some(Binding::Sorted(*delta, m)), id)
        }
        Operation::Compare(op, Some(id)) => (Some(Binding::Compare(op.clone())), id),
        Operation::Keys(op, Some(id)) => (Some(Binding::Keys(op.clone())), id),
        Operation::List(list, Some(id)) => (Some(Binding::List(list.clone())), id),
        Operation::Result(id) | Operation::ResultStatus(id) => (None, id),
        _ => return Ok(None),
    };
    id.check(now)?;
    let Some(raw) = raw else { return Ok(None) };
    let (saved, result) = decode(raw)?;
    if expected.is_some_and(|e| e != saved) {
        return Err(Error::IdConflict);
    }
    Ok(Some(result))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "requires isolated TiKV via tests/stack.py"]
    async fn receipt_recovers_unknown_across_handoff() {
        let pd = std::env::var("BIFROST_TEST_PD").unwrap();
        let db = Store::tikv(vec![pd.clone()], Owner::default());
        let slot = 3101;
        let id = format!("{}:lost", now_ms().unwrap() + 60_000);
        let inc =
            || Request::parse(slot, &[b"BR.INCRBY", b"k", b"3", b"ID", id.as_bytes()]).unwrap();
        let read = || Request::parse(slot, &[b"BR.RESULT", b"k", id.as_bytes()]).unwrap();
        db.lose_ack.store(true, Relaxed);
        assert_eq!(db.execute(inc()).await, Err(Error::Unknown));
        assert_eq!(db.execute(read()).await, Ok(Reply::Number(3)));
        let state = db.transfer(slot, 2).await.unwrap();
        assert_eq!(state.revision, 1);
        assert_eq!(db.execute(inc()).await, Err(Error::Fenced));
        assert_eq!(db.execute(read()).await, Err(Error::Fenced));
        let new = Store::tikv(vec![pd], state.owner);
        assert_eq!(new.execute(read()).await, Ok(Reply::Number(3)));
        assert_eq!(new.execute(inc()).await, Ok(Reply::Number(3)));
        assert_eq!(new.status(slot).await, Ok(state));
        assert_eq!(
            new.execute(Request::parse(slot, &[b"BR.GET", b"k"]).unwrap())
                .await,
            Ok(Reply::Value(Some(b"3".to_vec())))
        );
    }

    #[test]
    fn receipt_deadline_and_corruption() {
        let id = RequestId {
            deadline: 90_000_000,
            nonce: vec![0, 255],
        };
        assert_eq!(id.check(3_600_000), Ok(()));
        assert_eq!(id.check(3_599_999), Err(Error::Expiration));
        assert_eq!(id.check(id.deadline), Err(Error::IdExpired));
        assert_eq!(
            lookup(&Operation::Result(id), Some(&[0; 15]), 89_999_999),
            Err(Error::Corrupt)
        );
    }
}
