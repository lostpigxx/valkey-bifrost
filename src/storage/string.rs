//! Evaluate each operation against the value and time of a single authorized view.
use super::*;
use crate::protocol::{Condition, Expiry};

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Effect {
    Keep,
    Delete,
    Put(Record),
}

pub(super) fn deadline(expiry: Expiry, live: Option<&Record>, now: u64) -> Result<u64> {
    match expiry {
        Expiry::Permanent => Ok(0),
        Expiry::Keep => Ok(live.map_or(0, |r| r.expires)),
        Expiry::After(ms) => now
            .checked_add(ms)
            .filter(|n| *n <= i64::MAX as u64)
            .ok_or(Error::Expiration),
        Expiry::SetEx(ms) => now.checked_add(ms).ok_or(Error::Expiration),
        Expiry::At(ms) => Ok(ms),
    }
}

pub(super) fn change(op: Operation, old: Option<&Record>, now: u64) -> Result<(Reply, Effect)> {
    let live = old.filter(|r| r.live(now));
    match op {
        Operation::Set(value, options) => {
            let expires = deadline(options.expiry, live, now)?;
            match (options.condition, live) {
                (Condition::Present, None) | (Condition::Absent, Some(_)) => {
                    Ok((Reply::Value(None), Effect::Keep))
                }
                _ => Ok((Reply::Ok, Effect::Put(Record { expires, value }))),
            }
        }
        Operation::Del => Ok((Reply::Number(i64::from(live.is_some())), Effect::Delete)),
        Operation::GetDel => match live {
            Some(r) => Ok((Reply::Value(Some(r.value.clone())), Effect::Delete)),
            None => Ok((Reply::Value(None), Effect::Keep)),
        },
        Operation::Persist | Operation::Expire(_) | Operation::GetEx(_) => {
            let get = matches!(op, Operation::GetEx(_));
            let expiry = match op {
                Operation::Expire(ms) => Expiry::After(ms),
                Operation::GetEx(expiry) => expiry,
                _ => Expiry::Permanent,
            };
            let expires = deadline(expiry, live, now)?;
            let Some(r) = live else {
                return Ok((
                    if get {
                        Reply::Value(None)
                    } else {
                        Reply::Number(0)
                    },
                    Effect::Keep,
                ));
            };
            if expiry == Expiry::Permanent && r.expires == 0 {
                return Ok((
                    if get {
                        Reply::Value(Some(r.value.clone()))
                    } else {
                        Reply::Number(0)
                    },
                    Effect::Keep,
                ));
            }
            let reply = if get {
                Reply::Value(Some(r.value.clone()))
            } else {
                Reply::Number(1)
            };
            let effect = if expiry != Expiry::Permanent && expires <= now {
                Effect::Delete
            } else {
                Effect::Put(Record {
                    expires,
                    value: r.value.clone(),
                })
            };
            Ok((reply, effect))
        }
        Operation::IncrBy(delta) | Operation::IncrOnce(delta, _) => {
            let (value, expires) = match live {
                Some(r) => (integer(&r.value)?, r.expires),
                None => (0, 0),
            };
            let n = value.checked_add(delta).ok_or(Error::Overflow)?;
            Ok((
                Reply::Number(n),
                Effect::Put(Record {
                    expires,
                    value: n.to_string().into_bytes(),
                }),
            ))
        }
        _ => Err(Error::Arguments),
    }
}

pub(super) fn visible(op: &Operation, raw: Option<Vec<u8>>, now: u64) -> Result<Reply> {
    if matches!(op, Operation::ResultStatus(_)) {
        return Ok(Reply::Status(
            receipt::lookup(op, raw.as_deref(), now)?.map(Box::new),
        ));
    }
    if matches!(op, Operation::Result(_)) {
        return Ok(receipt::lookup(op, raw.as_deref(), now)?.unwrap_or(Reply::Value(None)));
    }
    let live = raw.map(Record::decode).transpose()?.filter(|r| r.live(now));
    match op {
        Operation::Get => Ok(Reply::Value(live.map(|r| r.value))),
        Operation::Type => Ok(Reply::Type(if live.is_some() { "string" } else { "none" })),
        Operation::Exists => Ok(Reply::Number(i64::from(live.is_some()))),
        Operation::Ttl { millis } => {
            let ttl = match live {
                None => -2,
                Some(r) if r.expires == 0 => -1,
                Some(r) => {
                    let ms = r.expires - now;
                    let n = if *millis {
                        ms
                    } else {
                        ms / 1000 + u64::from(ms % 1000 >= 500)
                    };
                    i64::try_from(n).map_err(|_| Error::Overflow)?
                }
            };
            Ok(Reply::Number(ttl))
        }
        _ => Err(Error::Arguments),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_ex_keeps_unsigned_storage_range() {
        let req = Request::parse(0, &[b"BR.SET", b"k", b"v", b"EX", b"10000000000000000"]).unwrap();
        let (_, effect) = change(req.op, None, 1000).unwrap();
        assert!(matches!(
            effect,
            Effect::Put(Record {
                expires: 10_000_000_000_000_001_000,
                ..
            })
        ));
    }

    #[test]
    fn ttl_rounding_deadline_and_conditions() {
        let raw = Record {
            expires: 2000,
            value: vec![0],
        }
        .encode();
        let read = |millis, now| visible(&Operation::Ttl { millis }, Some(raw.clone()), now);
        for (now, secs) in [
            (500, 2),
            (501, 1),
            (1500, 1),
            (1501, 0),
            (1999, 0),
            (2000, -2),
        ] {
            assert_eq!(read(false, now), Ok(Reply::Number(secs)));
        }
        assert_eq!(read(true, 1999), Ok(Reply::Number(1)));
        assert_eq!(read(true, 2000), Ok(Reply::Number(-2)));
        for (now, opt, changed) in [
            (1999, b"NX", false),
            (1999, b"XX", true),
            (2000, b"XX", false),
            (2000, b"NX", true),
        ] {
            let req = Request::parse(0, &[b"BR.SET", b"k", b"new", opt, b"KEEPTTL"]).unwrap();
            let mut state = State::default();
            let result = apply(
                req.op,
                std::iter::empty(),
                &mut state,
                Some(raw.clone()),
                now,
            )
            .unwrap();
            assert_eq!(result.changed, changed);
            assert_eq!(state.revision, u64::from(changed));
            let stored = Record::decode(result.value.unwrap()).unwrap();
            assert_eq!(
                stored.expires,
                if changed && now == 2000 { 0 } else { 2000 }
            );
            assert_eq!(
                stored.value,
                if changed { b"new".to_vec() } else { vec![0] }
            );
        }
    }
}
