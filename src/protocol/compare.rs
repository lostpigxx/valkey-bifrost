//! Validate the complete comparison set before reserving any lanes.
use super::*;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    Put(Vec<u8>, Expiry),
    Delete,
    Deadline(Option<u64>),
    Check,
    Field(Vec<u8>, Vec<u8>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Term {
    pub name: Vec<u8>,
    pub version: Version,
    pub action: Action,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Compare {
    pub terms: Vec<Term>,
    pub multi: bool,
}

impl Compare {
    pub(super) fn multi(slot: u16, count: &[u8], args: &[&[u8]]) -> Result<Request> {
        let count = integer(count).map_err(|_| Error::Arguments)?;
        if !(1..=12).contains(&count) {
            return Err(Error::Arguments);
        }
        let (writes, tail) = args
            .split_at_checked(3 * count as usize)
            .ok_or(Error::Arguments)?;
        let (checks, rest) = match tail {
            [flag, n, checks @ ..] if flag.eq_ignore_ascii_case(b"CHECK") => {
                let n = integer(n).map_err(|_| Error::Arguments)?;
                if !(1..=12 - count).contains(&n) {
                    return Err(Error::Arguments);
                }
                checks
                    .split_at_checked(n as usize * 2)
                    .ok_or(Error::Arguments)?
            }
            _ => (&[][..], tail),
        };
        let id = match rest {
            [] => None,
            [flag, nonce] if flag.eq_ignore_ascii_case(b"ID") => Some(RequestId::parse(nonce)?),
            _ => return Err(Error::Arguments),
        };
        let mut terms = Vec::new();
        let mut seen = std::collections::BTreeSet::new();
        let mut bytes = 0;
        for chunk in writes.chunks(3).chain(checks.chunks(2)) {
            let name = chunk[0];
            if name.len() > MAX_KEY {
                return Err(Error::TooLarge);
            }
            if key_slot(name) != slot {
                return Err(Error::CrossSlot);
            }
            if !seen.insert(name) {
                return Err(Error::Arguments);
            }
            let version = Version::parse(name, chunk[1])?;
            let action = if let Some(v) = chunk.get(2) {
                bytes += v.len();
                if v.len() > MAX_VALUE || bytes > 4 * MAX_VALUE {
                    return Err(Error::TooLarge);
                }
                Action::Put(v.to_vec(), Expiry::Keep)
            } else {
                Action::Check
            };
            terms.push(Term {
                name: name.to_vec(),
                version,
                action,
            });
        }
        Ok(Request {
            key: terms[0].name.clone(),
            slot,
            op: Operation::Compare(Self { terms, multi: true }, id),
        })
    }

    pub(super) fn single(cmd: &[u8], key: &[u8], args: &[&[u8]]) -> Result<Operation> {
        // Preserve binary fields and values equal to the bytes "ID".
        let min = if cmd.eq_ignore_ascii_case(b"BR.HCAS") {
            3
        } else if cmd.eq_ignore_ascii_case(b"BR.CAS") {
            2
        } else {
            1
        };
        let (args, id) = match args {
            [rest @ .., flag, id] if rest.len() >= min && flag.eq_ignore_ascii_case(b"ID") => {
                (rest, Some(RequestId::parse(id)?))
            }
            _ => (args, None),
        };
        let [raw, rest @ ..] = args else {
            return Err(Error::Arguments);
        };
        let version = Version::parse(key, raw)?;
        let action = if cmd.eq_ignore_ascii_case(b"BR.CASTTL") {
            match rest {
                [opt] if opt.eq_ignore_ascii_case(b"PERSIST") => Action::Deadline(None),
                [opt, ms] if opt.eq_ignore_ascii_case(b"PX") => {
                    Action::Deadline(Some(duration(ms, false, false)?))
                }
                _ => return Err(Error::Arguments),
            }
        } else if cmd.eq_ignore_ascii_case(b"BR.CASDEL") {
            if !rest.is_empty() {
                return Err(Error::Arguments);
            }
            Action::Delete
        } else if cmd.eq_ignore_ascii_case(b"BR.HCAS") {
            let [field, value] = rest else {
                return Err(Error::Arguments);
            };
            if field.len() > MAX_FIELD || value.len() > MAX_VALUE {
                return Err(Error::TooLarge);
            }
            Action::Field(field.to_vec(), value.to_vec())
        } else {
            let [value, opts @ ..] = rest else {
                return Err(Error::Arguments);
            };
            if value.len() > MAX_VALUE {
                return Err(Error::TooLarge);
            }
            let expiry = match opts {
                [] => Expiry::Permanent,
                [keep] if keep.eq_ignore_ascii_case(b"KEEPTTL") => Expiry::Keep,
                [px, ms] if px.eq_ignore_ascii_case(b"PX") => {
                    Expiry::After(duration(ms, false, false)?)
                }
                _ => return Err(Error::Arguments),
            };
            Action::Put(value.to_vec(), expiry)
        };
        Ok(Operation::Compare(
            Self {
                terms: vec![Term {
                    name: key.to_vec(),
                    version,
                    action,
                }],
                multi: false,
            },
            id,
        ))
    }
}
