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
pub enum CompareForm {
    Single,
    Multi,
    Apply,
    ApplyVersioned,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Compare {
    pub terms: Vec<Term>,
    pub form: CompareForm,
}

impl Compare {
    // Both Valkey key discovery and execution use this grammar. Return only
    // positions and widths so discovery never copies values or parses tokens.
    pub(crate) fn layout(args: &[&[u8]]) -> Result<Vec<(usize, usize)>> {
        let count = integer(args.get(1).ok_or(Error::Arguments)?).map_err(|_| Error::Arguments)?;
        let limit = if args[0].eq_ignore_ascii_case(b"BR.APPLYV") {
            12
        } else {
            8
        };
        if !(1..=limit).contains(&count) {
            return Err(Error::Arguments);
        }
        let mut index = 2;
        let mut groups = Vec::new();
        for _ in 0..count {
            let verb = args.get(index + 2).ok_or(Error::Arguments)?;
            let width = if verb.eq_ignore_ascii_case(b"PX") {
                5
            } else if [b"SET".as_slice(), b"KEEP", b"PEXPIRE"]
                .iter()
                .any(|v| verb.eq_ignore_ascii_case(v))
            {
                4
            } else if [b"DEL".as_slice(), b"CHECK", b"PERSIST"]
                .iter()
                .any(|v| verb.eq_ignore_ascii_case(v))
            {
                3
            } else {
                return Err(Error::Arguments);
            };
            groups.push((index, width));
            index += width;
        }
        match args.get(index..) {
            Some([]) => Ok(groups),
            Some([id, _]) if id.eq_ignore_ascii_case(b"ID") => Ok(groups),
            _ => Err(Error::Arguments),
        }
    }

    pub(super) fn apply(slot: u16, args: &[&[u8]]) -> Result<Request> {
        let groups = Self::layout(args)?;
        let mut terms = Vec::new();
        let mut bytes = 0;
        let mut seen = std::collections::BTreeSet::new();
        let mut end = 2;
        for (pos, width) in groups {
            end = pos + width;
            let (name, token, verb) = (args[pos], args[pos + 1], args[pos + 2]);
            if name.len() > MAX_KEY {
                return Err(Error::TooLarge);
            }
            if key_slot(name) != slot {
                return Err(Error::CrossSlot);
            }
            if !seen.insert(name) {
                return Err(Error::Arguments);
            }
            let version = Version::parse(name, token)?;
            let action = if verb.eq_ignore_ascii_case(b"DEL") {
                Action::Delete
            } else if verb.eq_ignore_ascii_case(b"CHECK") {
                if terms.is_empty() {
                    return Err(Error::Arguments);
                }
                Action::Check
            } else if verb.eq_ignore_ascii_case(b"PERSIST") {
                Action::Deadline(None)
            } else if verb.eq_ignore_ascii_case(b"PEXPIRE") {
                Action::Deadline(Some(duration(args[pos + 3], false, false)?))
            } else {
                let value = args[end - 1];
                bytes += value.len();
                if value.len() > MAX_VALUE || bytes > 4 * MAX_VALUE {
                    return Err(Error::TooLarge);
                }
                let expiry = if verb.eq_ignore_ascii_case(b"PX") {
                    Expiry::After(duration(args[pos + 3], false, false)?)
                } else if verb.eq_ignore_ascii_case(b"KEEP") {
                    Expiry::Keep
                } else {
                    Expiry::Permanent
                };
                Action::Put(value.to_vec(), expiry)
            };
            terms.push(Term {
                name: name.to_vec(),
                version,
                action,
            });
        }
        let id = args.get(end + 1).map(|v| RequestId::parse(v)).transpose()?;
        Ok(Request {
            key: terms[0].name.clone(),
            slot,
            op: Operation::Compare(
                Self {
                    terms,
                    form: if args[0].eq_ignore_ascii_case(b"BR.APPLYV") {
                        CompareForm::ApplyVersioned
                    } else {
                        CompareForm::Apply
                    },
                },
                id,
            ),
        })
    }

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
            op: Operation::Compare(
                Self {
                    terms,
                    form: CompareForm::Multi,
                },
                id,
            ),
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
                form: CompareForm::Single,
            },
            id,
        ))
    }
}
