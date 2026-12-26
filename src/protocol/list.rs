//! List arguments are binary. Values are never interpreted as options.
use super::*;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ListOp {
    Pop {
        left: bool,
        count: Option<usize>,
    },
    Push {
        left: bool,
        existing: bool,
        values: Vec<Vec<u8>>,
    },
    Set(i64, Vec<u8>),
    Trim(i64, i64),
    Remove(i64, Vec<u8>),
    Insert {
        after: bool,
        pivot: Vec<u8>,
        value: Vec<u8>,
    },
    Position {
        value: Vec<u8>,
        rank: i64,
        count: Option<usize>,
        maxlen: usize,
    },
    Move {
        dest: Vec<u8>,
        from_left: bool,
        to_left: bool,
        legacy: bool,
    },
    Len,
    Index(i64),
    Range(i64, i64),
}

fn element(bytes: &[u8]) -> Result<Vec<u8>> {
    if bytes.len() > MAX_FIELD {
        return Err(Error::TooLarge);
    }
    Ok(bytes.to_vec())
}

fn left(s: &[u8]) -> Result<bool> {
    if s.eq_ignore_ascii_case(b"LEFT") {
        Ok(true)
    } else if s.eq_ignore_ascii_case(b"RIGHT") {
        Ok(false)
    } else {
        Err(Error::Arguments)
    }
}

impl ListOp {
    pub(super) fn request(slot: u16, cmd: &[u8], key: &[u8], args: &[&[u8]]) -> Result<Operation> {
        if cmd.len() > 16 {
            return Err(Error::Arguments);
        }
        let name = cmd.to_ascii_uppercase();
        // A variadic push cannot reserve a trailing pair of binary values.
        let (base, items, id) = match (name.as_slice(), args) {
            (b"BR.LPUSHID" | b"BR.RPUSHID" | b"BR.LPUSHXID" | b"BR.RPUSHXID", [id, items @ ..]) => {
                (&name[..name.len() - 2], items, Some(RequestId::parse(id)?))
            }
            (b"BR.LPOP" | b"BR.RPOP" | b"BR.LMOVE" | b"BR.RPOPLPUSH", [items @ .., tag, id])
                if tag.eq_ignore_ascii_case(b"ID") =>
            {
                (name.as_slice(), items, Some(RequestId::parse(id)?))
            }
            _ => (name.as_slice(), args, None),
        };
        Ok(Operation::List(Self::parse(slot, base, key, items)?, id))
    }

    fn parse(slot: u16, cmd: &[u8], key: &[u8], args: &[&[u8]]) -> Result<Self> {
        let name = cmd;
        Ok(match (name, args) {
            (b"BR.LMOVE" | b"BR.RPOPLPUSH", [dest, options @ ..]) => {
                let legacy = name == b"BR.RPOPLPUSH";
                set::source_keys(slot, &[key, dest])?;
                let (from_left, to_left) = match options {
                    [] if legacy => (false, true),
                    [from, to] if !legacy => (left(from)?, left(to)?),
                    _ => return Err(Error::Arguments),
                };
                Self::Move {
                    dest: dest.to_vec(),
                    from_left,
                    to_left,
                    legacy,
                }
            }
            (b"BR.LPOP" | b"BR.RPOP", args) => {
                let count = match args {
                    [] => None,
                    [n] => Some(usize::try_from(integer(n)?).map_err(|_| Error::Integer)?),
                    _ => return Err(Error::Arguments),
                };
                Self::Pop {
                    left: name[3] == b'L',
                    count,
                }
            }
            (b"BR.LPUSH" | b"BR.RPUSH" | b"BR.LPUSHX" | b"BR.RPUSHX", items)
                if (1..=16).contains(&items.len()) =>
            {
                Self::Push {
                    left: name[3] == b'L',
                    existing: name.ends_with(b"X"),
                    values: items.iter().map(|s| element(s)).collect::<Result<_>>()?,
                }
            }
            (b"BR.LSET", [n, v]) => Self::Set(integer(n)?, element(v)?),
            (b"BR.LTRIM", [a, b]) => Self::Trim(integer(a)?, integer(b)?),
            (b"BR.LREM", [n, v]) => Self::Remove(integer(n)?, element(v)?),
            (b"BR.LINSERT", [side, p, v]) => {
                let after = if side.eq_ignore_ascii_case(b"AFTER") {
                    true
                } else if side.eq_ignore_ascii_case(b"BEFORE") {
                    false
                } else {
                    return Err(Error::Arguments);
                };
                Self::Insert {
                    after,
                    pivot: element(p)?,
                    value: element(v)?,
                }
            }
            (b"BR.LPOS", [v, flags @ ..]) => {
                let (mut rank, mut count, mut maxlen) = (1, None, 0);
                let (pairs, tail) = flags.as_chunks::<2>();
                if !tail.is_empty() {
                    return Err(Error::Arguments);
                }
                for [flag, arg] in pairs {
                    let n = integer(arg)?;
                    if flag.eq_ignore_ascii_case(b"RANK") && n != 0 {
                        rank = n;
                    } else if flag.eq_ignore_ascii_case(b"COUNT") && n >= 0 {
                        count = Some(n as usize);
                    } else if flag.eq_ignore_ascii_case(b"MAXLEN") && n >= 0 {
                        maxlen = n as usize;
                    } else {
                        return Err(Error::Arguments);
                    }
                }
                Self::Position {
                    value: element(v)?,
                    rank,
                    count,
                    maxlen,
                }
            }
            (b"BR.LLEN", []) => Self::Len,
            (b"BR.LINDEX", [i]) => Self::Index(integer(i)?),
            (b"BR.LRANGE", [a, b]) => Self::Range(integer(a)?, integer(b)?),
            _ => return Err(Error::Arguments),
        })
    }

    pub(crate) fn is_read(&self) -> bool {
        matches!(
            self,
            Self::Len | Self::Index(_) | Self::Range(..) | Self::Position { .. }
        )
    }
}
