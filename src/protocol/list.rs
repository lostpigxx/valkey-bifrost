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

impl ListOp {
    pub(super) fn parse(cmd: &[u8], args: &[&[u8]]) -> Result<Self> {
        if cmd.len() > 16 {
            return Err(Error::Arguments);
        }
        let name = cmd.to_ascii_uppercase();
        Ok(match (name.as_slice(), args) {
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
