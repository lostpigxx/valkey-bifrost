use super::{set::member, *};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ZOp {
    Add(Vec<(Score, Vec<u8>)>),
    Remove(Vec<Vec<u8>>),
    Card,
    Score(Vec<u8>),
    Many(Vec<Vec<u8>>),
}

impl ZOp {
    pub(super) fn parse(cmd: &[u8], args: &[&[u8]]) -> Result<Self> {
        Ok(match args {
            [] if cmd.eq_ignore_ascii_case(b"BR.ZCARD") => Self::Card,
            [m] if cmd.eq_ignore_ascii_case(b"BR.ZSCORE") => Self::Score(member(m)?),
            a if cmd.eq_ignore_ascii_case(b"BR.ZADD") => {
                let (pairs, tail) = a.as_chunks::<2>();
                if !(1..=16).contains(&pairs.len()) || !tail.is_empty() {
                    return Err(Error::Arguments);
                }
                Self::Add(
                    pairs
                        .iter()
                        .map(|[s, m]| Ok((Score::parse(s)?, member(m)?)))
                        .collect::<Result<_>>()?,
                )
            }
            a if (1..=16).contains(&a.len()) && cmd.eq_ignore_ascii_case(b"BR.ZREM") => {
                Self::Remove(a.iter().map(|m| member(m)).collect::<Result<_>>()?)
            }
            a if (1..=16).contains(&a.len()) && cmd.eq_ignore_ascii_case(b"BR.ZMSCORE") => {
                Self::Many(a.iter().map(|m| member(m)).collect::<Result<_>>()?)
            }
            _ => return Err(Error::Arguments),
        })
    }
    pub(crate) fn is_read(&self) -> bool {
        !matches!(self, Self::Add(_) | Self::Remove(_))
    }
}
