use super::*;
use std::collections::{BTreeMap, BTreeSet};

pub const MAX_FIELD: usize = 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HashOp {
    Scan(Scan),
    Increment(Vec<u8>, i64, Option<RequestId>),
    Set(BTreeMap<Vec<u8>, Vec<u8>>, bool),
    Delete(BTreeSet<Vec<u8>>),
    Get(Vec<u8>),
    Many(Vec<Vec<u8>>),
    All,
    Keys,
    Values,
    Exists(Vec<u8>),
    Len,
    StrLen(Vec<u8>),
}

impl HashOp {
    pub(super) fn parse(cmd: &[u8], tail: &[&[u8]]) -> Result<Self> {
        let field = |raw: &[u8]| {
            if raw.len() > MAX_FIELD {
                Err(Error::TooLarge)
            } else {
                Ok(raw.to_vec())
            }
        };
        Ok(match tail {
            args if cmd.eq_ignore_ascii_case(b"BR.HSCAN") => Self::Scan(Scan::parse(args)?),
            [f, n] if cmd.eq_ignore_ascii_case(b"BR.HINCRBY") => {
                Self::Increment(field(f)?, integer(n)?, None)
            }
            [f, n, flag, id]
                if cmd.eq_ignore_ascii_case(b"BR.HINCRBY") && flag.eq_ignore_ascii_case(b"ID") =>
            {
                Self::Increment(field(f)?, integer(n)?, Some(RequestId::parse(id)?))
            }
            [] if cmd.eq_ignore_ascii_case(b"BR.HLEN") => Self::Len,
            [f] if cmd.eq_ignore_ascii_case(b"BR.HGET") => Self::Get(field(f)?),
            [f] if cmd.eq_ignore_ascii_case(b"BR.HEXISTS") => Self::Exists(field(f)?),
            [f] if cmd.eq_ignore_ascii_case(b"BR.HSTRLEN") => Self::StrLen(field(f)?),
            [] if cmd.eq_ignore_ascii_case(b"BR.HGETALL") => Self::All,
            [] if cmd.eq_ignore_ascii_case(b"BR.HKEYS") => Self::Keys,
            [] if cmd.eq_ignore_ascii_case(b"BR.HVALS") => Self::Values,
            fields if (1..=16).contains(&fields.len()) && cmd.eq_ignore_ascii_case(b"BR.HMGET") => {
                Self::Many(fields.iter().map(|f| field(f)).collect::<Result<_>>()?)
            }
            fields if (1..=16).contains(&fields.len()) && cmd.eq_ignore_ascii_case(b"BR.HDEL") => {
                Self::Delete(fields.iter().map(|f| field(f)).collect::<Result<_>>()?)
            }
            args if cmd.eq_ignore_ascii_case(b"BR.HSET")
                || cmd.eq_ignore_ascii_case(b"BR.HSETNX") =>
            {
                let nx = cmd.eq_ignore_ascii_case(b"BR.HSETNX");
                if !(2..=32).contains(&args.len())
                    || !args.len().is_multiple_of(2)
                    || (nx && args.len() != 2)
                {
                    return Err(Error::Arguments);
                }
                let mut total = 0;
                let mut pairs = BTreeMap::new();
                for [f, v] in args.as_chunks::<2>().0 {
                    total += v.len();
                    if v.len() > MAX_VALUE || total > 4 * MAX_VALUE {
                        return Err(Error::TooLarge);
                    }
                    pairs.insert(field(f)?, v.to_vec());
                }
                Self::Set(pairs, nx)
            }
            _ => return Err(Error::Arguments),
        })
    }

    pub(crate) fn is_read(&self) -> bool {
        !matches!(self, Self::Set(..) | Self::Delete(_) | Self::Increment(..))
    }

    pub(crate) fn fields(&self) -> Vec<&Vec<u8>> {
        match self {
            Self::Set(pairs, _) => pairs.keys().collect(),
            Self::Delete(fields) => fields.iter().collect(),
            Self::Get(f) | Self::Exists(f) | Self::StrLen(f) | Self::Increment(f, ..) => vec![f],
            Self::Many(fields) => fields.iter().collect(),
            Self::Len | Self::All | Self::Keys | Self::Values | Self::Scan(_) => vec![],
        }
    }

    pub(crate) fn enumerate(&self) -> bool {
        matches!(self, Self::All | Self::Keys | Self::Values | Self::Scan(_))
    }
}
