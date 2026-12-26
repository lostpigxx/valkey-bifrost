use super::*;
use std::collections::{BTreeMap, BTreeSet};

pub const MAX_FIELD: usize = 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HashOp {
    Set(BTreeMap<Vec<u8>, Vec<u8>>, bool),
    Delete(BTreeSet<Vec<u8>>),
    Get(Vec<u8>),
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
            [] if cmd.eq_ignore_ascii_case(b"BR.HLEN") => Self::Len,
            [f] if cmd.eq_ignore_ascii_case(b"BR.HGET") => Self::Get(field(f)?),
            [f] if cmd.eq_ignore_ascii_case(b"BR.HEXISTS") => Self::Exists(field(f)?),
            [f] if cmd.eq_ignore_ascii_case(b"BR.HSTRLEN") => Self::StrLen(field(f)?),
            [f] if cmd.eq_ignore_ascii_case(b"BR.HDEL") => {
                Self::Delete(BTreeSet::from([field(f)?]))
            }
            [f, v]
                if cmd.eq_ignore_ascii_case(b"BR.HSET")
                    || cmd.eq_ignore_ascii_case(b"BR.HSETNX") =>
            {
                if v.len() > MAX_VALUE {
                    return Err(Error::TooLarge);
                }
                Self::Set(
                    BTreeMap::from([(field(f)?, v.to_vec())]),
                    cmd.eq_ignore_ascii_case(b"BR.HSETNX"),
                )
            }
            _ => return Err(Error::Arguments),
        })
    }

    pub(crate) fn is_read(&self) -> bool {
        !matches!(self, Self::Set(..) | Self::Delete(_))
    }

    pub(crate) fn fields(&self) -> Vec<&Vec<u8>> {
        match self {
            Self::Set(pairs, _) => pairs.keys().collect(),
            Self::Delete(fields) => fields.iter().collect(),
            Self::Get(f) | Self::Exists(f) | Self::StrLen(f) => vec![f],
            Self::Len => vec![],
        }
    }
}
