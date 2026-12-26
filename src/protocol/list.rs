//! List arguments are binary. Values are never interpreted as options.
use super::*;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ListOp {
    Push { left: bool, values: Vec<Vec<u8>> },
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
            (b"BR.LPUSH" | b"BR.RPUSH", items) if (1..=16).contains(&items.len()) => Self::Push {
                left: name[3] == b'L',
                values: items.iter().map(|s| element(s)).collect::<Result<_>>()?,
            },
            (b"BR.LLEN", []) => Self::Len,
            (b"BR.LINDEX", [i]) => Self::Index(integer(i)?),
            (b"BR.LRANGE", [a, b]) => Self::Range(integer(a)?, integer(b)?),
            _ => return Err(Error::Arguments),
        })
    }

    pub(crate) fn is_read(&self) -> bool {
        matches!(self, Self::Len | Self::Index(_) | Self::Range(..))
    }
}
