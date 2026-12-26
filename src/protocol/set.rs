use super::*;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SetOp {
    Add(Vec<Vec<u8>>),
    Remove(Vec<Vec<u8>>),
    Contains(Vec<u8>),
    Card,
    All,
    Many(Vec<Vec<u8>>),
    Scan(Scan),
}

fn member(raw: &[u8]) -> Result<Vec<u8>> {
    if raw.len() > MAX_FIELD {
        return Err(Error::TooLarge);
    }
    Ok(raw.to_vec())
}

impl SetOp {
    pub(super) fn parse(cmd: &[u8], args: &[&[u8]]) -> Result<Self> {
        Ok(match args {
            [] if cmd.eq_ignore_ascii_case(b"BR.SMEMBERS") => Self::All,
            a if cmd.eq_ignore_ascii_case(b"BR.SSCAN") => {
                let scan = Scan::parse(a)?;
                if scan.names_only {
                    return Err(Error::Arguments);
                }
                Self::Scan(scan)
            }
            a if (1..=16).contains(&a.len()) && cmd.eq_ignore_ascii_case(b"BR.SMISMEMBER") => {
                Self::Many(a.iter().map(|m| member(m)).collect::<Result<_>>()?)
            }
            [] if cmd.eq_ignore_ascii_case(b"BR.SCARD") => Self::Card,
            [m] if cmd.eq_ignore_ascii_case(b"BR.SISMEMBER") => Self::Contains(member(m)?),
            a if (1..=16).contains(&a.len())
                && (cmd.eq_ignore_ascii_case(b"BR.SADD")
                    || cmd.eq_ignore_ascii_case(b"BR.SREM")) =>
            {
                let mut list = a.iter().map(|x| member(x)).collect::<Result<Vec<_>>>()?;
                list.sort();
                list.dedup();
                if cmd.eq_ignore_ascii_case(b"BR.SADD") {
                    Self::Add(list)
                } else {
                    Self::Remove(list)
                }
            }
            _ => return Err(Error::Arguments),
        })
    }

    pub(crate) fn is_read(&self) -> bool {
        !matches!(self, Self::Add(_) | Self::Remove(_))
    }

    pub(crate) fn members(&self) -> &[Vec<u8>] {
        match self {
            Self::Add(v) | Self::Remove(v) | Self::Many(v) => v,
            Self::Contains(m) => std::slice::from_ref(m),
            _ => &[],
        }
    }
}
