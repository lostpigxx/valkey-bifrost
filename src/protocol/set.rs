use super::*;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Algebra {
    Union,
    Intersect,
    Difference,
    Count(usize),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SetOp {
    Move {
        dest: Vec<u8>,
        member: Vec<u8>,
        id: Option<RequestId>,
    },
    Calculate(Algebra, Vec<Vec<u8>>),
    Store(Algebra, Vec<Vec<u8>>),
    Add(Vec<Vec<u8>>),
    Remove(Vec<Vec<u8>>),
    Contains(Vec<u8>),
    Card,
    All,
    Many(Vec<Vec<u8>>),
    Scan(Scan),
}

pub(super) fn member(raw: &[u8]) -> Result<Vec<u8>> {
    if raw.len() > MAX_FIELD {
        return Err(Error::TooLarge);
    }
    Ok(raw.to_vec())
}

pub(super) fn source_keys(slot: u16, keys: &[&[u8]]) -> Result<Vec<Vec<u8>>> {
    if !(1..=16).contains(&keys.len()) {
        return Err(Error::Arguments);
    }
    for key in keys {
        if key.len() > MAX_KEY {
            return Err(Error::TooLarge);
        }
        if key_slot(key) != slot {
            return Err(Error::CrossSlot);
        }
    }
    Ok(keys.iter().map(|k| k.to_vec()).collect())
}

impl SetOp {
    pub(super) fn algebra(cmd: &[u8], slot: u16, args: &[&[u8]]) -> Result<Option<Self>> {
        if cmd.eq_ignore_ascii_case(b"BR.SMOVE") {
            let [_, dest, m, options @ ..] = args else {
                return Err(Error::Arguments);
            };
            source_keys(slot, &args[..2])?;
            return Ok(Some(Self::Move {
                dest: dest.to_vec(),
                member: member(m)?,
                id: match options {
                    [] => None,
                    [tag, raw] if tag.eq_ignore_ascii_case(b"ID") => Some(RequestId::parse(raw)?),
                    _ => return Err(Error::Arguments),
                },
            }));
        }
        for (name, op) in [
            (b"BR.SUNIONSTORE".as_slice(), Algebra::Union),
            (b"BR.SINTERSTORE", Algebra::Intersect),
            (b"BR.SDIFFSTORE", Algebra::Difference),
        ] {
            if cmd.eq_ignore_ascii_case(name) {
                if key_slot(args[0]) != slot {
                    return Err(Error::CrossSlot);
                }
                return Ok(Some(Self::Store(op, source_keys(slot, &args[1..])?)));
            }
        }
        let op = if cmd.eq_ignore_ascii_case(b"BR.SUNION") {
            Algebra::Union
        } else if cmd.eq_ignore_ascii_case(b"BR.SINTER") {
            Algebra::Intersect
        } else if cmd.eq_ignore_ascii_case(b"BR.SDIFF") {
            Algebra::Difference
        } else if cmd.eq_ignore_ascii_case(b"BR.SINTERCARD") {
            let n = integer(args[0])?;
            if !(1..=16).contains(&n) || args.len() <= n as usize {
                return Err(Error::Arguments);
            }
            let (keys, options) = args[1..].split_at(n as usize);
            let limit = match options {
                [] => 0,
                [flag, value] if flag.eq_ignore_ascii_case(b"LIMIT") => {
                    usize::try_from(integer(value)?).map_err(|_| Error::Arguments)?
                }
                _ => return Err(Error::Arguments),
            };
            return Ok(Some(Self::Calculate(
                Algebra::Count(limit),
                source_keys(slot, keys)?,
            )));
        } else {
            return Ok(None);
        };
        Ok(Some(Self::Calculate(op, source_keys(slot, args)?)))
    }

    pub(crate) fn keys<'a>(&'a self, first: &'a [u8]) -> std::collections::BTreeSet<&'a [u8]> {
        match self {
            Self::Move { dest, .. } => [first, dest.as_slice()].into_iter().collect(),
            Self::Store(_, keys) => keys.iter().map(Vec::as_slice).chain([first]).collect(),
            Self::Calculate(_, keys) => keys.iter().map(Vec::as_slice).collect(),
            _ => [first].into_iter().collect(),
        }
    }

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
        !matches!(
            self,
            Self::Add(_) | Self::Remove(_) | Self::Move { .. } | Self::Store(..)
        )
    }

    pub(crate) fn members(&self) -> &[Vec<u8>] {
        match self {
            Self::Add(v) | Self::Remove(v) | Self::Many(v) => v,
            Self::Contains(m) | Self::Move { member: m, .. } => std::slice::from_ref(m),
            _ => &[],
        }
    }
}
