use super::{set::member, *};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ZOp {
    Add(Options, Vec<(Score, Vec<u8>)>),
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
                let (options, tail_args) = Options::parse(a)?;
                let (pairs, tail) = tail_args.as_chunks::<2>();
                if !(1..=16).contains(&pairs.len())
                    || !tail.is_empty()
                    || options.incr && pairs.len() != 1
                {
                    return Err(Error::Arguments);
                }
                Self::Add(
                    options,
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
        !matches!(self, Self::Add(..) | Self::Remove(_))
    }
}

#[derive(Default, Clone, Debug, PartialEq, Eq)]
pub struct Options {
    nx: bool,
    xx: bool,
    gt: bool,
    lt: bool,
    pub(crate) incr: bool,
    pub(crate) ch: bool,
}

impl Options {
    fn parse<'a>(mut args: &'a [&'a [u8]]) -> Result<(Self, &'a [&'a [u8]])> {
        let mut o = Self::default();
        while let [flag, tail @ ..] = args {
            if flag.len() > 4 {
                break;
            }
            match flag.to_ascii_uppercase().as_slice() {
                b"NX" => o.nx = true,
                b"XX" => o.xx = true,
                b"LT" => o.lt = true,
                b"GT" => o.gt = true,
                b"INCR" => o.incr = true,
                b"CH" => o.ch = true,
                _ => break,
            }
            args = tail;
        }
        if o.nx && (o.xx || o.gt || o.lt) || o.lt && o.gt {
            return Err(Error::Arguments);
        }
        Ok((o, args))
    }
    pub(crate) fn next(&self, old: Option<Score>, score: Score) -> Result<Option<Score>> {
        let Some(previous) = old else {
            return Ok((!self.xx).then_some(score));
        };
        if self.nx {
            return Ok(None);
        }
        let next = if self.incr {
            Score::new(previous.value() + score.value())?
        } else {
            score
        };
        if self.lt && next >= previous || self.gt && next <= previous {
            return Ok(None);
        }
        Ok(Some(next))
    }
}
