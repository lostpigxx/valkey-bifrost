use super::{set::member, *};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ZOp {
    Add(Options, Vec<(Score, Vec<u8>)>),
    Remove(Vec<Vec<u8>>),
    Range(Window, bool),
    Count(Window),
    Rank(Vec<u8>, bool, bool),
    Increment(Score, Vec<u8>, Option<RequestId>),
    Scan(Scan),
    Trim(Window),
    Combine(Box<Calculation>),
    Card,
    Score(Vec<u8>),
    Many(Vec<Vec<u8>>),
}

impl ZOp {
    pub(super) fn parse(cmd: &[u8], args: &[&[u8]]) -> Result<Self> {
        Ok(match args {
            [a, b] if cmd.eq_ignore_ascii_case(b"BR.ZREMRANGEBYRANK") => {
                Self::Trim(Window::parse(a, b, &[])?.0)
            }
            [a, b] if cmd.eq_ignore_ascii_case(b"BR.ZREMRANGEBYSCORE") => {
                Self::Trim(Window::score(a, b)?)
            }
            a if cmd.eq_ignore_ascii_case(b"BR.ZSCAN") => {
                let scan = Scan::parse(a)?;
                if scan.names_only {
                    return Err(Error::Arguments);
                }
                Self::Scan(scan)
            }
            [delta, m, options @ ..] if cmd.eq_ignore_ascii_case(b"BR.ZINCRBY") => {
                let id = match options {
                    [] => None,
                    [tag, raw] if tag.eq_ignore_ascii_case(b"ID") => Some(RequestId::parse(raw)?),
                    _ => return Err(Error::Arguments),
                };
                Self::Increment(Score::parse(delta)?, member(m)?, id)
            }
            [a, b, flags @ ..] if cmd.eq_ignore_ascii_case(b"BR.ZRANGE") => {
                let (window, scores) = Window::parse(a, b, flags)?;
                Self::Range(window, scores)
            }
            [a, b] if cmd.eq_ignore_ascii_case(b"BR.ZCOUNT") => Self::Count(Window::score(a, b)?),
            [m, rest @ ..]
                if cmd.eq_ignore_ascii_case(b"BR.ZRANK")
                    || cmd.eq_ignore_ascii_case(b"BR.ZREVRANK") =>
            {
                let with = match rest {
                    [] => false,
                    [flag] if flag.eq_ignore_ascii_case(b"WITHSCORE") => true,
                    _ => return Err(Error::Arguments),
                };
                Self::Rank(member(m)?, cmd.eq_ignore_ascii_case(b"BR.ZREVRANK"), with)
            }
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
        if let Self::Combine(calc) = self {
            return !calc.store;
        }
        !matches!(
            self,
            Self::Add(..) | Self::Trim(_) | Self::Remove(_) | Self::Increment(..)
        )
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

type ScoreBound = (Score, bool);
fn boundary(raw: &[u8]) -> Result<ScoreBound> {
    match raw.strip_prefix(b"(") {
        Some(inner) => Ok((Score::parse(inner)?, false)),
        None => Ok((Score::parse(raw)?, true)),
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Bounds {
    Rank(i64, i64),
    Score(ScoreBound, ScoreBound),
    Lex(Vec<u8>, Vec<u8>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Window {
    bounds: Bounds,
    rev: bool,
    skip: usize,
    take: usize,
}

fn lex(raw: &[u8]) -> Result<Vec<u8>> {
    match raw {
        b"+" | b"-" => Ok(raw.to_vec()),
        [b'[' | b'(', m @ ..] if m.len() <= MAX_FIELD => Ok(raw.to_vec()),
        _ => Err(Error::Arguments),
    }
}

impl Window {
    fn score(a: &[u8], b: &[u8]) -> Result<Self> {
        Ok(Self::parse(a, b, &[b"BYSCORE"])?.0)
    }
    fn parse(a: &[u8], b: &[u8], mut flags: &[&[u8]]) -> Result<(Self, bool)> {
        let (mut rev, mut with, mut score, mut bylex) = (false, false, false, false);
        let mut limit = None;
        while let [flag, tail @ ..] = flags {
            flags = tail;
            if flag.eq_ignore_ascii_case(b"REV") {
                rev = true;
            } else if flag.eq_ignore_ascii_case(b"WITHSCORES") {
                with = true;
            } else if flag.eq_ignore_ascii_case(b"BYSCORE") {
                score = true;
            } else if flag.eq_ignore_ascii_case(b"BYLEX") {
                bylex = true;
            } else if flag.eq_ignore_ascii_case(b"LIMIT") {
                let [off, n, rest @ ..] = tail else {
                    return Err(Error::Arguments);
                };
                limit = Some((
                    integer(off)? as usize,
                    usize::try_from(integer(n)?).unwrap_or(usize::MAX),
                ));
                flags = rest;
            } else {
                return Err(Error::Arguments);
            }
        }
        if bylex && (score || with) || limit.is_some() && !bylex && !score {
            return Err(Error::Arguments);
        }
        let (low, high) = if rev { (b, a) } else { (a, b) };
        let bounds = if bylex {
            Bounds::Lex(lex(low)?, lex(high)?)
        } else if score {
            Bounds::Score(boundary(low)?, boundary(high)?)
        } else {
            Bounds::Rank(integer(a)?, integer(b)?)
        };
        let (skip, take) = limit.unwrap_or((0, usize::MAX));
        Ok((
            Self {
                bounds,
                rev,
                skip,
                take,
            },
            with,
        ))
    }
    pub(crate) fn select(&self, mut items: Vec<(Vec<u8>, Score)>) -> Vec<(Vec<u8>, Score)> {
        if matches!(self.bounds, Bounds::Lex(..)) {
            items.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        }
        if self.rev {
            items.reverse();
        }
        let len = items.len() as i64;
        let index = |v: i64| if v < 0 { len + v } else { v };
        items
            .into_iter()
            .enumerate()
            .filter(|(i, (m, s))| match &self.bounds {
                Bounds::Rank(a, b) => (index(*a)..=index(*b)).contains(&(*i as i64)),
                Bounds::Score((a, incl_a), (b, incl_b)) => {
                    (s > a || *incl_a && s == a) && (s < b || *incl_b && s == b)
                }
                Bounds::Lex(a, b) => {
                    let m = m.as_slice();
                    (a == b"-" || a != b"+" && (m > &a[1..] || a[0] == b'[' && m == &a[1..]))
                        && (b == b"+" || b != b"-" && (m < &b[1..] || b[0] == b'[' && m == &b[1..]))
                }
            })
            .skip(self.skip)
            .take(self.take)
            .map(|(_, item)| item)
            .collect()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Aggregate {
    Sum,
    Min,
    Max,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Calculation {
    pub(crate) op: Algebra,
    pub(crate) store: bool,
    pub(crate) keys: Vec<Vec<u8>>,
    pub(crate) with: bool,
    weights: Vec<Score>,
    aggregate: Aggregate,
}

impl Calculation {
    pub(super) fn parse(cmd: &[u8], slot: u16, mut args: &[&[u8]]) -> Result<Option<Self>> {
        if cmd.len() > 16
            || !cmd
                .get(..4)
                .is_some_and(|s| s.eq_ignore_ascii_case(b"BR.Z"))
        {
            return Ok(None);
        }
        let cmd = cmd.to_ascii_uppercase();
        let store = cmd.ends_with(b"STORE");
        let op = match cmd.as_slice() {
            b"BR.ZUNION" | b"BR.ZUNIONSTORE" => Algebra::Union,
            b"BR.ZINTER" | b"BR.ZINTERSTORE" => Algebra::Intersect,
            b"BR.ZDIFF" | b"BR.ZDIFFSTORE" => Algebra::Difference,
            b"BR.ZINTERCARD" => Algebra::Count(0),
            _ => return Ok(None),
        };
        if store {
            if key_slot(args[0]) != slot {
                return Err(Error::CrossSlot);
            }
            args = &args[1..];
        }
        let [count, tail @ ..] = args else {
            return Err(Error::Arguments);
        };
        let n = usize::try_from(integer(count)?).map_err(|_| Error::Arguments)?;
        if !(1..=16).contains(&n) || n > tail.len() {
            return Err(Error::Arguments);
        }
        let (keys, mut flags) = tail.split_at(n);
        let mut calc = Self {
            keys: set::source_keys(slot, keys)?,
            store,
            op,
            with: false,
            weights: vec![Score::new(1.)?; n],
            aggregate: Aggregate::Sum,
        };
        let weighted = matches!(calc.op, Algebra::Union | Algebra::Intersect);
        while let [tag, rest @ ..] = flags {
            flags = rest;
            if weighted && tag.eq_ignore_ascii_case(b"WEIGHTS") && rest.len() >= n {
                calc.weights = rest[..n]
                    .iter()
                    .map(|s| Score::parse(s))
                    .collect::<Result<_>>()?;
                flags = &rest[n..];
            } else if weighted && tag.eq_ignore_ascii_case(b"AGGREGATE") {
                let [method, tail @ ..] = rest else {
                    return Err(Error::Arguments);
                };
                calc.aggregate = if method.eq_ignore_ascii_case(b"SUM") {
                    Aggregate::Sum
                } else if method.eq_ignore_ascii_case(b"MIN") {
                    Aggregate::Min
                } else if method.eq_ignore_ascii_case(b"MAX") {
                    Aggregate::Max
                } else {
                    return Err(Error::Arguments);
                };
                flags = tail;
            } else if matches!(calc.op, Algebra::Count(_)) && tag.eq_ignore_ascii_case(b"LIMIT") {
                let [limit, tail @ ..] = rest else {
                    return Err(Error::Arguments);
                };
                calc.op =
                    Algebra::Count(usize::try_from(integer(limit)?).map_err(|_| Error::Arguments)?);
                flags = tail;
            } else if !store
                && !matches!(calc.op, Algebra::Count(_))
                && tag.eq_ignore_ascii_case(b"WITHSCORES")
            {
                calc.with = true;
            } else {
                return Err(Error::Arguments);
            }
        }
        Ok(Some(calc))
    }

    // Valkey maps undefined weighted products and sums to zero. Increments
    // reject NaN instead. No NaN is ever encodable in either index.
    pub(crate) fn combine(&self, i: usize, value: Score, old: Option<Score>) -> Result<Score> {
        let product = self.weights[i].value() * value.value();
        let weighted = Score::new(if product.is_nan() { 0. } else { product })?;
        let Some(previous) = old else {
            return Ok(weighted);
        };
        Ok(match self.aggregate {
            Aggregate::Sum => {
                let sum = previous.value() + weighted.value();
                Score::new(if sum.is_nan() { 0. } else { sum })?
            }
            Aggregate::Min => previous.min(weighted),
            Aggregate::Max => previous.max(weighted),
        })
    }
}
