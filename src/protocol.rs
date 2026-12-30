//! The only accepted argument shapes. Keep keys and values binary-safe.
mod compare;
pub use compare::{Action, Compare, CompareForm, Term};
mod version;
pub use version::Version;
mod hash;
mod list;
pub use list::ListOp;
mod score;
pub use score::Score;
mod set;
mod zset;
pub use set::{Algebra, SetOp};
pub use zset::{Calculation, ZOp};
mod scan;
pub use hash::{HashOp, MAX_FIELD};
pub use scan::{Scan, SlotScan};
pub const MAX_KEY: usize = 4096;
pub const MAX_VALUE: usize = 1024 * 1024;
pub const MAX_MULTI_KEYS: usize = 16;
pub type Result<T> = std::result::Result<T, Error>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    StaleCursor,
    WrongType,
    NoKey,
    SameKey,
    BadIndex,
    Arguments,
    CrossSlot,
    TooLarge,
    Float,
    Integer,
    Overflow,
    Expiration,
    Corrupt,
    ArchiveLimit,
    ShardLimit,
    SnapshotExpired,
    NotEmpty,
    Fenced,
    IdConflict,
    IdExpired,
    Unavailable,
    Unknown,
    Timeout,
}

impl Error {
    pub fn message(self) -> &'static str {
        match self {
            Self::StaleCursor => "STALECURSOR collection changed, restart from 0",
            Self::SameKey => "ERR source and destination objects are the same",
            Self::NoKey => "ERR no such key",
            Self::BadIndex => "ERR index out of range",
            Self::WrongType => "WRONGTYPE Operation against a key holding the wrong kind of value",
            Self::CrossSlot => "CROSSSLOT keys must belong to one slot",
            Self::Arguments => "ERR wrong number of arguments or syntax error",
            Self::TooLarge => "ERR key or value too large",
            Self::Float => "ERR value is not a valid float",
            Self::Integer => "ERR value is not an integer or out of range",
            Self::Overflow => "ERR increment or decrement would overflow",
            Self::Expiration => "ERR invalid expire time",
            Self::ShardLimit => "ERR sharded snapshot exceeds resource limit",
            Self::ArchiveLimit => "ERR snapshot exceeds 64 MiB or 65536 records",
            Self::SnapshotExpired => "ERR snapshot expired at PD GC safe point",
            Self::NotEmpty => "ERR restore requires an empty Bifrost namespace",
            Self::Corrupt => "ERR invalid Bifrost record",
            Self::IdConflict => "IDCONFLICT different request for this key and ID",
            Self::IdExpired => "IDEXPIRED result unavailable, do not replay",
            Self::Fenced => "FENCED slot owner or epoch mismatch",
            Self::Unavailable => "ERR storage unavailable",
            Self::Unknown => "UNKNOWN write outcome uncertain, do not replay blindly",
            Self::Timeout => "ERR storage read timeout",
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Reply {
    Array(Vec<Reply>),
    Scored(Vec<(Vec<u8>, Score)>, bool),
    ZScan(Vec<u8>, Vec<(Vec<u8>, Score)>),
    Status(Option<Box<Reply>>),
    NullArray,
    Rank(i64, Score),
    Score(Option<Score>),
    Scores(Vec<Option<Score>>),
    Type(&'static str),
    Ok,
    Value(Option<Vec<u8>>),
    Number(i64),
    Values(Vec<Option<Vec<u8>>>),
    Set(Vec<Vec<u8>>),
    Numbers(Vec<i64>),
    Map(Vec<(Vec<u8>, Vec<u8>)>),
    Scan(Vec<u8>, Vec<Vec<u8>>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransferMode {
    Rename,
    RenameNx,
    Copy,
    Replace,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KeyOp {
    Transfer { dest: Vec<u8>, mode: TransferMode },
    Delete(Vec<Vec<u8>>),
    SetAbsent(Vec<(Vec<u8>, Vec<u8>)>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VersionRead {
    Type,
    Get,
    Many(Vec<Vec<u8>>),
    Metadata(Vec<Vec<u8>>),
    Fields(Vec<Vec<u8>>, bool),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Operation {
    Compare(Compare, Option<RequestId>),
    Versioned(VersionRead),
    Keys(KeyOp, Option<RequestId>),
    ExistsMany(Vec<Vec<u8>>),
    SlotScan(SlotScan),
    Hash(HashOp),
    Members(SetOp),
    Sorted(ZOp),
    List(ListOp, Option<RequestId>),
    Type,
    Get,
    MGet(Vec<Vec<u8>>),
    MSet(std::collections::BTreeMap<Vec<u8>, Vec<u8>>),
    Exists,
    Ttl { millis: bool },
    Set(Vec<u8>, SetOptions),
    Expire(u64),
    Persist,
    GetDel,
    GetEx(Expiry),
    Del,
    IncrBy(i64),
    IncrOnce(i64, RequestId),
    Result(RequestId),
    ResultStatus(RequestId),
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Expiry {
    #[default]
    Permanent,
    Keep,
    After(u64),
    // Original BR.SET EX permits the entire on-disk u64 millisecond range.
    SetEx(u64),
    At(u64),
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Condition {
    #[default]
    Always,
    Absent,
    Present,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SetOptions {
    pub condition: Condition,
    pub expiry: Expiry,
}

fn duration(raw: &[u8], seconds: bool, allow_delete: bool) -> Result<u64> {
    let n = integer(raw).map_err(|_| Error::Expiration)?;
    duration_ms(n, seconds, allow_delete)
}

fn duration_ms(n: i64, seconds: bool, allow_delete: bool) -> Result<u64> {
    if n <= 0 {
        return if allow_delete {
            Ok(0)
        } else {
            Err(Error::Expiration)
        };
    }
    let scale = if seconds { 1000 } else { 1 };
    n.checked_mul(scale)
        .map(|n| n as u64)
        .ok_or(Error::Expiration)
}

fn expiry(unit: &[u8], raw: &[u8], allow_absolute: bool) -> Result<Expiry> {
    if !allow_absolute && unit.eq_ignore_ascii_case(b"EX") {
        let seconds = integer(raw).map_err(|_| Error::Expiration)?;
        if seconds <= 0 {
            return Err(Error::Expiration);
        }
        return (seconds as u64)
            .checked_mul(1000)
            .map(Expiry::SetEx)
            .ok_or(Error::Expiration);
    }
    if unit.eq_ignore_ascii_case(b"EX") || unit.eq_ignore_ascii_case(b"PX") {
        return Ok(Expiry::After(duration(
            raw,
            unit.eq_ignore_ascii_case(b"EX"),
            false,
        )?));
    }
    if allow_absolute && (unit.eq_ignore_ascii_case(b"EXAT") || unit.eq_ignore_ascii_case(b"PXAT"))
    {
        return Ok(Expiry::At(duration(
            raw,
            unit.eq_ignore_ascii_case(b"EXAT"),
            false,
        )?));
    }
    Err(Error::Arguments)
}

impl SetOptions {
    fn parse(mut args: &[&[u8]]) -> Result<Self> {
        let mut opts = Self::default();
        while let [tag, rest @ ..] = args {
            args = rest;
            if tag.eq_ignore_ascii_case(b"NX") || tag.eq_ignore_ascii_case(b"XX") {
                if opts.condition != Condition::Always {
                    return Err(Error::Arguments);
                }
                opts.condition = if tag.eq_ignore_ascii_case(b"NX") {
                    Condition::Absent
                } else {
                    Condition::Present
                };
            } else {
                if opts.expiry != Expiry::Permanent {
                    return Err(Error::Arguments);
                }
                opts.expiry = if tag.eq_ignore_ascii_case(b"KEEPTTL") {
                    Expiry::Keep
                } else {
                    let [raw, tail @ ..] = rest else {
                        return Err(Error::Arguments);
                    };
                    args = tail;
                    expiry(tag, raw, false)?
                };
            }
        }
        Ok(opts)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RequestId {
    pub(crate) deadline: u64,
    pub(crate) nonce: Vec<u8>,
}

impl RequestId {
    fn parse(raw: &[u8]) -> Result<Self> {
        let colon = raw
            .iter()
            .position(|&c| c == b':')
            .ok_or(Error::Arguments)?;
        let deadline = integer(&raw[..colon]).map_err(|_| Error::Arguments)?;
        let nonce = &raw[colon + 1..];
        if deadline <= 0 || !(1..=64).contains(&nonce.len()) {
            return Err(Error::Arguments);
        }
        Ok(Self {
            deadline: deadline as u64,
            nonce: nonce.to_vec(),
        })
    }

    pub(crate) fn check(&self, now: u64) -> Result<()> {
        if self.deadline <= now {
            Err(Error::IdExpired)
        } else if self.deadline - now > 86_400_000 {
            Err(Error::Expiration)
        } else {
            Ok(())
        }
    }
}

#[derive(Debug)]
pub struct Request {
    pub(crate) key: Vec<u8>,
    pub(crate) slot: u16,
    pub(crate) op: Operation,
}

pub(crate) fn integer(bytes: &[u8]) -> Result<i64> {
    if bytes.len() > 20 {
        return Err(Error::Integer);
    }
    let n: i64 = std::str::from_utf8(bytes)
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or(Error::Integer)?;
    if n.to_string().as_bytes() != bytes {
        return Err(Error::Integer);
    }
    Ok(n)
}

// Valkey CRC16/XMODEM. Only the first brace pair can be a hash tag.
// Also used when validating records outside of the Valkey process.
pub(crate) fn key_slot(key: &[u8]) -> u16 {
    let tag = key.iter().position(|&b| b == b'{').and_then(|at| {
        let tail = &key[at + 1..];
        let end = tail.iter().position(|&b| b == b'}')?;
        (end > 0).then_some(&tail[..end])
    });
    let mut crc = 0u16;
    for &b in tag.unwrap_or(key) {
        crc ^= u16::from(b) << 8;
        for _ in 0..8 {
            crc = if crc & 0x8000 != 0 {
                (crc << 1) ^ 0x1021
            } else {
                crc << 1
            };
        }
    }
    crc & 0x3fff
}

fn validate_keys(slot: u16, args: &[&[u8]], write: bool) -> Result<()> {
    let step = if write { 2 } else { 1 };
    if args.len() > MAX_MULTI_KEYS * step || !args.len().is_multiple_of(step) {
        return Err(Error::Arguments);
    }
    let mut bytes = 0;
    for pair in args.chunks_exact(step) {
        if pair[0].len() > MAX_KEY {
            return Err(Error::TooLarge);
        }
        if key_slot(pair[0]) != slot {
            return Err(Error::CrossSlot);
        }
        if write {
            bytes += pair[1].len();
            if pair[1].len() > MAX_VALUE || bytes > 4 * MAX_VALUE {
                return Err(Error::TooLarge);
            }
        }
    }
    Ok(())
}

fn multi(slot: u16, args: &[&[u8]], write: bool) -> Result<Operation> {
    validate_keys(slot, args, write)?;
    if write {
        let mut pairs = std::collections::BTreeMap::new();
        for pair in args.as_chunks::<2>().0 {
            pairs.insert(pair[0].to_vec(), pair[1].to_vec());
        }
        Ok(Operation::MSet(pairs))
    } else {
        Ok(Operation::MGet(args.iter().map(|k| k.to_vec()).collect()))
    }
}

impl KeyOp {
    fn set_absent(args: &[&[u8]]) -> Self {
        Self::SetAbsent(
            args.as_chunks::<2>()
                .0
                .iter()
                .map(|[k, v]| (k.to_vec(), v.to_vec()))
                .collect(),
        )
    }
}

impl Request {
    #[cfg(feature = "resp-prototype")]
    fn standard_set(args: &[&[u8]]) -> Result<Self> {
        let [key, value, options @ ..] = args else {
            return Err(Error::Arguments);
        };
        if key.len() > MAX_KEY || value.len() > MAX_VALUE {
            return Err(Error::TooLarge);
        }
        // Unlike BR.SET EX, both standard units require a signed millisecond
        // deadline. After also checks the sum with PD time once locks are held.
        let expiry = match options {
            [] => Expiry::Permanent,
            [unit, raw] if unit.eq_ignore_ascii_case(b"EX") || unit.eq_ignore_ascii_case(b"PX") => {
                Expiry::After(duration_ms(
                    integer(raw)?,
                    unit.eq_ignore_ascii_case(b"EX"),
                    false,
                )?)
            }
            _ => return Err(Error::Arguments),
        };
        Ok(Self {
            slot: key_slot(key),
            key: key.to_vec(),
            op: Operation::Set(
                value.to_vec(),
                SetOptions {
                    expiry,
                    ..Default::default()
                },
            ),
        })
    }

    /// None means the command is outside the prototype. A recognized command with bad
    /// arguments can return an error without changing the connection state.
    #[cfg(feature = "resp-prototype")]
    pub fn parse_standard(args: &[&[u8]]) -> Option<Result<Self>> {
        // Allow only the tested shapes. Never expose module extensions such
        // as INCRBY ... ID or additional SET options by stripping BR. globally.
        const FORMS: &[(&[u8], std::ops::RangeInclusive<usize>)] = &[
            (b"BR.GET", 1..=1),
            (b"BR.DEL", 1..=MAX_MULTI_KEYS),
            (b"BR.INCRBY", 2..=2),
            (b"BR.EXPIRE", 2..=2),
            (b"BR.PTTL", 1..=1),
        ];
        let (cmd, tail) = args.split_first()?;
        if cmd.eq_ignore_ascii_case(b"SET") {
            return Some(Self::standard_set(tail));
        }
        let (name, count) = FORMS
            .iter()
            .find(|(name, _)| cmd.eq_ignore_ascii_case(&name[3..]))?;
        if !count.contains(&tail.len()) {
            return Some(Err(Error::Arguments));
        }
        let key = tail[0];
        if key.len() > MAX_KEY {
            return Some(Err(Error::TooLarge));
        }
        let mut mapped = args.to_vec();
        mapped[0] = name;
        Some(Self::parse(key_slot(key), &mapped))
    }

    // Valkey supplies the slot. The caller must use the same slot for a given key.
    pub fn parse(slot: u16, args: &[&[u8]]) -> Result<Self> {
        let [cmd, key, tail @ ..] = args else {
            return Err(Error::Arguments);
        };
        if slot >= 16384 {
            return Err(Error::Arguments);
        }
        if cmd.eq_ignore_ascii_case(b"BR.APPLY") || cmd.eq_ignore_ascii_case(b"BR.APPLYV") {
            return Compare::apply(slot, args);
        }
        if cmd.eq_ignore_ascii_case(b"BR.MCAS") {
            return Compare::multi(slot, key, tail);
        }
        if cmd.eq_ignore_ascii_case(b"BR.DELID") || cmd.eq_ignore_ascii_case(b"BR.MSETNXID") {
            let [first, ..] = tail else {
                return Err(Error::Arguments);
            };
            let id = RequestId::parse(key)?;
            let write = cmd.eq_ignore_ascii_case(b"BR.MSETNXID");
            validate_keys(slot, tail, write)?;
            let op = if write {
                KeyOp::set_absent(tail)
            } else {
                KeyOp::Delete(tail.iter().map(|k| k.to_vec()).collect())
            };
            return Ok(Self {
                slot,
                key: first.to_vec(),
                op: Operation::Keys(op, Some(id)),
            });
        }
        let (tail, transfer_id) = if cmd.eq_ignore_ascii_case(b"BR.COPY")
            || cmd.eq_ignore_ascii_case(b"BR.RENAME")
            || cmd.eq_ignore_ascii_case(b"BR.RENAMENX")
        {
            match tail {
                [rest @ .., tag, id] if !rest.is_empty() && tag.eq_ignore_ascii_case(b"ID") => {
                    (rest, Some(RequestId::parse(id)?))
                }
                _ => (tail, None),
            }
        } else {
            (tail, None)
        };
        if key.len() > MAX_KEY {
            return Err(Error::TooLarge);
        }
        if let Some(calc) = Calculation::parse(cmd, slot, &args[1..])? {
            let name = if calc.store {
                key.to_vec()
            } else {
                calc.keys[0].clone()
            };
            return Ok(Self {
                key: name,
                slot,
                op: Operation::Sorted(ZOp::Combine(Box::new(calc))),
            });
        }
        if let Some(op) = SetOp::algebra(cmd, slot, &args[1..])? {
            let first = if cmd.eq_ignore_ascii_case(b"BR.SINTERCARD") {
                args[2]
            } else {
                key
            };
            return Ok(Self {
                key: first.to_vec(),
                slot,
                op: Operation::Members(op),
            });
        }
        let op = match tail {
            _ if cmd.eq_ignore_ascii_case(b"BR.CAS")
                || cmd.eq_ignore_ascii_case(b"BR.CASDEL")
                || cmd.eq_ignore_ascii_case(b"BR.CASTTL")
                || cmd.eq_ignore_ascii_case(b"BR.HCAS") =>
            {
                Compare::single(cmd, key, tail)?
            }
            [] if cmd.eq_ignore_ascii_case(b"BR.VERSION") => {
                Operation::Versioned(VersionRead::Type)
            }
            [] if cmd.eq_ignore_ascii_case(b"BR.GETV") => Operation::Versioned(VersionRead::Get),
            _ if cmd.eq_ignore_ascii_case(b"BR.HGETV")
                || cmd.eq_ignore_ascii_case(b"BR.HMGETV") =>
            {
                let multi = cmd.eq_ignore_ascii_case(b"BR.HMGETV");
                if tail.is_empty() || tail.len() > if multi { 16 } else { 1 } {
                    return Err(Error::Arguments);
                }
                if tail.iter().any(|f| f.len() > MAX_FIELD) {
                    return Err(Error::TooLarge);
                }
                Operation::Versioned(VersionRead::Fields(
                    tail.iter().map(|f| f.to_vec()).collect(),
                    multi,
                ))
            }
            _ if cmd.eq_ignore_ascii_case(b"BR.MGETV")
                || cmd.eq_ignore_ascii_case(b"BR.MVERSION") =>
            {
                validate_keys(slot, &args[1..], false)?;
                let names = args[1..].iter().map(|k| k.to_vec()).collect();
                Operation::Versioned(if cmd.eq_ignore_ascii_case(b"BR.MVERSION") {
                    VersionRead::Metadata(names)
                } else {
                    VersionRead::Many(names)
                })
            }
            _ if cmd
                .get(..4)
                .is_some_and(|s| s.eq_ignore_ascii_case(b"BR.Z")) =>
            {
                Operation::Sorted(ZOp::parse(cmd, tail)?)
            }
            _ if cmd
                .get(..4)
                .is_some_and(|s| s.eq_ignore_ascii_case(b"BR.H")) =>
            {
                Operation::Hash(HashOp::parse(cmd, tail)?)
            }
            _ if cmd.eq_ignore_ascii_case(b"BR.SLOTSCAN") => {
                Operation::SlotScan(SlotScan::parse(tail)?)
            }
            _ if cmd.eq_ignore_ascii_case(b"BR.MGET") => multi(slot, &args[1..], false)?,
            [dest, opts @ ..] if cmd.eq_ignore_ascii_case(b"BR.COPY") => {
                validate_keys(slot, &args[1..3], false)?;
                if key == dest {
                    return Err(Error::SameKey);
                }
                let mode = match opts {
                    [] => TransferMode::Copy,
                    [opt] if opt.eq_ignore_ascii_case(b"REPLACE") => TransferMode::Replace,
                    _ => return Err(Error::Arguments),
                };
                Operation::Keys(
                    KeyOp::Transfer {
                        dest: dest.to_vec(),
                        mode,
                    },
                    transfer_id,
                )
            }
            [dest]
                if cmd.eq_ignore_ascii_case(b"BR.RENAME")
                    || cmd.eq_ignore_ascii_case(b"BR.RENAMENX") =>
            {
                validate_keys(slot, &args[1..3], false)?;
                Operation::Keys(
                    KeyOp::Transfer {
                        dest: dest.to_vec(),
                        mode: if cmd.eq_ignore_ascii_case(b"BR.RENAMENX") {
                            TransferMode::RenameNx
                        } else {
                            TransferMode::Rename
                        },
                    },
                    transfer_id,
                )
            }
            _ if cmd.eq_ignore_ascii_case(b"BR.MSETNX") => {
                validate_keys(slot, &args[1..], true)?;
                Operation::Keys(KeyOp::set_absent(&args[1..]), None)
            }
            _ if cmd.eq_ignore_ascii_case(b"BR.MSET") => multi(slot, &args[1..], true)?,
            [] if cmd.eq_ignore_ascii_case(b"BR.GET") => Operation::Get,
            [] if cmd.eq_ignore_ascii_case(b"BR.TYPE") => Operation::Type,
            [] if cmd.eq_ignore_ascii_case(b"BR.EXISTS") => Operation::Exists,
            [] if cmd.eq_ignore_ascii_case(b"BR.DEL") => Operation::Del,
            _ if cmd.eq_ignore_ascii_case(b"BR.EXISTS") || cmd.eq_ignore_ascii_case(b"BR.DEL") => {
                validate_keys(slot, &args[1..], false)?;
                let keys = args[1..].iter().map(|k| k.to_vec()).collect();
                if cmd.eq_ignore_ascii_case(b"BR.EXISTS") {
                    Operation::ExistsMany(keys)
                } else {
                    Operation::Keys(KeyOp::Delete(keys), None)
                }
            }
            [] if cmd.eq_ignore_ascii_case(b"BR.TTL") => Operation::Ttl { millis: false },
            [] if cmd.eq_ignore_ascii_case(b"BR.PTTL") => Operation::Ttl { millis: true },
            [] if cmd.eq_ignore_ascii_case(b"BR.PERSIST") => Operation::Persist,
            [] if cmd.eq_ignore_ascii_case(b"BR.GETDEL") => Operation::GetDel,
            [] if cmd.eq_ignore_ascii_case(b"BR.INCR") => Operation::IncrBy(1),
            [] if cmd.eq_ignore_ascii_case(b"BR.DECR") => Operation::IncrBy(-1),
            [n] if cmd.eq_ignore_ascii_case(b"BR.EXPIRE") => {
                Operation::Expire(duration(n, true, true)?)
            }
            [n] if cmd.eq_ignore_ascii_case(b"BR.PEXPIRE") => {
                Operation::Expire(duration(n, false, true)?)
            }
            [] if cmd.eq_ignore_ascii_case(b"BR.GETEX") => Operation::Get,
            [flag]
                if cmd.eq_ignore_ascii_case(b"BR.GETEX")
                    && flag.eq_ignore_ascii_case(b"PERSIST") =>
            {
                Operation::GetEx(Expiry::Permanent)
            }
            [unit, n] if cmd.eq_ignore_ascii_case(b"BR.GETEX") => {
                Operation::GetEx(expiry(unit, n, true)?)
            }
            [id, status]
                if cmd.eq_ignore_ascii_case(b"BR.RESULT")
                    && status.eq_ignore_ascii_case(b"WITHSTATUS") =>
            {
                Operation::ResultStatus(RequestId::parse(id)?)
            }
            [id] if cmd.eq_ignore_ascii_case(b"BR.RESULT") => {
                Operation::Result(RequestId::parse(id)?)
            }
            [delta, tag, id]
                if cmd.eq_ignore_ascii_case(b"BR.INCRBY") && tag.eq_ignore_ascii_case(b"ID") =>
            {
                Operation::IncrOnce(integer(delta)?, RequestId::parse(id)?)
            }
            [delta] if cmd.eq_ignore_ascii_case(b"BR.INCRBY") => Operation::IncrBy(integer(delta)?),
            [value, options @ ..] if cmd.eq_ignore_ascii_case(b"BR.SET") => {
                if value.len() > MAX_VALUE {
                    return Err(Error::TooLarge);
                }
                Operation::Set(value.to_vec(), SetOptions::parse(options)?)
            }
            _ if cmd
                .get(..4)
                .is_some_and(|s| s.eq_ignore_ascii_case(b"BR.S")) =>
            {
                Operation::Members(SetOp::parse(cmd, tail)?)
            }
            _ => ListOp::request(slot, cmd, key, tail)?,
        };
        Ok(Self {
            slot,
            key: key.to_vec(),
            op,
        })
    }

    pub fn is_read(&self) -> bool {
        if let Operation::List(op, _) = &self.op {
            return op.is_read();
        }
        if let Operation::Sorted(op) = &self.op {
            return op.is_read();
        }
        if let Operation::Members(op) = &self.op {
            return op.is_read();
        }
        if let Operation::Hash(op) = &self.op {
            return op.is_read();
        }
        matches!(
            self.op,
            Operation::Get
                | Operation::Type
                | Operation::MGet(_)
                | Operation::Versioned(_)
                | Operation::ExistsMany(_)
                | Operation::SlotScan(_)
                | Operation::Exists
                | Operation::Ttl { .. }
                | Operation::Result(_)
                | Operation::ResultStatus(_)
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "resp-prototype")]
    #[test]
    fn standard_forms_are_explicit_and_keep_the_module_grammar_private() {
        let parse = Request::parse_standard;
        assert!(parse(&[b"BR.GET", b"k"]).is_none());
        assert!(parse(&[b"SETNX", b"k", b"v"]).is_none());
        for args in [
            &[b"DEL".as_slice()][..],
            &[b"PTTL", b"k", b"extra"],
            &[b"SET", b"k", b"v", b"EX"],
            &[b"SET", b"k", b"v", b"PX", b"1", b"EX", b"1"],
            &[b"SET", b"k", b"v", b"EX", b"1", b"EX", b"2"],
            &[b"SET", b"k", b"v", b"NX", b"1"],
            &[b"SET", b"k", b"v", b"KEEPTTL"],
            &[b"SET", b"k", b"v", b"EXAT", b"1"],
            &[b"EXPIRE", b"k", b"1", b"NX"],
            &[b"INCRBY", b"k", b"1", b"ID", b"123:foo"],
        ] {
            assert_eq!(parse(args).unwrap().unwrap_err(), Error::Arguments);
        }
        let del = parse(&[b"dEl", b"{demo}a", b"{demo}b"]).unwrap().unwrap();
        assert_eq!(del.slot, 903);
        assert!(!del.is_read());
        assert!(parse(&[b"pttl", b"k"]).unwrap().unwrap().is_read());
        assert_eq!(
            parse(&[b"DEL", b"{a}k", b"{b}k"]).unwrap().unwrap_err(),
            Error::CrossSlot
        );
    }

    #[cfg(feature = "resp-prototype")]
    #[test]
    fn standard_set_uses_one_signed_relative_expiry() {
        let parse = |unit: &[u8], ttl: &[u8]| {
            Request::parse_standard(&[b"sEt", b"{demo}a", b"\0\xff", unit, ttl]).unwrap()
        };
        for (unit, ms) in [(b"eX", 2000), (b"Px", 2)] {
            let req = parse(unit, b"2").unwrap();
            assert_eq!(req.slot, 903);
            assert_eq!(req.key, b"{demo}a");
            assert_eq!(
                req.op,
                Operation::Set(
                    vec![0, 255],
                    SetOptions {
                        condition: Condition::Always,
                        expiry: Expiry::After(ms),
                    }
                )
            );
            for bad in [b"".as_slice(), b"01", b"+1", b"1.5", b"9223372036854775808"] {
                assert_eq!(parse(unit, bad).unwrap_err(), Error::Integer);
            }
            for bad in [b"0".as_slice(), b"-1", b"-9223372036854775808"] {
                assert_eq!(parse(unit, bad).unwrap_err(), Error::Expiration);
            }
        }
        assert_eq!(
            parse(b"EX", b"9223372036854776").unwrap_err(),
            Error::Expiration
        );
        assert!(parse(b"PX", b"9223372036854775807").is_ok());
    }

    #[test]
    fn reject_invalid_commands() {
        for args in [
            &[b"BR.SCAN".as_slice(), b"k"][..],
            &[b"GET", b"k"],
            &[b"BR.DEL"],
            &[b"BR.SET", b"k", b"v", b"EX"],
            &[b"BR.GET"],
        ] {
            assert_eq!(Request::parse(0, args).unwrap_err(), Error::Arguments);
        }
        for bad in [b"0".as_slice(), b"-1", b"1.1", b"9223372036854775807"] {
            assert_eq!(
                Request::parse(1, &[b"BR.SET", b"", b"", b"EX", bad]).unwrap_err(),
                Error::Expiration
            );
        }
        let r = Request::parse(16383, &[b"br.set", b"\xff\0", b"", b"ex", b"2"]).unwrap();
        assert_eq!(
            (r.slot, r.key, r.op),
            (
                16383,
                b"\xff\0".to_vec(),
                Operation::Set(
                    vec![],
                    SetOptions {
                        expiry: Expiry::SetEx(2000),
                        ..Default::default()
                    }
                )
            )
        );
        assert_eq!(
            Request::parse(0, &[b"BR.GET", &vec![1; MAX_KEY + 1]]).unwrap_err(),
            Error::TooLarge
        );
        assert_eq!(
            Request::parse(0, &[b"BR.SET", b"k", &vec![1; MAX_VALUE + 1]]).unwrap_err(),
            Error::TooLarge
        );
    }
    #[test]
    fn canonical_integer() {
        for n in [i64::MIN, 0, i64::MAX] {
            assert_eq!(integer(n.to_string().as_bytes()), Ok(n));
        }
        for bad in [
            b"".as_slice(),
            b"+1",
            b"-0",
            b" 1",
            b"1 ",
            b"00",
            b"01",
            b"1\0",
            b"-9223372036854775809",
        ] {
            assert_eq!(integer(bad), Err(Error::Integer));
        }
    }
}
