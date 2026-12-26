//! An ordered canonical request without its ID. Reuse protocol validation
//! for archived tokens, lengths, duplicate dependencies and slot checks.
use super::*;
use crate::protocol::{Action, CompareForm, Expiry, Version, MAX_VALUE};

pub(in crate::storage) fn is_compare(raw: &[u8]) -> bool {
    raw.get(16..18) == Some(&[255, 251])
}

pub(in crate::storage) fn encode_compare(op: &Compare, reply: &Reply) -> Result<Vec<u8>> {
    let versioned = op.form == CompareForm::ApplyVersioned;
    let (n, versions) = match reply {
        Reply::Array(items) if versioned => match items.as_slice() {
            [Reply::Number(n @ (0 | 1)), Reply::Array(v)]
                if v.len() == (*n as usize) * op.terms.len() =>
            {
                (n, v.as_slice())
            }
            _ => return Err(Error::Corrupt),
        },
        Reply::Number(n @ (0 | 1)) if !versioned => (n, &[][..]),
        _ => return Err(Error::Corrupt),
    };
    let mut bytes = (op.terms.len() as u64).to_be_bytes().to_vec();
    bytes.extend(n.to_be_bytes());
    bytes.extend([255, if versioned { 250 } else { 251 }]);
    for value in versions {
        let Reply::Value(Some(token)) = value else {
            return Err(Error::Corrupt);
        };
        let len = u16::try_from(token.len()).map_err(|_| Error::Corrupt)?;
        bytes.extend(len.to_be_bytes());
        bytes.extend(token);
    }
    let mut arg = |v: &[u8]| {
        bytes.extend((v.len() as u32).to_be_bytes());
        bytes.extend(v);
    };
    if versioned || op.form == CompareForm::Apply {
        arg(if versioned { b"BR.APPLYV" } else { b"BR.APPLY" });
        arg(op.terms.len().to_string().as_bytes());
        for term in &op.terms {
            arg(&term.name);
            arg(&term.version.encode(&term.name));
            match &term.action {
                Action::Check => arg(b"CHECK"),
                Action::Delete => arg(b"DEL"),
                Action::Deadline(None) => arg(b"PERSIST"),
                Action::Deadline(Some(ms)) => {
                    arg(b"PEXPIRE");
                    arg(ms.to_string().as_bytes());
                }
                Action::Put(v, expiry) => {
                    match expiry {
                        Expiry::Permanent => arg(b"SET"),
                        Expiry::Keep => arg(b"KEEP"),
                        Expiry::After(ms) => {
                            arg(b"PX");
                            arg(ms.to_string().as_bytes());
                        }
                        _ => return Err(Error::Corrupt),
                    }
                    arg(v);
                }
                Action::Field(..) => return Err(Error::Corrupt),
            }
        }
        if versioned {
            bytes.extend(crc32fast::hash(&bytes).to_be_bytes());
        }
        return Ok(bytes);
    }
    let writes = op
        .terms
        .iter()
        .take_while(|t| t.action != Action::Check)
        .count();
    if op.form == CompareForm::Multi {
        arg(b"BR.MCAS");
        arg(writes.to_string().as_bytes());
    } else {
        arg(match &op.terms[0].action {
            Action::Put(..) => b"BR.CAS",
            Action::Field(..) => b"BR.HCAS",
            Action::Delete => b"BR.CASDEL",
            Action::Deadline(_) => b"BR.CASTTL",
            Action::Check => return Err(Error::Corrupt),
        });
    }
    for (i, t) in op.terms.iter().enumerate() {
        if i == writes {
            arg(b"CHECK");
            arg((op.terms.len() - writes).to_string().as_bytes());
        }
        arg(&t.name);
        arg(&t.version.encode(&t.name));
        match &t.action {
            Action::Put(v, expiry) => {
                arg(v);
                if op.form == CompareForm::Single {
                    match expiry {
                        Expiry::Permanent => {}
                        Expiry::After(ms) => {
                            arg(b"PX");
                            arg(ms.to_string().as_bytes());
                        }
                        Expiry::Keep => arg(b"KEEPTTL"),
                        _ => return Err(Error::Corrupt),
                    }
                }
            }
            Action::Field(field, v) => {
                arg(field);
                arg(v);
            }
            Action::Deadline(None) => arg(b"PERSIST"),
            Action::Deadline(Some(ms)) => {
                arg(b"PX");
                arg(ms.to_string().as_bytes());
            }
            Action::Delete | Action::Check => {}
        }
    }
    Ok(bytes)
}

pub(super) fn decode<'a>(pair: &[u8], body: &'a [u8]) -> Result<(Binding<'a>, Reply)> {
    parse(pair, body, false)
}

fn parse<'a>(pair: &[u8], mut body: &'a [u8], versioned: bool) -> Result<(Binding<'a>, Reply)> {
    let count = u64::from_be_bytes(pair[..8].try_into().unwrap());
    let result = i64::from_be_bytes(pair[8..].try_into().unwrap());
    if !(1..=12).contains(&count) || !matches!(result, 0 | 1) || body.len() > 5 * MAX_VALUE {
        return Err(Error::Corrupt);
    }
    let mut args = Vec::new();
    while !body.is_empty() {
        let (len, rest) = body.split_at_checked(4).ok_or(Error::Corrupt)?;
        let n = u32::from_be_bytes(len.try_into().unwrap()) as usize;
        if n > MAX_VALUE || args.len() >= if versioned { 62 } else { 42 } {
            return Err(Error::Corrupt);
        }
        let (word, tail) = rest.split_at_checked(n).ok_or(Error::Corrupt)?;
        args.push(word);
        body = tail;
    }
    let idx = match args.first().copied() {
        Some(b"BR.MCAS" | b"BR.APPLY" | b"BR.APPLYV") => 2,
        Some(b"BR.CAS" | b"BR.HCAS" | b"BR.CASDEL" | b"BR.CASTTL") => 1,
        _ => return Err(Error::Corrupt),
    };
    let slot = key_slot(args.get(idx).ok_or(Error::Corrupt)?);
    let request = Request::parse(slot, &args).map_err(|_| Error::Corrupt)?;
    let Operation::Compare(op, None) = request.op else {
        return Err(Error::Corrupt);
    };
    if op.terms.len() as u64 != count || versioned != (op.form == CompareForm::ApplyVersioned) {
        return Err(Error::Corrupt);
    }
    if result == 1
        && op.terms.iter().any(|t| match t.action {
            Action::Delete | Action::Deadline(Some(_)) => t.version.kind == 0,
            Action::Deadline(None) => t.version.kind == 0 || t.version.expires == 0,
            Action::Put(..) => t.version.kind > 1,
            Action::Field(..) => !matches!(t.version.kind, 0 | 2),
            Action::Check => false,
        })
    {
        return Err(Error::Corrupt);
    }
    Ok((Binding::Compare(op), Reply::Number(result)))
}

pub(in crate::storage) fn is_versioned(raw: &[u8]) -> bool {
    raw.get(16..18) == Some(&[255, 250])
}

pub(super) fn decode_versioned(raw: &[u8]) -> Result<(Binding<'_>, Reply)> {
    if raw.len() < 22 || raw.len() > 6 * MAX_VALUE {
        return Err(Error::Corrupt);
    }
    let (record, crc) = raw.split_at(raw.len() - 4);
    if crc32fast::hash(record).to_be_bytes() != crc {
        return Err(Error::Corrupt);
    }
    let count = u64::from_be_bytes(record[..8].try_into().unwrap());
    let n = u64::from_be_bytes(record[8..16].try_into().unwrap());
    if n > 1 || !(1..=12).contains(&count) {
        return Err(Error::Corrupt);
    }
    let mut body = &record[18..];
    let mut tokens = Vec::new();
    for _ in 0..n * count {
        tokens.push(take_arg(&mut body, 2 * (MAX_KEY + 55))?);
    }
    let (binding, result) = parse(&record[..16], body, true)?;
    let Binding::Compare(op) = &binding else {
        return Err(Error::Corrupt);
    };
    let mut rows = Vec::new();
    let mut time = None;
    let mut previous = [None; 256];
    for (term, token) in op.terms.iter().zip(tokens) {
        let before = term.version;
        let after = Version::parse(&term.name, token).map_err(|_| Error::Corrupt)?;
        let first = op.terms[0].version;
        if (before.cluster, before.restore, before.owner, before.epoch)
            != (first.cluster, first.restore, first.owner, first.epoch)
        {
            return Err(Error::Corrupt);
        }
        let mut expected = before;
        if term.action != Action::Check {
            let last = &mut previous[stripe(&term.name) as usize];
            if after.revision <= before.revision
                || last.is_some_and(|r| Some(after.revision) != u64::checked_add(r, 1))
            {
                return Err(Error::Corrupt);
            }
            *last = Some(after.revision);
            expected.revision = after.revision;
        }
        let deadline = match &term.action {
            Action::Delete => {
                expected.kind = 0;
                Expiry::Permanent
            }
            Action::Check => Expiry::Keep,
            Action::Deadline(None) => Expiry::Permanent,
            Action::Deadline(Some(ms)) => Expiry::After(*ms),
            Action::Put(_, exp) => {
                expected.kind = 1;
                *exp
            }
            Action::Field(..) => return Err(Error::Corrupt),
        };
        expected.expires = match deadline {
            Expiry::Permanent => 0,
            Expiry::Keep => before.expires,
            Expiry::After(ms) => {
                let now = after.expires.checked_sub(ms).ok_or(Error::Corrupt)?;
                if now == 0 || *time.get_or_insert(now) != now || after.expires > i64::MAX as u64 {
                    return Err(Error::Corrupt);
                }
                after.expires
            }
            _ => return Err(Error::Corrupt),
        };
        if after != expected {
            return Err(Error::Corrupt);
        }
        rows.push(Reply::Value(Some(token.to_vec())));
    }
    if time.is_some_and(|now| {
        op.terms
            .iter()
            .any(|t| t.version.expires != 0 && t.version.expires <= now)
    }) {
        return Err(Error::Corrupt);
    }
    let answer = Reply::Array(vec![result, Reply::Array(rows)]);
    if encode_compare(op, &answer)? != raw {
        return Err(Error::Corrupt);
    }
    Ok((binding, answer))
}
