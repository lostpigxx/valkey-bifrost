//! An ordered canonical request without its ID. Reuse protocol validation
//! for archived tokens, lengths, duplicate dependencies and slot checks.
use super::*;
use crate::protocol::{Action, CompareForm, Expiry, MAX_VALUE};

pub(in crate::storage) fn is_compare(raw: &[u8]) -> bool {
    raw.get(16..18) == Some(&[255, 251])
}

pub(in crate::storage) fn encode_compare(op: &Compare, reply: &Reply) -> Result<Vec<u8>> {
    let Reply::Number(n @ (0 | 1)) = reply else {
        return Err(Error::Corrupt);
    };
    let mut bytes = (op.terms.len() as u64).to_be_bytes().to_vec();
    bytes.extend(n.to_be_bytes());
    bytes.extend([255, 251]);
    let mut arg = |v: &[u8]| {
        bytes.extend((v.len() as u32).to_be_bytes());
        bytes.extend(v);
    };
    if op.form == CompareForm::Apply {
        arg(b"BR.APPLY");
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

pub(super) fn decode<'a>(pair: &[u8], mut body: &'a [u8]) -> Result<(Binding<'a>, Reply)> {
    let count = u64::from_be_bytes(pair[..8].try_into().unwrap());
    let result = i64::from_be_bytes(pair[8..].try_into().unwrap());
    if !(1..=12).contains(&count) || !matches!(result, 0 | 1) || body.len() > 5 * MAX_VALUE {
        return Err(Error::Corrupt);
    }
    let mut args = Vec::new();
    while !body.is_empty() {
        let (len, rest) = body.split_at_checked(4).ok_or(Error::Corrupt)?;
        let n = u32::from_be_bytes(len.try_into().unwrap()) as usize;
        if n > MAX_VALUE || args.len() >= 42 {
            return Err(Error::Corrupt);
        }
        let (word, tail) = rest.split_at_checked(n).ok_or(Error::Corrupt)?;
        args.push(word);
        body = tail;
    }
    let idx = match args.first().copied() {
        Some(b"BR.MCAS" | b"BR.APPLY") => 2,
        Some(b"BR.CAS" | b"BR.HCAS" | b"BR.CASDEL" | b"BR.CASTTL") => 1,
        _ => return Err(Error::Corrupt),
    };
    let slot = key_slot(args.get(idx).ok_or(Error::Corrupt)?);
    let request = Request::parse(slot, &args).map_err(|_| Error::Corrupt)?;
    let Operation::Compare(op, None) = request.op else {
        return Err(Error::Corrupt);
    };
    if op.terms.len() as u64 != count {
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
