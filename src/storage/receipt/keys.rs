//! Preserve the ordered request, including duplicate names and overwritten values.
use super::*;
use crate::protocol::MAX_VALUE;

pub(in crate::storage) fn is_keys(raw: &[u8]) -> bool {
    raw.get(16..18) == Some(&[255, 252])
}

pub(in crate::storage) fn encode_keys(op: &KeyOp, reply: &Reply) -> Result<Vec<u8>> {
    let result = match reply {
        Reply::Ok => -1,
        Reply::Number(n) => *n,
        _ => return Err(Error::Corrupt),
    };
    let (tag, n) = match op {
        KeyOp::Delete(names) => (0, names.len()),
        KeyOp::SetAbsent(pairs) => (1, pairs.len()),
        KeyOp::Transfer { mode, .. } => (
            match mode {
                TransferMode::Rename => 2,
                TransferMode::RenameNx => 3,
                TransferMode::Copy => 4,
                TransferMode::Replace => 5,
            },
            1,
        ),
    };
    let mut raw = (n as u64).to_be_bytes().to_vec();
    raw.extend(result.to_be_bytes());
    raw.extend([255, 252, tag]);
    let mut append = |k: &[u8]| {
        raw.extend((k.len() as u32).to_be_bytes());
        raw.extend(k);
    };
    match op {
        KeyOp::Delete(names) => {
            for k in names {
                append(k);
            }
        }
        KeyOp::SetAbsent(pairs) => {
            for (k, v) in pairs {
                append(k);
                append(v);
            }
        }
        KeyOp::Transfer { dest, .. } => append(dest),
    }
    Ok(raw)
}

fn take<'a>(rest: &mut &'a [u8], limit: usize) -> Result<&'a [u8]> {
    let (len, bytes) = rest.split_at_checked(4).ok_or(Error::Corrupt)?;
    let n = u32::from_be_bytes(len.try_into().unwrap()) as usize;
    if n > limit {
        return Err(Error::Corrupt);
    }
    let (v, tail) = bytes.split_at_checked(n).ok_or(Error::Corrupt)?;
    *rest = tail;
    Ok(v)
}

pub(super) fn decode<'a>(pair: &[u8], suffix: &'a [u8]) -> Result<(Binding<'a>, Reply)> {
    let n = u64::from_be_bytes(pair[..8].try_into().unwrap());
    let result = i64::from_be_bytes(pair[8..].try_into().unwrap());
    if !(1..=16).contains(&n) {
        return Err(Error::Corrupt);
    }
    let (&tag, mut rest) = suffix.split_first().ok_or(Error::Corrupt)?;
    let op = match tag {
        0 => {
            let names = (0..n)
                .map(|_| take(&mut rest, MAX_KEY).map(<[u8]>::to_vec))
                .collect::<Result<Vec<_>>>()?;
            let distinct = names
                .iter()
                .collect::<std::collections::BTreeSet<_>>()
                .len();
            if !(0..=distinct as i64).contains(&result) {
                return Err(Error::Corrupt);
            }
            KeyOp::Delete(names)
        }
        1 if matches!(result, 0 | 1) => {
            let mut pairs = Vec::new();
            let mut total = 0;
            for _ in 0..n {
                let k = take(&mut rest, MAX_KEY)?;
                let v = take(&mut rest, MAX_VALUE)?;
                total += v.len();
                if total > 4 * MAX_VALUE {
                    return Err(Error::Corrupt);
                }
                pairs.push((k.to_vec(), v.to_vec()));
            }
            KeyOp::SetAbsent(pairs)
        }
        2..=5 if n == 1 => {
            let mode = match (tag, result) {
                (2, -1) => TransferMode::Rename,
                (3, 0 | 1) => TransferMode::RenameNx,
                (4, 0 | 1) => TransferMode::Copy,
                (5, 0 | 1) => TransferMode::Replace,
                _ => return Err(Error::Corrupt),
            };
            KeyOp::Transfer {
                dest: take(&mut rest, MAX_KEY)?.to_vec(),
                mode,
            }
        }
        _ => return Err(Error::Corrupt),
    };
    if !rest.is_empty() {
        return Err(Error::Corrupt);
    }
    Ok((
        Binding::Keys(op),
        if result == -1 {
            Reply::Ok
        } else {
            Reply::Number(result)
        },
    ))
}

pub(super) fn validate(op: &KeyOp, slot: u16, name: &[u8]) -> Result<()> {
    let correct = match op {
        KeyOp::Delete(names) => names[0] == name && names.iter().all(|k| key_slot(k) == slot),
        KeyOp::SetAbsent(pairs) => {
            pairs[0].0 == name && pairs.iter().all(|(k, _)| key_slot(k) == slot)
        }
        KeyOp::Transfer { mode, dest } => {
            key_slot(dest) == slot
                && (name != dest || matches!(mode, TransferMode::Rename | TransferMode::RenameNx))
        }
    };
    if correct {
        Ok(())
    } else {
        Err(Error::Corrupt)
    }
}
