//! The first two i64 fields hold the argument and response counts.
//! -1 denotes an omitted count or a null result. FFFD is outside the
//! Hash field length domain. All binary values have explicit lengths.
use super::*;
use crate::storage::object::MAX_FIELDS;

const POP: u8 = 0;
const PUSH: u8 = 2;
const MOVE: u8 = 6;
const RPOPLPUSH: u8 = 10;

pub(in crate::storage) fn is_list(raw: &[u8]) -> bool {
    raw.get(16..18) == Some(&[255, 253])
}

fn arg(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend((bytes.len() as u16).to_be_bytes());
    out.extend(bytes);
}

pub(in crate::storage) fn encode_list(op: &ListOp, reply: &Reply) -> Result<Vec<u8>> {
    let (count, tag) = match op {
        ListOp::Pop { left, count } => (count.map_or(-1, |n| n as i64), POP + u8::from(*left)),
        ListOp::Push {
            left,
            existing,
            values,
        } => (
            values.len() as i64,
            PUSH + u8::from(*left) + 2 * u8::from(*existing),
        ),
        ListOp::Move {
            from_left,
            to_left,
            legacy,
            ..
        } => (
            0,
            if *legacy {
                RPOPLPUSH
            } else {
                MOVE + u8::from(*from_left) + 2 * u8::from(*to_left)
            },
        ),
        _ => return Err(Error::Corrupt),
    };
    let size = match reply {
        Reply::Value(None) | Reply::NullArray => -1,
        Reply::Value(Some(_)) => 1,
        Reply::Values(items) => items.len() as i64,
        Reply::Number(n) => *n,
        _ => return Err(Error::Corrupt),
    };
    let mut raw = count.to_be_bytes().to_vec();
    raw.extend(size.to_be_bytes());
    raw.extend([255, 253, tag]);
    match op {
        ListOp::Move { dest, .. } => arg(&mut raw, dest),
        ListOp::Push { values, .. } => {
            for v in values {
                arg(&mut raw, v);
            }
        }
        _ => {}
    }
    match reply {
        Reply::Value(Some(v)) => arg(&mut raw, v),
        Reply::Values(v) => {
            for item in v {
                arg(&mut raw, item.as_deref().ok_or(Error::Corrupt)?);
            }
        }
        _ => {}
    }
    Ok(raw)
}

fn single(raw: &mut &[u8], size: i64) -> Result<Reply> {
    match size {
        -1 => Ok(Reply::Value(None)),
        1 => Ok(Reply::Value(Some(take_arg(raw, MAX_FIELD)?.to_vec()))),
        _ => Err(Error::Corrupt),
    }
}

pub(super) fn decode<'a>(pair: &[u8], tail: &'a [u8]) -> Result<(Binding<'a>, Reply)> {
    let (&tag, mut raw) = tail.split_first().ok_or(Error::Corrupt)?;
    let count = i64::from_be_bytes(pair[..8].try_into().unwrap());
    let size = i64::from_be_bytes(pair[8..].try_into().unwrap());
    if !(-1..=MAX_FIELDS as i64).contains(&size) {
        return Err(Error::Corrupt);
    }
    let (op, reply) = match tag {
        POP..=1 if count >= -1 => {
            let reply = if count == -1 {
                single(&mut raw, size)?
            } else if size == -1 {
                Reply::NullArray
            } else if size <= count && (size == 0) == (count == 0) {
                let values = (0..size)
                    .map(|_| Ok(Some(take_arg(&mut raw, MAX_FIELD)?.to_vec())))
                    .collect::<Result<_>>()?;
                Reply::Values(values)
            } else {
                return Err(Error::Corrupt);
            };
            (
                ListOp::Pop {
                    left: tag == 1,
                    count: usize::try_from(count).ok(),
                },
                reply,
            )
        }
        PUSH..=5 if (1..=16).contains(&count) => {
            let existing = tag >= PUSH + 2;
            if size < count + i64::from(existing) && !(existing && size == 0) {
                return Err(Error::Corrupt);
            }
            let values = (0..count)
                .map(|_| Ok(take_arg(&mut raw, MAX_FIELD)?.to_vec()))
                .collect::<Result<_>>()?;
            (
                ListOp::Push {
                    left: tag & 1 != 0,
                    existing,
                    values,
                },
                Reply::Number(size),
            )
        }
        MOVE..=RPOPLPUSH if count == 0 => {
            let dest = take_arg(&mut raw, MAX_KEY)?.to_vec();
            let op = ListOp::Move {
                dest,
                from_left: (tag - MOVE) & 1 != 0,
                to_left: tag == RPOPLPUSH || (tag - MOVE) & 2 != 0,
                legacy: tag == RPOPLPUSH,
            };
            (op, single(&mut raw, size)?)
        }
        _ => return Err(Error::Corrupt),
    };
    if !raw.is_empty() {
        return Err(Error::Corrupt);
    }
    Ok((Binding::List(op), reply))
}
