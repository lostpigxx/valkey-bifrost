//! Bounded binary globs. Never recurse or backtrack over user input.
use super::*;

#[derive(Clone, Debug, PartialEq, Eq)]
enum Token {
    Star,
    One,
    Byte(u8),
    Class([u64; 4]),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Scan {
    pub cursor: u128,
    pub count: usize,
    pub names_only: bool,
    pattern: Option<Vec<Token>>,
}

impl Scan {
    pub(crate) fn page(&self, name: &[u8], revision: u64, size: usize) -> Result<(usize, u128)> {
        // Opaque decimal cursor. Authorize every page independently.
        let stamp = ((crc32fast::hash(name) as u128) << 80) | ((revision as u128) << 16);
        let offset = (self.cursor & 0xffff) as usize;
        if self.cursor != 0
            && (self.cursor != stamp | offset as u128 || offset == 0 || offset >= size)
        {
            return Err(Error::StaleCursor);
        }
        let next = offset + self.count;
        let cursor = if next < size { stamp | next as u128 } else { 0 };
        Ok((offset, cursor))
    }
    pub(super) fn parse(args: &[&[u8]]) -> Result<Self> {
        let [cursor, rest @ ..] = args else {
            return Err(Error::Arguments);
        };
        let mut rest = rest;
        if cursor.len() > 39 || !cursor.iter().all(u8::is_ascii_digit) {
            return Err(Error::Arguments);
        }
        let cursor = std::str::from_utf8(cursor)
            .ok()
            .and_then(|s| s.parse().ok())
            .ok_or(Error::Arguments)?;
        let mut scan = Self {
            cursor,
            count: 10,
            names_only: false,
            pattern: None,
        };
        while let [flag, tail @ ..] = rest {
            if flag.eq_ignore_ascii_case(b"NOVALUES") {
                scan.names_only = true;
                rest = tail;
                continue;
            }
            let [value, remaining @ ..] = tail else {
                return Err(Error::Arguments);
            };
            if flag.eq_ignore_ascii_case(b"COUNT") {
                let n = integer(value)?;
                if n < 1 {
                    return Err(Error::Arguments);
                }
                scan.count = n.min(1024) as usize;
            } else if flag.eq_ignore_ascii_case(b"MATCH") {
                if value.len() > MAX_FIELD {
                    return Err(Error::TooLarge);
                }
                scan.pattern = Some(tokens(value)?);
            } else {
                return Err(Error::Arguments);
            }
            rest = remaining;
        }
        Ok(scan)
    }

    pub(crate) fn matches(&self, field: &[u8]) -> bool {
        let Some(tokens) = &self.pattern else {
            return true;
        };
        let mut matched = vec![false; field.len() + 1];
        matched[0] = true;
        for t in tokens {
            if *t == Token::Star {
                for i in 1..=field.len() {
                    matched[i] |= matched[i - 1];
                }
            } else {
                for (i, &byte) in field.iter().enumerate().rev() {
                    matched[i + 1] = matched[i]
                        && match t {
                            Token::Byte(b) => *b == byte,
                            Token::Class(bits) => {
                                bits[(byte / 64) as usize] & (1 << (byte % 64)) != 0
                            }
                            Token::One => true,
                            Token::Star => unreachable!(),
                        };
                }
                matched[0] = false;
            }
        }
        matched[field.len()]
    }
}

/// SLOTSCAN continues after a full binary key, never a collection offset.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SlotScan {
    pub(crate) cursor: Vec<u8>,
    pub(crate) filter: Scan,
    pub(crate) kind: Option<Vec<u8>>,
    pub(crate) pattern: Option<Vec<u8>>,
}

impl SlotScan {
    pub(super) fn parse(args: &[&[u8]]) -> Result<Self> {
        let [cursor, rest @ ..] = args else {
            return Err(Error::Arguments);
        };
        if cursor.is_empty() || cursor.len() > 2 * (MAX_KEY + 32) || !rest.len().is_multiple_of(2) {
            return Err(Error::Arguments);
        }
        let mut options = vec![b"0".as_slice()];
        let mut pattern = None;
        let mut kind = None;
        let mut count = false;
        for [flag, value] in rest.as_chunks::<2>().0 {
            if flag.eq_ignore_ascii_case(b"TYPE") && kind.is_none() {
                if ![b"string".as_slice(), b"set", b"zset", b"hash", b"list"]
                    .iter()
                    .any(|t| value.eq_ignore_ascii_case(t))
                {
                    return Err(Error::Arguments);
                }
                kind = Some(value.to_ascii_lowercase());
            } else {
                if flag.eq_ignore_ascii_case(b"MATCH") && pattern.is_none() {
                    if value.len() > MAX_FIELD {
                        return Err(Error::TooLarge);
                    }
                    pattern = Some(value.to_vec());
                } else if flag.eq_ignore_ascii_case(b"COUNT") && !count {
                    count = true;
                } else {
                    return Err(Error::Arguments);
                }
                options.extend([*flag, *value]);
            }
        }
        let mut filter = Scan::parse(&options)?;
        filter.count = filter.count.min(64);
        Ok(Self {
            cursor: cursor.to_vec(),
            filter,
            kind,
            pattern,
        })
    }
}

fn tokens(raw: &[u8]) -> Result<Vec<Token>> {
    let mut output = vec![];
    let mut iter = raw.iter().copied().peekable();
    while let Some(b) = iter.next() {
        output.push(match b {
            b'*' => Token::Star,
            b'?' => Token::One,
            b'\\' => Token::Byte(iter.next().unwrap_or(b)),
            b'[' => {
                let negate = iter.next_if_eq(&b'^').is_some();
                let mut bits = [0u64; 4];
                loop {
                    let mut first = iter.next().ok_or(Error::Arguments)?;
                    if first == b']' {
                        break;
                    }
                    if first == b'\\' {
                        first = iter.next().ok_or(Error::Arguments)?;
                    }
                    let last = if iter.peek() == Some(&b'-') && iter.clone().nth(1) != Some(b']') {
                        iter.next();
                        iter.next().ok_or(Error::Arguments)?
                    } else {
                        first
                    };
                    for c in first.min(last)..=first.max(last) {
                        bits[(c / 64) as usize] |= 1 << (c % 64);
                    }
                }
                Token::Class(if negate { bits.map(|v| !v) } else { bits })
            }
            _ => Token::Byte(b),
        });
    }
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binary_patterns_and_bad_options() {
        let s = Scan::parse(&[b"0", b"match", b"*\x00?[a-z][^0-9]\\*", b"novalues"]).unwrap();
        assert!(s.matches(b"ab\x00\xffb!*"));
        assert!(!s.matches(b"\x00\xffb0*"));
        assert!(Scan::parse(&[b"0", b"match", b"*"]).unwrap().matches(b""));
        assert!(Scan::parse(&[b"-1"]).is_err());
        assert!(Scan::parse(&[b"0", b"count", b"0"]).is_err());
    }
}
