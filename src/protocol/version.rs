//! A printable, binary-key-bound comparison token. CRC detects damaged input,
//! it conveys no authorization. Compare against a freshly derived value.
use super::{Error, Result, MAX_KEY};
use std::fmt::Write;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Version {
    pub cluster: u64,
    pub restore: u64,
    pub owner: u64,
    pub epoch: u64,
    pub revision: u64,
    pub expires: u64,
    pub kind: u8,
}

impl Version {
    pub fn encode(self, key: &[u8]) -> Vec<u8> {
        let mut bytes = b"V1".to_vec();
        for n in [
            self.cluster,
            self.restore,
            self.owner,
            self.epoch,
            self.revision,
            self.expires,
        ] {
            bytes.extend(n.to_be_bytes());
        }
        bytes.push(self.kind);
        bytes.extend(key);
        bytes.extend(crc32fast::hash(&bytes).to_be_bytes());
        let mut out = String::with_capacity(bytes.len() * 2);
        for b in bytes {
            write!(out, "{b:02x}").unwrap();
        }
        out.into_bytes()
    }

    pub fn parse(key: &[u8], input: &[u8]) -> Result<Self> {
        if key.len() > MAX_KEY || input.len() != (55 + key.len()) * 2 {
            return Err(Error::Arguments);
        }
        let digit = |v| match v {
            b'0'..=b'9' => Ok(v - b'0'),
            b'a'..=b'f' => Ok(10 + v - b'a'),
            _ => Err(Error::Arguments),
        };
        let bytes = input
            .as_chunks::<2>()
            .0
            .iter()
            .map(|[a, b]| Ok(digit(*a)? * 16 + digit(*b)?))
            .collect::<Result<Vec<_>>>()?;
        let (body, crc) = bytes.split_at(bytes.len() - 4);
        if !body.starts_with(b"V1")
            || &body[51..] != key
            || crc32fast::hash(body).to_be_bytes() != crc
        {
            return Err(Error::Arguments);
        }
        let mut nums = body[2..50]
            .as_chunks::<8>()
            .0
            .iter()
            .copied()
            .map(u64::from_be_bytes);
        let mut next = || nums.next().unwrap();
        let token = Self {
            cluster: next(),
            restore: next(),
            owner: next(),
            epoch: next(),
            revision: next(),
            expires: next(),
            kind: body[50],
        };
        if token.owner == 0
            || token.epoch == 0
            || token.kind > 5
            || (token.kind == 0 && token.expires != 0)
        {
            return Err(Error::Arguments);
        }
        Ok(token)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn version_roundtrip_is_exact_and_key_bound() {
        for name in [vec![], vec![0, 255], vec![255; MAX_KEY]] {
            let v = Version {
                cluster: 9,
                restore: 1,
                owner: 1,
                epoch: 2,
                revision: u64::MAX,
                expires: u64::MAX,
                kind: 5,
            };
            let mut raw = v.encode(&name);
            assert_eq!(Version::parse(&name, &raw), Ok(v));
            assert_eq!(Version::parse(b"xx", &raw), Err(Error::Arguments));
            assert_eq!(Version::parse(&name, &raw[1..]), Err(Error::Arguments));
            raw[31] ^= 1;
            assert_eq!(Version::parse(&name, &raw), Err(Error::Arguments));
        }
    }
}
