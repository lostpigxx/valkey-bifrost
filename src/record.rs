use crate::protocol::{Error, Result, MAX_VALUE};

pub fn slot_key(slot: u16) -> Vec<u8> {
    let [hi, lo] = slot.to_be_bytes();
    vec![1, hi, lo]
}
// Part of the storage format. Hash the complete binary key, not its hash tag.
// Low byte of FNV-1a 32, with arithmetic reduced modulo 256.
pub fn stripe(key: &[u8]) -> u8 {
    key.iter().fold(0xc5u8, |h, b| (h ^ b).wrapping_mul(0x93))
}

pub fn stripe_key(slot: u16, stripe: u8) -> Vec<u8> {
    let [hi, lo] = slot.to_be_bytes();
    vec![1, hi, lo, stripe]
}

pub fn stripes(slot: u16) -> Vec<Vec<u8>> {
    (0..=u8::MAX).map(|i| stripe_key(slot, i)).collect()
}

pub fn data_key(slot: u16, key: &[u8]) -> Vec<u8> {
    [&[2u8][..], &slot.to_be_bytes(), key].concat()
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Owner {
    pub id: u64,
    pub epoch: u64,
}
impl Default for Owner {
    fn default() -> Self {
        Self { id: 1, epoch: 1 }
    }
}

#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct State {
    pub owner: Owner,
    pub revision: u64,
}

fn number(bytes: &[u8]) -> Result<u64> {
    Ok(u64::from_be_bytes(
        bytes.try_into().map_err(|_| Error::Corrupt)?,
    ))
}

impl State {
    // A v1 writer expects exactly 24 bytes. Seal the root when the first
    // stripe is created so that old modules and coordinators fail closed.
    pub fn encode_root(self) -> Vec<u8> {
        let mut v = self.encode();
        v.push(2);
        v
    }

    pub fn root(mut data: Option<Vec<u8>>) -> Result<Self> {
        if let Some(v) = data.as_mut() {
            if v.len() == 25 && v.last() == Some(&2) {
                v.pop();
            }
        }
        Self::decode(data)
    }

    pub fn encode(self) -> Vec<u8> {
        [
            self.owner.id.to_be_bytes(),
            self.owner.epoch.to_be_bytes(),
            self.revision.to_be_bytes(),
        ]
        .concat()
    }
    pub fn decode(data: Option<Vec<u8>>) -> Result<Self> {
        let Some(v) = data else {
            return Ok(Self::default());
        };
        if v.len() != 24 {
            return Err(Error::Corrupt);
        }
        let owner = Owner {
            id: number(&v[..8])?,
            epoch: number(&v[8..16])?,
        };
        if owner.id == 0 || owner.epoch == 0 {
            return Err(Error::Corrupt);
        }
        Ok(Self {
            owner,
            revision: number(&v[16..])?,
        })
    }
    pub fn check(self, expected: Owner) -> Result<()> {
        if self.owner == expected {
            Ok(())
        } else {
            Err(Error::Fenced)
        }
    }
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub struct Record {
    pub expires: u64,
    pub value: Vec<u8>,
}

impl Record {
    pub fn encode(&self) -> Vec<u8> {
        [&self.expires.to_be_bytes()[..], &self.value].concat()
    }
    pub fn decode(mut v: Vec<u8>) -> Result<Self> {
        if !(8..=MAX_VALUE + 8).contains(&v.len()) {
            return Err(Error::Corrupt);
        }
        let expires = number(&v[..8])?;
        v.drain(..8);
        Ok(Self { expires, value: v })
    }
    pub fn live(&self, now: u64) -> bool {
        self.expires == 0 || self.expires > now
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn layout_and_deadlines() {
        assert_eq!(stripe(b"hello"), 0xab);
        assert_eq!(stripe_key(0x1234, 0xff), [1, 0x12, 0x34, 0xff]);
        assert_eq!(stripes(0).len(), 256);
        assert_eq!(slot_key(0x1234), [1, 0x12, 0x34]);
        assert_eq!(data_key(1, b"\0\xff"), [2, 0, 1, 0, 255]);
        let state = State::default();
        assert_eq!(State::decode(Some(state.encode())), Ok(state));
        assert_eq!(State::root(Some(state.encode())), Ok(state));
        assert_eq!(State::root(Some(state.encode_root())), Ok(state));
        assert_eq!(State::root(Some(vec![1; 25])), Err(Error::Corrupt));
        assert_eq!(
            State::decode(Some(state.encode_root())),
            Err(Error::Corrupt)
        );
        assert_eq!(State::decode(Some(vec![])), Err(Error::Corrupt));
        assert_eq!(Record::decode(vec![0; 7]), Err(Error::Corrupt));
        let rec = Record {
            expires: 12,
            value: vec![],
        };
        assert_eq!(Record::decode(rec.encode()), Ok(rec.clone()));
        assert!(rec.live(11));
        assert!(!rec.live(12));
    }
}
