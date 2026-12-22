use crate::protocol::{Error, Result, MAX_VALUE};

pub fn slot_key(slot: u16) -> Vec<u8> {
    let [hi, lo] = slot.to_be_bytes();
    vec![1, hi, lo]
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
        assert_eq!(slot_key(0x1234), [1, 0x12, 0x34]);
        assert_eq!(data_key(1, b"\0\xff"), [2, 0, 1, 0, 255]);
        let state = State::default();
        assert_eq!(State::decode(Some(state.encode())), Ok(state));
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
