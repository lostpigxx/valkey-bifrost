//! A marker outside the legacy String length range. A valid String always
//! starts with an eight-byte deadline, even when the payload is empty.
use super::*;

pub(super) const MARKER: &[u8] = b"BFH\x01";
pub(super) const MAX_FIELDS: usize = 1024;
pub(super) const MAX_BYTES: usize = 4 * crate::protocol::MAX_VALUE;

pub(super) fn header_key(slot: u16, name: &[u8]) -> Vec<u8> {
    [&[4][..], &slot.to_be_bytes(), name].concat()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Header {
    pub generation: u64,
    pub expires: u64,
    pub count: u32,
    pub bytes: u32,
}

impl Header {
    pub fn decode(raw: Option<&[u8]>, state: State) -> Result<Self> {
        let v: &[u8; 24] = raw
            .ok_or(Error::Corrupt)?
            .try_into()
            .map_err(|_| Error::Corrupt)?;
        let h = Self {
            generation: u64::from_be_bytes(v[..8].try_into().unwrap()),
            expires: u64::from_be_bytes(v[8..16].try_into().unwrap()),
            count: u32::from_be_bytes(v[16..20].try_into().unwrap()),
            bytes: u32::from_be_bytes(v[20..].try_into().unwrap()),
        };
        if h.generation == 0
            || h.generation > state.revision
            || !(1..=MAX_FIELDS).contains(&(h.count as usize))
            || h.bytes as usize > MAX_BYTES
        {
            return Err(Error::Corrupt);
        }
        Ok(h)
    }

    pub fn live(self, now: u64) -> bool {
        self.expires == 0 || self.expires > now
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_legacy_collision_or_unbound_header() {
        assert_eq!(Record::decode(MARKER.to_vec()), Err(Error::Corrupt));
        let record = Record {
            expires: u64::MAX,
            value: MARKER.to_vec(),
        };
        assert_eq!(Record::decode(record.encode()).unwrap(), record);
        let state = State {
            revision: 3,
            ..State::default()
        };
        let mut raw = [0u8; 24];
        raw[7] = 3;
        raw[15] = 10;
        raw[19] = 1;
        let header = Header::decode(Some(&raw), state).unwrap();
        assert!(header.live(9));
        assert!(!header.live(10));
        assert_eq!(Header::decode(None, state), Err(Error::Corrupt));
        assert_eq!(
            Header::decode(Some(&raw), State::default()),
            Err(Error::Corrupt)
        );
        raw[19] = 0;
        assert_eq!(Header::decode(Some(&raw), state), Err(Error::Corrupt));
    }
}
