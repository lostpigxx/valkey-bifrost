//! One canonical, byte-sortable IEEE-754 encoding for both ZSet indexes.
use super::{Error, Result};

const SIGN: u64 = 1 << 63;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Score(u64);

impl Score {
    pub fn parse(raw: &[u8]) -> Result<Self> {
        let text = std::str::from_utf8(raw).map_err(|_| Error::Float)?;
        let value = text.parse::<f64>().map_err(|_| Error::Float)?;
        let unsigned = text.strip_prefix(['+', '-']).unwrap_or(text);
        if (value.is_infinite()
            && !unsigned.eq_ignore_ascii_case("inf")
            && !unsigned.eq_ignore_ascii_case("infinity"))
            || (value == 0.
                && unsigned
                    .split(['e', 'E'])
                    .next()
                    .unwrap()
                    .bytes()
                    .any(|b| matches!(b, b'1'..=b'9')))
        {
            return Err(Error::Float);
        }
        Self::new(value)
    }

    pub fn new(value: f64) -> Result<Self> {
        if value.is_nan() {
            return Err(Error::Float);
        }
        let bits = if value == 0. { 0 } else { value.to_bits() };
        Ok(Self(if bits & SIGN == 0 { bits ^ SIGN } else { !bits }))
    }
    pub fn value(self) -> f64 {
        f64::from_bits(if self.0 & SIGN == 0 {
            !self.0
        } else {
            self.0 ^ SIGN
        })
    }
    pub fn bytes(self) -> [u8; 8] {
        self.0.to_be_bytes()
    }
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let score = Self(u64::from_be_bytes(
            bytes.try_into().map_err(|_| Error::Corrupt)?,
        ));
        if Self::new(score.value()) != Ok(score) {
            return Err(Error::Corrupt);
        }
        Ok(score)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_scores() {
        for s in [
            "nan", "NaN", "-nan", "1e500", "1e-500", " 1", "0x1p1", "1\0",
        ] {
            assert_eq!(Score::parse(s.as_bytes()), Err(Error::Float));
        }
        for s in ["+inf", "-infinity", "01.", "-.5", "5e-324", "0e-600"] {
            assert!(Score::parse(s.as_bytes()).is_ok());
        }
        assert_eq!(Score::parse(b"-0"), Score::parse(b"0"));
        for bits in [!SIGN, u64::MAX, 0] {
            assert_eq!(Score::decode(&bits.to_be_bytes()), Err(Error::Corrupt));
        }
    }

    #[test]
    fn bytes_preserve_numeric_order() {
        let mut x = 513u64;
        let mut previous = Score::new(f64::NEG_INFINITY).unwrap();
        for _ in 0..65536 {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1);
            let value = f64::from_bits(x);
            if value.is_nan() {
                continue;
            }
            let score = Score::new(value).unwrap();
            assert_eq!(score.value(), value);
            assert_eq!(Score::decode(&score.bytes()), Ok(score));
            assert_eq!(
                previous.bytes().cmp(&score.bytes()),
                previous.value().partial_cmp(&value).unwrap()
            );
            previous = score;
        }
    }
}
