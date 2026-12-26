//! Validate the complete comparison set before reserving any lanes.
use super::*;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    Put(Vec<u8>, Expiry),
    Delete,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Term {
    pub name: Vec<u8>,
    pub version: Version,
    pub action: Action,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Compare {
    pub terms: Vec<Term>,
    pub multi: bool,
}

impl Compare {
    pub(super) fn single(cmd: &[u8], key: &[u8], args: &[&[u8]]) -> Result<Operation> {
        let [raw, rest @ ..] = args else {
            return Err(Error::Arguments);
        };
        let version = Version::parse(key, raw)?;
        let action = if cmd.eq_ignore_ascii_case(b"BR.CASDEL") {
            if !rest.is_empty() {
                return Err(Error::Arguments);
            }
            Action::Delete
        } else {
            let [value, opts @ ..] = rest else {
                return Err(Error::Arguments);
            };
            if value.len() > MAX_VALUE {
                return Err(Error::TooLarge);
            }
            let expiry = match opts {
                [] => Expiry::Permanent,
                [keep] if keep.eq_ignore_ascii_case(b"KEEPTTL") => Expiry::Keep,
                [px, ms] if px.eq_ignore_ascii_case(b"PX") => {
                    Expiry::After(duration(ms, false, false)?)
                }
                _ => return Err(Error::Arguments),
            };
            Action::Put(value.to_vec(), expiry)
        };
        Ok(Operation::Compare(
            Self {
                terms: vec![Term {
                    name: key.to_vec(),
                    version,
                    action,
                }],
                multi: false,
            },
            None,
        ))
    }
}
