use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::fmt;
use std::str::FromStr;

const ALPHABET: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";

/// A ULID: 48-bit millisecond timestamp plus 80 random bits, written as 26
/// Crockford base32 characters. String order equals creation order, which makes
/// it a good sort key. Create one with [`crate::Ctx::ulid`].
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Ulid(u128);

impl Ulid {
    pub fn from_parts(timestamp_ms: u64, random: u128) -> Self {
        let ts = (timestamp_ms as u128 & ((1u128 << 48) - 1)) << 80;
        Ulid(ts | (random & ((1u128 << 80) - 1)))
    }
    pub const fn from_u128(v: u128) -> Self {
        Ulid(v)
    }
    pub const fn as_u128(self) -> u128 {
        self.0
    }
    pub fn timestamp_ms(self) -> u64 {
        (self.0 >> 80) as u64
    }
}

impl fmt::Display for Ulid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut out = [0u8; 26];
        for (i, slot) in out.iter_mut().rev().enumerate() {
            *slot = ALPHABET[((self.0 >> (5 * i)) & 31) as usize];
        }
        f.write_str(std::str::from_utf8(&out).expect("ascii"))
    }
}

impl fmt::Debug for Ulid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Ulid({self})")
    }
}

impl FromStr for Ulid {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, String> {
        if s.len() != 26 {
            return Err(format!("`{s}` is not a ULID (expected 26 characters)"));
        }
        let mut v: u128 = 0;
        for (i, c) in s.bytes().enumerate() {
            let c = c.to_ascii_uppercase();
            let idx = ALPHABET
                .iter()
                .position(|&a| a == c)
                .ok_or_else(|| format!("`{s}` is not a ULID (bad character)"))?;
            if i == 0 && idx > 7 {
                return Err(format!("`{s}` is not a ULID (overflow)"));
            }
            v = (v << 5) | idx as u128;
        }
        Ok(Ulid(v))
    }
}

#[cfg(feature = "schemars")]
impl schemars::JsonSchema for Ulid {
    fn inline_schema() -> bool {
        true
    }
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "Ulid".into()
    }
    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({ "type": "string", "description": "An ID: a ULID of 26 characters" })
    }
}

impl Serialize for Ulid {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for Ulid {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s = std::borrow::Cow::<str>::deserialize(d)?;
        s.parse().map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_and_order() {
        let a = Ulid::from_parts(1_000, 42);
        let b = Ulid::from_parts(2_000, 1);
        assert!(a < b);
        assert!(a.to_string() < b.to_string());
        assert_eq!(a.to_string().parse::<Ulid>().unwrap(), a);
        assert_eq!(a.timestamp_ms(), 1_000);
        let max = Ulid::from_u128(u128::MAX);
        assert_eq!(max.to_string(), "7ZZZZZZZZZZZZZZZZZZZZZZZZZ");
        assert_eq!(max.to_string().parse::<Ulid>().unwrap(), max);
    }
}
