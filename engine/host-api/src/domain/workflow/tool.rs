use serde::de::Error as DeError;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::fmt;
use std::str::FromStr;
use thiserror::Error;

const DIGEST_PREFIX: &str = "sha256:";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Error)]
pub enum ToolPinParseError {
    #[error("tool pin must contain #sha256:<digest>")]
    MissingDigest,
    #[error("tool pin must contain tool@version")]
    MissingVersion,
    #[error("tool name is invalid")]
    InvalidName,
    #[error("tool version must be non-empty and contain no whitespace")]
    InvalidVersion,
    #[error("tool pin must use sha256:<64 hex chars>")]
    InvalidDigest,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ToolPin {
    pub name: String,
    pub version: String,
    pub digest: String,
}

impl ToolPin {
    pub fn parse(value: &str) -> Result<Self, ToolPinParseError> {
        let (identity, digest) = value
            .split_once('#')
            .ok_or(ToolPinParseError::MissingDigest)?;
        let (name, version) = identity
            .split_once('@')
            .ok_or(ToolPinParseError::MissingVersion)?;
        let name = name.trim();
        let version = version.trim();
        if !Self::valid_name(name) {
            return Err(ToolPinParseError::InvalidName);
        }
        if version.is_empty() || version.chars().any(char::is_whitespace) {
            return Err(ToolPinParseError::InvalidVersion);
        }
        if !digest.starts_with(DIGEST_PREFIX)
            || digest.len() != DIGEST_PREFIX.len() + 64
            || !digest[DIGEST_PREFIX.len()..]
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit())
        {
            return Err(ToolPinParseError::InvalidDigest);
        }
        Ok(Self {
            name: name.into(),
            version: version.into(),
            digest: digest.to_ascii_lowercase(),
        })
    }

    pub fn encoded(&self) -> String {
        format!("{}@{}#{}", self.name, self.version, self.digest)
    }

    pub fn valid_name(name: &str) -> bool {
        !name.is_empty()
            && name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
    }
}

impl FromStr for ToolPin {
    type Err = ToolPinParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::parse(value)
    }
}

impl fmt::Display for ToolPin {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.encoded())
    }
}

impl Serialize for ToolPin {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.encoded())
    }
}

impl<'de> Deserialize<'de> for ToolPin {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        Self::parse(&value).map_err(DeError::custom)
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::workflow::{ToolPin, ToolPinParseError};

    const DIGEST: &str = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    #[test]
    fn a_tool_pin_round_trips_as_a_string() {
        let encoded = format!("jq@1.7.1#{DIGEST}");

        let pin: ToolPin =
            serde_json::from_str(&serde_json::to_string(&encoded).expect("json")).expect("pin");

        assert_eq!(pin.name, "jq");
        assert_eq!(pin.version, "1.7.1");
        assert_eq!(pin.digest, DIGEST);
        assert_eq!(pin.to_string(), encoded);
    }

    #[test]
    fn malformed_or_unsafe_tool_pins_are_rejected() {
        let values = [
            "jq@1.7.1",
            "jq@1.7.1#sha256:short",
            "../jq@1.7.1#sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            "jq@1 7.1#sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        ];

        let errors: Vec<_> = values
            .iter()
            .map(|value| ToolPin::parse(value).expect_err("malformed pin"))
            .collect();

        assert_eq!(errors[0], ToolPinParseError::MissingDigest);
        assert_eq!(errors[1], ToolPinParseError::InvalidDigest);
        assert_eq!(errors[2], ToolPinParseError::InvalidName);
        assert_eq!(errors[3], ToolPinParseError::InvalidVersion);
    }
}
