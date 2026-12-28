use rand::RngExt;
use sha2::{Digest, Sha256};
use std::fmt::{Debug, Display, Formatter, Result as FmtResult};
use std::hash::{Hash, Hasher};
use std::str::FromStr;

use crate::domain::error::CoreError;
use crate::domain::runtime::SecretString;

/// Secret capability used to settle a durable promise.
///
/// The raw token is never serialized or displayed. Persistence uses only
/// [`PromiseToken::digest`], which allows authorization checks without storing
/// the bearer secret in durable state.
pub struct PromiseToken(SecretString);

impl PromiseToken {
    /// Number of random bytes used when generating a promise token.
    pub const BYTES: usize = 32;

    /// Generates a random bearer token for one durable promise.
    pub fn generate() -> Self {
        let bytes: [u8; Self::BYTES] = rand::rng().random();
        Self(SecretString::new(hex::encode(bytes)))
    }

    /// Parses a canonical lowercase hexadecimal promise token.
    pub fn parse(value: impl AsRef<str>) -> Result<Self, CoreError> {
        let value = value.as_ref();
        if value.len() != Self::BYTES * 2
            || !value.bytes().all(|byte| byte.is_ascii_hexdigit())
            || value.bytes().any(|byte| byte.is_ascii_uppercase())
        {
            return Err(CoreError::PromiseUnauthorized);
        }
        Ok(Self(SecretString::new(value)))
    }

    /// Exposes the bearer token for an authorized external callback.
    pub fn as_str(&self) -> &str {
        self.0.expose()
    }

    /// Returns the SHA-256 digest used to store the token without its secret.
    pub fn digest(&self) -> String {
        let mut hasher = Sha256::new();
        hasher.update(self.as_str().as_bytes());
        format!("sha256:{}", hex::encode(hasher.finalize()))
    }
}

impl FromStr for PromiseToken {
    type Err = CoreError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::parse(value)
    }
}

impl Clone for PromiseToken {
    fn clone(&self) -> Self {
        Self(SecretString::new(self.as_str()))
    }
}

impl PartialEq for PromiseToken {
    fn eq(&self, other: &Self) -> bool {
        self.as_str() == other.as_str()
    }
}

impl Eq for PromiseToken {}

impl Hash for PromiseToken {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.as_str().hash(state);
    }
}

impl Debug for PromiseToken {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter.write_str("PromiseToken(*****)")
    }
}

impl Display for PromiseToken {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter.write_str("*****")
    }
}
