use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::time::Duration;

use flektor_contracts::domain::context::PrincipalKind;
use flektor_contracts::ports::{DEFAULT_IDENTITY_LEEWAY, DEFAULT_IDENTITY_REPLAY_CAPACITY};
use thiserror::Error;
use url::Url;

pub const DEFAULT_JWKS_TTL: Duration = Duration::from_secs(300);
pub const DEFAULT_JWKS_TIMEOUT: Duration = Duration::from_secs(5);
pub const DEFAULT_JWKS_REFRESH_INTERVAL: Duration = Duration::from_secs(5);
pub const DEFAULT_JWKS_MAX_RESPONSE_BYTES: usize = 1_048_576;
pub const DEFAULT_MAX_TOKEN_BYTES: usize = 16_384;
pub const MAX_IDENTITY_LEEWAY_SECONDS: u64 = 300;
pub const MAX_REPLAY_CAPACITY: usize = 1_000_000;

#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum OidcConfigurationError {
    #[error("OIDC configuration is invalid")]
    Invalid,
}

#[derive(Clone, PartialEq, Eq)]
pub struct OidcOptions {
    pub(crate) jwks_url: Url,
    pub(crate) issuers: Vec<String>,
    pub(crate) audience: String,
    pub(crate) leeway: Duration,
    pub(crate) jwks_ttl: Duration,
    pub(crate) request_timeout: Duration,
    pub(crate) unknown_kid_refresh_interval: Duration,
    pub(crate) max_jwks_bytes: usize,
    pub(crate) max_token_bytes: usize,
    pub(crate) claim_mapping: ClaimMapping,
    pub(crate) replay: Option<ReplayOptions>,
    pub(crate) root_certificates_pem: Option<Vec<u8>>,
}

impl fmt::Debug for OidcOptions {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("OidcOptions")
            .field("jwks_url", &"<redacted>")
            .field("issuer_count", &self.issuers.len())
            .field("audience", &"<redacted>")
            .field("leeway", &self.leeway)
            .field("jwks_ttl", &self.jwks_ttl)
            .field("request_timeout", &self.request_timeout)
            .field(
                "unknown_kid_refresh_interval",
                &self.unknown_kid_refresh_interval,
            )
            .field("max_jwks_bytes", &self.max_jwks_bytes)
            .field("max_token_bytes", &self.max_token_bytes)
            .field("claim_mapping", &self.claim_mapping)
            .field("replay", &self.replay)
            .field("custom_roots", &self.root_certificates_pem.is_some())
            .finish()
    }
}

impl OidcOptions {
    pub fn new(
        jwks_url: Url,
        issuers: impl IntoIterator<Item = String>,
        audience: impl Into<String>,
    ) -> Result<Self, OidcConfigurationError> {
        let options = Self {
            jwks_url,
            issuers: issuers.into_iter().collect(),
            audience: audience.into(),
            leeway: Self::default_leeway(),
            jwks_ttl: DEFAULT_JWKS_TTL,
            request_timeout: DEFAULT_JWKS_TIMEOUT,
            unknown_kid_refresh_interval: DEFAULT_JWKS_REFRESH_INTERVAL,
            max_jwks_bytes: DEFAULT_JWKS_MAX_RESPONSE_BYTES,
            max_token_bytes: DEFAULT_MAX_TOKEN_BYTES,
            claim_mapping: ClaimMapping::default(),
            replay: None,
            root_certificates_pem: None,
        };
        options.validate()?;
        Ok(options)
    }

    pub fn with_leeway(mut self, leeway: Duration) -> Self {
        self.leeway = leeway;
        self
    }

    pub fn with_jwks_ttl(mut self, ttl: Duration) -> Self {
        self.jwks_ttl = ttl;
        self
    }

    pub fn with_request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = timeout;
        self
    }

    pub fn with_unknown_kid_refresh_interval(mut self, interval: Duration) -> Self {
        self.unknown_kid_refresh_interval = interval;
        self
    }

    pub fn with_max_jwks_bytes(mut self, max_bytes: usize) -> Self {
        self.max_jwks_bytes = max_bytes;
        self
    }

    pub fn with_max_token_bytes(mut self, max_bytes: usize) -> Self {
        self.max_token_bytes = max_bytes;
        self
    }

    pub fn with_claim_mapping(mut self, mapping: ClaimMapping) -> Self {
        self.claim_mapping = mapping;
        self
    }

    pub fn with_replay(mut self, replay: ReplayOptions) -> Self {
        self.replay = Some(replay);
        self
    }

    /// Trusts only these PEM certificate authorities for the key set request.
    pub fn with_root_certificates_pem(mut self, pem: impl Into<Vec<u8>>) -> Self {
        self.root_certificates_pem = Some(pem.into());
        self
    }

    pub fn without_replay(mut self) -> Self {
        self.replay = None;
        self
    }

    pub fn default_leeway() -> Duration {
        Duration::from_secs(DEFAULT_IDENTITY_LEEWAY.num_seconds() as u64)
    }

    pub fn validate(&self) -> Result<(), OidcConfigurationError> {
        let safe_url = self.jwks_url.scheme() == "https"
            && self.jwks_url.host_str().is_some()
            && self.jwks_url.username().is_empty()
            && self.jwks_url.password().is_none()
            && self.jwks_url.query().is_none()
            && self.jwks_url.fragment().is_none()
            && self.jwks_url.as_str().len() <= 2_048;
        let issuer_list_valid = !self.issuers.is_empty()
            && self.issuers.len() <= 32
            && self
                .issuers
                .iter()
                .all(|issuer| !issuer.trim().is_empty() && issuer.len() <= 2_048)
            && self.issuers.iter().collect::<BTreeSet<_>>().len() == self.issuers.len();
        if !safe_url
            || !issuer_list_valid
            || self.audience.trim().is_empty()
            || self.audience.len() > 512
            || self.leeway > Duration::from_secs(MAX_IDENTITY_LEEWAY_SECONDS)
            || !(Duration::from_secs(1)..=Duration::from_secs(3_600)).contains(&self.jwks_ttl)
            || !(Duration::from_secs(1)..=Duration::from_secs(30)).contains(&self.request_timeout)
            || !(Duration::from_secs(1)..=Duration::from_secs(300))
                .contains(&self.unknown_kid_refresh_interval)
            || !(1_024..=DEFAULT_JWKS_MAX_RESPONSE_BYTES).contains(&self.max_jwks_bytes)
            || !(1_024..=65_536).contains(&self.max_token_bytes)
        {
            return Err(OidcConfigurationError::Invalid);
        }
        self.claim_mapping.validate()?;
        if self
            .replay
            .as_ref()
            .is_some_and(|replay| replay.capacity == 0 || replay.capacity > MAX_REPLAY_CAPACITY)
        {
            return Err(OidcConfigurationError::Invalid);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClaimMapping {
    pub(crate) subject_claim: String,
    pub(crate) kind: IdentityKindSource,
    pub(crate) on_behalf_of_claim: Option<String>,
}

impl Default for ClaimMapping {
    fn default() -> Self {
        Self {
            subject_claim: "sub".into(),
            kind: IdentityKindSource::Fixed(PrincipalKind::Service),
            on_behalf_of_claim: None,
        }
    }
}

impl ClaimMapping {
    pub fn fixed_kind(kind: PrincipalKind) -> Self {
        Self {
            kind: IdentityKindSource::Fixed(kind),
            ..Self::default()
        }
    }

    pub fn with_subject_claim(mut self, claim: impl Into<String>) -> Self {
        self.subject_claim = claim.into();
        self
    }

    pub fn with_kind_claim(
        mut self,
        claim: impl Into<String>,
        values: BTreeMap<String, PrincipalKind>,
    ) -> Self {
        self.kind = IdentityKindSource::Claim(ClaimValueMapping {
            claim: claim.into(),
            values,
        });
        self
    }

    pub fn with_on_behalf_of_claim(mut self, claim: impl Into<String>) -> Self {
        self.on_behalf_of_claim = Some(claim.into());
        self
    }

    pub(crate) fn validate(&self) -> Result<(), OidcConfigurationError> {
        let claim_name_valid = |name: &str| !name.trim().is_empty() && name.len() <= 128;
        if !claim_name_valid(&self.subject_claim)
            || self
                .on_behalf_of_claim
                .as_ref()
                .is_some_and(|claim| !claim_name_valid(claim))
        {
            return Err(OidcConfigurationError::Invalid);
        }
        if let IdentityKindSource::Claim(mapping) = &self.kind
            && (!claim_name_valid(&mapping.claim)
                || mapping.values.is_empty()
                || mapping.values.len() > 32
                || mapping
                    .values
                    .keys()
                    .any(|value| value.trim().is_empty() || value.len() > 128))
        {
            return Err(OidcConfigurationError::Invalid);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IdentityKindSource {
    Fixed(PrincipalKind),
    Claim(ClaimValueMapping),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClaimValueMapping {
    pub claim: String,
    pub values: BTreeMap<String, PrincipalKind>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReplayOptions {
    pub capacity: usize,
}

impl Default for ReplayOptions {
    fn default() -> Self {
        Self {
            capacity: DEFAULT_IDENTITY_REPLAY_CAPACITY,
        }
    }
}

impl ReplayOptions {
    pub fn new(capacity: usize) -> Result<Self, OidcConfigurationError> {
        let options = Self { capacity };
        if capacity == 0 || capacity > MAX_REPLAY_CAPACITY {
            return Err(OidcConfigurationError::Invalid);
        }
        Ok(options)
    }
}
