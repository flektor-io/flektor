//! Identity claims, verification results, errors, and port contracts.

use super::AcceptedTokens;
use crate::domain::context::Principal;
use crate::domain::error::{ErrorCode, ErrorPhase, FlektorError};
use crate::ports::identity::DEFAULT_IDENTITY_LEEWAY;
use async_trait::async_trait;
use chrono::{DateTime, Duration, Utc};
use rand::RngExt;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use thiserror::Error;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IdentityClaims {
    pub aud: String,
    pub iss: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sub: Option<String>,
    pub iat: i64,
    pub nbf: i64,
    pub exp: i64,
    pub jti: String,
    pub kid: String,
}

impl IdentityClaims {
    pub fn for_audience(audience: impl Into<String>) -> Self {
        Self::at(audience, Utc::now())
    }

    pub fn at(audience: impl Into<String>, now: DateTime<Utc>) -> Self {
        let iat = now.timestamp();
        let leeway = DEFAULT_IDENTITY_LEEWAY.num_seconds();
        Self {
            aud: audience.into(),
            iss: String::new(),
            sub: None,
            iat,
            nbf: iat.saturating_sub(leeway),
            exp: iat.saturating_add(leeway),
            jti: format!("{:032x}", rand::rng().random::<u128>()),
            kid: String::new(),
        }
    }

    pub fn with_issuer(mut self, issuer: impl Into<String>) -> Self {
        self.iss = issuer.into();
        self
    }

    pub fn with_subject(mut self, subject: impl Into<String>) -> Self {
        self.sub = Some(subject.into());
        self
    }

    pub fn with_key_id(mut self, key_id: impl Into<String>) -> Self {
        self.kid = key_id.into();
        self
    }

    pub fn with_jti(mut self, jti: impl Into<String>) -> Self {
        self.jti = jti.into();
        self
    }

    pub fn with_leeway(mut self, leeway: Duration) -> Self {
        let seconds = leeway.num_seconds().max(0);
        self.nbf = self.iat.saturating_sub(seconds);
        self.exp = self.iat.saturating_add(seconds);
        self
    }

    pub fn validate(&self) -> Result<(), IdentityError> {
        if self.aud.trim().is_empty()
            || self.iss.trim().is_empty()
            || self.jti.trim().is_empty()
            || self.kid.trim().is_empty()
        {
            return Err(IdentityError::InvalidClaims(
                "audience, issuer, jti and kid are required".into(),
            ));
        }
        if self.nbf > self.exp {
            return Err(IdentityError::InvalidClaims(
                "not-before must not be after expiration".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IdentityMode {
    #[default]
    Disabled,
    Permissive,
    Required,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VerifiedIdentity {
    pub principal: Principal,
    pub issuer: String,
    pub key_id: String,
    pub expires_at: DateTime<Utc>,
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum IdentityError {
    #[error("signed identity token is required")]
    MissingToken,
    #[error("signed identity token is malformed: <redacted>")]
    MalformedToken(String),
    #[error("identity key is unknown: {kid}")]
    UnknownKey { kid: String },
    #[error("identity signature is invalid")]
    BadSignature,
    #[error("identity token expired at {exp}, now is {now}")]
    Expired { exp: i64, now: i64 },
    #[error("identity token is not valid before {nbf}, now is {now}")]
    NotYetValid { nbf: i64, now: i64 },
    #[error("identity audience mismatch: expected {expected}, got {got}")]
    AudienceMismatch { expected: String, got: String },
    #[error("identity token was already used: {jti}")]
    Replayed { jti: String },
    #[error("identity algorithm is not supported: {got}")]
    UnsupportedAlgorithm { got: String },
    #[error("identity replay cache is full")]
    ReplayCacheFull,
    #[error("identity claims are invalid: <redacted>")]
    InvalidClaims(String),
    #[error("identity key material is invalid")]
    KeyMaterial,
}

impl IdentityError {
    pub const fn error_code(&self) -> ErrorCode {
        ErrorCode::PolicyRejected
    }

    pub fn metric_result(&self) -> &'static str {
        match self {
            Self::MissingToken => "missing",
            Self::MalformedToken(_) | Self::InvalidClaims(_) => "invalid",
            Self::UnknownKey { .. } => "unknown_key",
            Self::BadSignature => "signature",
            Self::Expired { .. } => "expired",
            Self::NotYetValid { .. } => "not_yet_valid",
            Self::AudienceMismatch { .. } => "audience",
            Self::Replayed { .. } => "replayed",
            Self::UnsupportedAlgorithm { .. } => "algorithm",
            Self::ReplayCacheFull => "cache_full",
            Self::KeyMaterial => "key_material",
        }
    }
}

impl From<IdentityError> for FlektorError {
    fn from(error: IdentityError) -> Self {
        let details = match &error {
            IdentityError::Expired { exp, now } => {
                vec![serde_json::json!({ "reason": "expired", "exp": exp, "now": now })]
            }
            IdentityError::NotYetValid { nbf, now } => {
                vec![serde_json::json!({ "reason": "not_yet_valid", "nbf": nbf, "now": now })]
            }
            IdentityError::AudienceMismatch { expected, got } => {
                vec![serde_json::json!({ "reason": "audience", "expected": expected, "got": got })]
            }
            _ => vec![serde_json::json!({ "reason": error.metric_result() })],
        };
        FlektorError::new(error.error_code(), ErrorPhase::Dispatch, error.to_string())
            .with_details(details)
    }
}

/// Verifies bearer tokens and binds them to the expected service audience.
#[async_trait]
pub trait RequestIdentityVerifier: Send + Sync {
    /// Verifies `token` for `expected_audience` and returns its trusted identity.
    async fn verify(
        &self,
        token: &str,
        expected_audience: &str,
        now: DateTime<Utc>,
    ) -> Result<VerifiedIdentity, IdentityError>;

    /// Shares an in-memory token window with the host that manages these credentials.
    fn accepted_token_window(&self) -> Option<Arc<AcceptedTokens>> {
        None
    }
}

#[async_trait]
pub trait RequestIdentitySigner: Send + Sync {
    async fn sign(&self, claims: IdentityClaims) -> Result<String, IdentityError>;
}
