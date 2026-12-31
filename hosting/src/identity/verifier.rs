use reqwest::redirect::Policy as RedirectPolicy;
use std::collections::HashSet;
use std::fmt;

use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use chrono::{DateTime, TimeZone, Utc};
use flektor_contracts::domain::context::Principal;
use flektor_contracts::ports::{IdentityError, RequestIdentityVerifier, VerifiedIdentity};
use flektor_contracts::tls;
use jsonwebtoken::jwk::{
    AlgorithmParameters, EllipticCurve, Jwk, KeyAlgorithm, KeyOperations, PublicKeyUse,
};
use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode, decode_header};
use reqwest::{Certificate, Client};
use serde_json::Value;
use thiserror::Error;

use crate::identity::jwks::JwksCache;
use crate::identity::options::{
    IdentityKindSource, OidcConfigurationError, OidcOptions, ReplayOptions,
};
use crate::identity::replay::{ReplayError, ReplayWindow};

#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum OidcProviderError {
    #[error("OIDC provider configuration is invalid")]
    InvalidConfiguration,
    #[error("OIDC identity keys are unavailable")]
    Unavailable,
}

pub struct OidcIdentityVerifier {
    options: OidcOptions,
    jwks: JwksCache,
    replay: Option<ReplayWindow>,
}

impl fmt::Debug for OidcIdentityVerifier {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("OidcIdentityVerifier")
            .field("options", &self.options)
            .field("replay_enabled", &self.replay.is_some())
            .finish_non_exhaustive()
    }
}

impl OidcIdentityVerifier {
    pub fn new(options: OidcOptions) -> Result<Self, OidcConfigurationError> {
        options.validate()?;
        tls::initialize_tls_provider().map_err(|_| OidcConfigurationError::Invalid)?;
        let mut client = Client::builder()
            .timeout(options.request_timeout)
            .redirect(RedirectPolicy::none());
        if let Some(pem) = &options.root_certificates_pem {
            let roots = Certificate::from_pem_bundle(pem)
                .ok()
                .filter(|roots| !roots.is_empty())
                .ok_or(OidcConfigurationError::Invalid)?;
            client = client.tls_certs_only(roots);
        }
        let client = client
            .build()
            .map_err(|_| OidcConfigurationError::Invalid)?;
        Ok(Self::with_client(options, client))
    }

    fn with_client(options: OidcOptions, client: Client) -> Self {
        let jwks = JwksCache::new(
            client,
            options.jwks_url.clone(),
            options.jwks_ttl,
            options.unknown_kid_refresh_interval,
            options.max_jwks_bytes,
        );
        let replay = options
            .replay
            .map(|ReplayOptions { capacity }| ReplayWindow::new(capacity));
        Self {
            options,
            jwks,
            replay,
        }
    }

    pub async fn warm_up(&self) -> Result<(), OidcProviderError> {
        self.jwks
            .warm_up()
            .await
            .map_err(|_| OidcProviderError::Unavailable)
    }

    fn allowed_algorithm(algorithm: Algorithm) -> bool {
        matches!(
            algorithm,
            Algorithm::RS256 | Algorithm::ES256 | Algorithm::EdDSA
        )
    }

    fn key_supports_algorithm(key: &Jwk, algorithm: Algorithm) -> bool {
        if key
            .common
            .public_key_use
            .as_ref()
            .is_some_and(|key_use| !matches!(key_use, PublicKeyUse::Signature))
            || key
                .common
                .key_operations
                .as_ref()
                .is_some_and(|operations| !operations.contains(&KeyOperations::Verify))
        {
            return false;
        }
        if key
            .common
            .key_algorithm
            .is_some_and(|key_algorithm| !Self::key_algorithm_matches(key_algorithm, algorithm))
        {
            return false;
        }
        match (&key.algorithm, algorithm) {
            (AlgorithmParameters::RSA(parameters), Algorithm::RS256) => {
                let Ok(modulus) = URL_SAFE_NO_PAD.decode(&parameters.n) else {
                    return false;
                };
                let Ok(exponent) = URL_SAFE_NO_PAD.decode(&parameters.e) else {
                    return false;
                };
                modulus.len() >= 256
                    && modulus.first().is_some_and(|byte| byte & 0x80 != 0)
                    && !exponent.is_empty()
                    && exponent.len() <= 4
            }
            (AlgorithmParameters::EllipticCurve(parameters), Algorithm::ES256) => {
                parameters.curve == EllipticCurve::P256
                    && URL_SAFE_NO_PAD
                        .decode(&parameters.x)
                        .is_ok_and(|coordinate| coordinate.len() == 32)
                    && URL_SAFE_NO_PAD
                        .decode(&parameters.y)
                        .is_ok_and(|coordinate| coordinate.len() == 32)
            }
            (AlgorithmParameters::OctetKeyPair(parameters), Algorithm::EdDSA) => {
                parameters.curve == EllipticCurve::Ed25519
                    && URL_SAFE_NO_PAD
                        .decode(&parameters.x)
                        .is_ok_and(|public_key| public_key.len() == 32)
            }
            _ => false,
        }
    }

    fn key_algorithm_matches(key_algorithm: KeyAlgorithm, algorithm: Algorithm) -> bool {
        matches!(
            (key_algorithm, algorithm),
            (KeyAlgorithm::RS256, Algorithm::RS256)
                | (KeyAlgorithm::ES256, Algorithm::ES256)
                | (KeyAlgorithm::EdDSA, Algorithm::EdDSA)
        )
    }

    fn validate_claims(
        &self,
        claims: &Value,
        now: DateTime<Utc>,
    ) -> Result<(String, i64, DateTime<Utc>), IdentityError> {
        if claims
            .get("sub")
            .and_then(Value::as_str)
            .is_none_or(|subject| subject.trim().is_empty() || subject.len() > 4_096)
        {
            return Err(Self::invalid_token());
        }
        let issuer = claims
            .get("iss")
            .and_then(Value::as_str)
            .filter(|issuer| self.options.issuers.iter().any(|allowed| allowed == issuer))
            .ok_or_else(Self::invalid_token)?;
        let expiration = claims
            .get("exp")
            .and_then(Value::as_i64)
            .ok_or_else(Self::invalid_token)?;
        let leeway =
            i64::try_from(self.options.leeway.as_secs()).map_err(|_| Self::invalid_token())?;
        if expiration.saturating_add(leeway) < now.timestamp() {
            return Err(Self::invalid_token());
        }
        if let Some(not_before) = claims.get("nbf") {
            let not_before = not_before.as_i64().ok_or_else(Self::invalid_token)?;
            if not_before > now.timestamp().saturating_add(leeway) {
                return Err(Self::invalid_token());
            }
        }
        let expiry_time = Utc
            .timestamp_opt(expiration.saturating_add(leeway), 0)
            .single()
            .ok_or_else(Self::invalid_token)?;
        Ok((issuer.to_owned(), expiration, expiry_time))
    }

    fn map_principal(&self, claims: &Value) -> Result<Principal, IdentityError> {
        let subject = claims
            .get(&self.options.claim_mapping.subject_claim)
            .and_then(Value::as_str)
            .filter(|subject| !subject.trim().is_empty() && subject.len() <= 4_096)
            .ok_or_else(Self::invalid_token)?
            .to_owned();
        let kind = match &self.options.claim_mapping.kind {
            IdentityKindSource::Fixed(kind) => kind.clone(),
            IdentityKindSource::Claim(mapping) => {
                let value = claims
                    .get(&mapping.claim)
                    .and_then(Value::as_str)
                    .ok_or_else(Self::invalid_token)?;
                mapping
                    .values
                    .get(value)
                    .cloned()
                    .ok_or_else(Self::invalid_token)?
            }
        };
        let on_behalf_of = self
            .options
            .claim_mapping
            .on_behalf_of_claim
            .as_ref()
            .map(|claim| {
                claims
                    .get(claim)
                    .and_then(Value::as_str)
                    .filter(|value| !value.trim().is_empty() && value.len() <= 4_096)
                    .map(str::to_owned)
                    .ok_or_else(Self::invalid_token)
            })
            .transpose()?;
        Ok(Principal {
            subject,
            kind,
            on_behalf_of,
        })
    }

    fn validation(&self, algorithm: Algorithm) -> Validation {
        let mut validation = Validation::new(algorithm);
        validation.algorithms = vec![algorithm];
        validation.set_issuer(&self.options.issuers);
        validation.set_audience(&[self.options.audience.as_str()]);
        validation.required_spec_claims = HashSet::from([
            "exp".to_owned(),
            "iss".to_owned(),
            "aud".to_owned(),
            "sub".to_owned(),
        ]);
        validation.validate_exp = false;
        validation.validate_nbf = false;
        validation.validate_aud = true;
        validation
    }

    fn invalid_token() -> IdentityError {
        IdentityError::MalformedToken("identity token is invalid".into())
    }
}

#[async_trait]
impl RequestIdentityVerifier for OidcIdentityVerifier {
    async fn verify(
        &self,
        token: &str,
        expected_audience: &str,
        now: DateTime<Utc>,
    ) -> Result<VerifiedIdentity, IdentityError> {
        if token.is_empty() {
            return Err(IdentityError::MissingToken);
        }
        if token.len() > self.options.max_token_bytes || expected_audience != self.options.audience
        {
            return Err(Self::invalid_token());
        }
        let header = decode_header(token).map_err(|_| Self::invalid_token())?;
        if !Self::allowed_algorithm(header.alg) {
            return Err(Self::invalid_token());
        }
        let key_id = header
            .kid
            .as_deref()
            .filter(|key_id| !key_id.trim().is_empty())
            .ok_or_else(Self::invalid_token)?;
        let jwk = self
            .jwks
            .key(key_id)
            .await
            .map_err(|_| Self::invalid_token())?;
        if !Self::key_supports_algorithm(&jwk, header.alg) {
            return Err(Self::invalid_token());
        }
        let key = DecodingKey::from_jwk(&jwk).map_err(|_| Self::invalid_token())?;
        let claims = decode::<Value>(token, &key, &self.validation(header.alg))
            .map_err(|_| Self::invalid_token())?
            .claims;
        let (issuer, expiration, valid_until) = self.validate_claims(&claims, now)?;
        let principal = self.map_principal(&claims)?;
        if let Some(replay) = &self.replay {
            let token_id = claims
                .get("jti")
                .and_then(Value::as_str)
                .filter(|token_id| !token_id.trim().is_empty())
                .ok_or_else(Self::invalid_token)?;
            match replay.record(token_id, valid_until, now) {
                Ok(()) => {}
                Err(ReplayError::Repeated) => {
                    return Err(IdentityError::Replayed {
                        jti: "<redacted>".into(),
                    });
                }
                Err(ReplayError::Full) => return Err(IdentityError::ReplayCacheFull),
            }
        }
        let expires_at = Utc
            .timestamp_opt(expiration, 0)
            .single()
            .ok_or_else(Self::invalid_token)?;
        Ok(VerifiedIdentity {
            principal,
            issuer,
            key_id: key_id.to_owned(),
            expires_at,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::time::Duration;

    use base64::Engine as _;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use chrono::{Duration as ChronoDuration, TimeZone, Utc};
    use flektor_contracts::domain::context::PrincipalKind;
    use flektor_contracts::ports::{IdentityError, RequestIdentityVerifier};
    use flektor_contracts::tls;
    use jsonwebtoken::jwk::{JwkSet, KeyAlgorithm};
    use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
    use ring::rand::SystemRandom;
    use ring::signature::{Ed25519KeyPair, KeyPair};
    use serde_json::{Value, json};
    use url::Url;

    use crate::identity::options::{ClaimMapping, MAX_REPLAY_CAPACITY, OidcOptions, ReplayOptions};
    use crate::identity::verifier::OidcIdentityVerifier;

    fn identity_key() -> (Vec<u8>, Ed25519KeyPair, JwkSet) {
        let pair = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new()).expect("key");
        let private_key = pair.as_ref().to_vec();
        let key = Ed25519KeyPair::from_pkcs8(&private_key).expect("key pair");
        let jwks = json!({
            "keys": [{
                "kty": "OKP",
                "crv": "Ed25519",
                "x": URL_SAFE_NO_PAD.encode(key.public_key().as_ref()),
                "kid": "issuer-key",
                "use": "sig",
                "alg": "EdDSA"
            }]
        });
        (
            private_key,
            key,
            serde_json::from_value(jwks).expect("JWK set"),
        )
    }

    fn options() -> OidcOptions {
        OidcOptions {
            jwks_url: Url::parse("https://issuer.example/.well-known/jwks.json").expect("URL"),
            issuers: vec!["https://issuer.example".into()],
            audience: "flektor-engine".into(),
            leeway: Duration::from_secs(30),
            jwks_ttl: Duration::from_secs(60),
            request_timeout: Duration::from_secs(5),
            unknown_kid_refresh_interval: Duration::from_secs(5),
            max_jwks_bytes: 1_048_576,
            max_token_bytes: 16_384,
            claim_mapping: ClaimMapping::default(),
            replay: None,
            root_certificates_pem: None,
        }
    }

    fn signed_token(private_key: &[u8], claims: &Value, algorithm: Algorithm) -> String {
        let mut header = Header::new(algorithm);
        header.kid = Some("issuer-key".into());
        let encoding_key = EncodingKey::from_ed_der(private_key);
        encode(&header, &claims, &encoding_key).expect("signed JWT")
    }

    async fn verifier_with_jwks(options: OidcOptions, jwks: JwkSet) -> OidcIdentityVerifier {
        tls::initialize_tls_provider().expect("install the TLS provider");
        let client = reqwest::Client::new();
        let verifier = OidcIdentityVerifier::with_client(options, client);
        verifier.jwks.seed(jwks).await;
        verifier
    }

    fn valid_claims(now: chrono::DateTime<Utc>) -> Value {
        json!({
            "iss": "https://issuer.example",
            "aud": "flektor-engine",
            "sub": "service:billing",
            "iat": now.timestamp(),
            "exp": (now + ChronoDuration::minutes(5)).timestamp(),
            "nbf": (now - ChronoDuration::seconds(1)).timestamp(),
            "jti": "token-1"
        })
    }

    #[tokio::test]
    async fn verifies_signed_identity_and_maps_the_verified_subject() {
        // Arrange
        let (private_key, _, jwks) = identity_key();
        let now = Utc
            .with_ymd_and_hms(2026, 10, 19, 12, 0, 0)
            .single()
            .expect("timestamp");
        let token = signed_token(&private_key, &valid_claims(now), Algorithm::EdDSA);
        let verifier = verifier_with_jwks(options(), jwks).await;

        // Act
        let result = verifier.verify(&token, "flektor-engine", now).await;

        // Assert
        let identity = result.expect("verified identity");
        assert_eq!(identity.principal.subject, "service:billing");
        assert_eq!(identity.principal.kind, PrincipalKind::Service);
        assert_eq!(identity.issuer, "https://issuer.example");
        assert_eq!(identity.key_id, "issuer-key");
    }

    #[tokio::test]
    async fn rejects_expired_not_yet_valid_wrong_issuer_and_wrong_audience_tokens() {
        // Arrange
        let (private_key, _, jwks) = identity_key();
        let now = Utc::now();
        let verifier = verifier_with_jwks(options(), jwks).await;
        let mut expired = valid_claims(now);
        expired["exp"] = json!((now - ChronoDuration::minutes(5)).timestamp());
        let mut not_yet_valid = valid_claims(now);
        not_yet_valid["nbf"] = json!((now + ChronoDuration::minutes(5)).timestamp());
        let mut wrong_issuer = valid_claims(now);
        wrong_issuer["iss"] = json!("https://untrusted.example");
        let mut wrong_audience = valid_claims(now);
        wrong_audience["aud"] = json!("other-service");
        let cases = [expired, not_yet_valid, wrong_issuer, wrong_audience]
            .map(|claims| signed_token(&private_key, &claims, Algorithm::EdDSA));

        // Act
        let mut outcomes = Vec::with_capacity(cases.len());
        for token in &cases {
            outcomes.push(verifier.verify(token, "flektor-engine", now).await);
        }

        // Assert
        assert!(outcomes.iter().all(Result::is_err));
        for (result, token) in outcomes.iter().zip(&cases) {
            let error = result.as_ref().expect_err("invalid claim").to_string();
            assert!(error.contains("<redacted>"));
            assert!(!error.contains(token));
            assert!(!error.contains("untrusted.example"));
            assert!(!error.contains("other-service"));
        }
    }

    #[tokio::test]
    async fn configured_claim_mapping_requires_and_maps_every_selected_claim() {
        // Arrange
        let (private_key, _, jwks) = identity_key();
        let now = Utc::now();
        let mut claims = valid_claims(now);
        claims["principal_type"] = json!("human");
        claims["actor"] = json!("operator:42");
        let mapping = ClaimMapping::default()
            .with_subject_claim("sub")
            .with_kind_claim(
                "principal_type",
                BTreeMap::from([("human".into(), PrincipalKind::User)]),
            )
            .with_on_behalf_of_claim("actor");
        let verifier = verifier_with_jwks(options().with_claim_mapping(mapping), jwks).await;
        let token = signed_token(&private_key, &claims, Algorithm::EdDSA);
        claims["actor"] = Value::Null;
        let missing_mapped_claim = signed_token(&private_key, &claims, Algorithm::EdDSA);

        // Act
        let accepted = verifier.verify(&token, "flektor-engine", now).await;
        let rejected = verifier
            .verify(&missing_mapped_claim, "flektor-engine", now)
            .await;

        // Assert
        let identity = accepted.expect("mapped identity");
        assert_eq!(identity.principal.kind, PrincipalKind::User);
        assert_eq!(
            identity.principal.on_behalf_of.as_deref(),
            Some("operator:42")
        );
        assert!(rejected.is_err());
    }

    #[tokio::test]
    async fn replay_window_is_bounded_and_redacts_the_token_identifier() {
        // Arrange
        let (private_key, _, jwks) = identity_key();
        let now = Utc::now();
        let verifier = verifier_with_jwks(
            options().with_replay(ReplayOptions::new(1).expect("capacity")),
            jwks,
        )
        .await;
        let first = signed_token(&private_key, &valid_claims(now), Algorithm::EdDSA);
        let mut second_claims = valid_claims(now);
        second_claims["jti"] = json!("token-2");
        let second = signed_token(&private_key, &second_claims, Algorithm::EdDSA);

        // Act
        let first_result = verifier.verify(&first, "flektor-engine", now).await;
        let duplicate = verifier.verify(&first, "flektor-engine", now).await;
        let full = verifier.verify(&second, "flektor-engine", now).await;

        // Assert
        assert!(first_result.is_ok());
        assert!(matches!(duplicate, Err(IdentityError::Replayed { .. })));
        assert!(matches!(full, Err(IdentityError::ReplayCacheFull)));
        assert!(
            !duplicate
                .expect_err("replay")
                .to_string()
                .contains("token-1")
        );
    }

    #[tokio::test]
    async fn rejects_symmetric_none_unknown_and_too_short_keys() {
        // Arrange
        let (private_key, _, jwks) = identity_key();
        let now = Utc::now();
        let verifier = verifier_with_jwks(options(), jwks.clone()).await;
        let symmetric = format!(
            "{}.{}.invalid",
            URL_SAFE_NO_PAD.encode(r#"{"alg":"HS256","kid":"issuer-key"}"#),
            URL_SAFE_NO_PAD.encode(valid_claims(now).to_string())
        );
        let no_algorithm = format!(
            "{}.{}.",
            URL_SAFE_NO_PAD.encode(r#"{"alg":"none","kid":"issuer-key"}"#),
            URL_SAFE_NO_PAD.encode(valid_claims(now).to_string())
        );
        let unknown_kid = {
            let mut header = Header::new(Algorithm::EdDSA);
            header.kid = Some("unknown".into());
            encode(
                &header,
                &valid_claims(now),
                &EncodingKey::from_ed_der(&private_key),
            )
            .expect("signed token")
        };
        let short_rsa = json!({
            "keys": [{"kty":"RSA","kid":"short","alg":"RS256","n":"AQAB","e":"AQAB"}]
        });
        let short_rsa: JwkSet = serde_json::from_value(short_rsa).expect("JWK set");
        let short_key = short_rsa.keys.first().expect("key");

        // Act
        let symmetric_result = verifier.verify(&symmetric, "flektor-engine", now).await;
        let none_result = verifier.verify(&no_algorithm, "flektor-engine", now).await;
        let unknown_result = verifier.verify(&unknown_kid, "flektor-engine", now).await;
        let short_key_allowed =
            OidcIdentityVerifier::key_supports_algorithm(short_key, Algorithm::RS256);

        // Assert
        assert!(symmetric_result.is_err());
        assert!(none_result.is_err());
        assert!(unknown_result.is_err());
        assert!(!short_key_allowed);
    }

    #[test]
    fn a_configured_authority_must_contain_a_certificate() {
        // Act
        let results = ["", "not a certificate"]
            .map(|pem| OidcIdentityVerifier::new(options().with_root_certificates_pem(pem)));

        // Assert
        assert!(results.iter().all(Result::is_err));
    }

    #[test]
    fn options_reject_http_credentials_unbounded_limits_and_replay_capacity() {
        // Arrange
        let http = Url::parse("http://127.0.0.1:8200/jwks").expect("URL");
        let credentials = Url::parse("https://user:password@issuer.example/jwks").expect("URL");
        let options = OidcOptions::new(
            Url::parse("https://issuer.example/jwks").expect("URL"),
            ["https://issuer.example".into()],
            "flektor-engine",
        )
        .expect("valid options");

        // Act
        let http_options = OidcOptions::new(http, ["issuer".into()], "audience");
        let credential_options = OidcOptions::new(credentials, ["issuer".into()], "audience");
        let excessive = options.with_leeway(Duration::from_secs(301));
        let replay = ReplayOptions::new(MAX_REPLAY_CAPACITY + 1);

        // Assert
        assert!(http_options.is_err());
        assert!(credential_options.is_err());
        assert!(excessive.validate().is_err());
        assert!(replay.is_err());
        assert_eq!(OidcOptions::default_leeway(), Duration::from_secs(30));
    }

    #[test]
    fn jwks_requires_signature_use_and_an_algorithm_bound_to_the_key() {
        // Arrange
        let (_, _, mut jwks) = identity_key();
        let key = jwks.keys.first_mut().expect("key");
        key.common.key_algorithm = Some(KeyAlgorithm::ES256);

        // Act
        let accepted = OidcIdentityVerifier::key_supports_algorithm(key, Algorithm::EdDSA);

        // Assert
        assert!(!accepted);
    }
}
