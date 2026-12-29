//! Reference Ed25519 signing and bounded token replay protection.

use crate::domain::context::{Principal, PrincipalKind};
use crate::ports::identity::model::{
    IdentityClaims, IdentityError, IdentityMode, RequestIdentitySigner, RequestIdentityVerifier,
    VerifiedIdentity,
};
use crate::ports::identity::{DEFAULT_IDENTITY_REPLAY_CAPACITY, IDENTITY_ALGORITHM};
use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD as EngineGeneralPurposeURLSAFENOPAD;
use chrono::{DateTime, Utc};
#[cfg(not(target_arch = "wasm32"))]
use ring::rand::SystemRandom;
#[cfg(not(target_arch = "wasm32"))]
use ring::signature::{ED25519, Ed25519KeyPair, KeyPair, UnparsedPublicKey};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, Mutex, RwLock};
use zeroize::Zeroizing;

#[derive(Clone, Debug, Deserialize, Serialize)]
struct IdentityHeader {
    alg: String,
    kid: String,
    typ: String,
}

#[derive(Clone)]
pub struct IdentityKeyPair {
    key_id: String,
    private_key: Zeroizing<Vec<u8>>,
    public_key: Vec<u8>,
}

impl fmt::Debug for IdentityKeyPair {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("IdentityKeyPair")
            .field("key_id", &self.key_id)
            .field("private_key", &"<redacted>")
            .field("public_key", &"<redacted>")
            .finish()
    }
}

impl IdentityKeyPair {
    #[cfg(not(target_arch = "wasm32"))]
    pub fn generate(key_id: impl Into<String>) -> Result<Self, IdentityError> {
        let rng = SystemRandom::new();
        let pkcs8 = Ed25519KeyPair::generate_pkcs8(&rng).map_err(|_| IdentityError::KeyMaterial)?;
        let key_pair =
            Ed25519KeyPair::from_pkcs8(pkcs8.as_ref()).map_err(|_| IdentityError::KeyMaterial)?;
        Ok(Self {
            key_id: key_id.into(),
            private_key: Zeroizing::new(pkcs8.as_ref().to_vec()),
            public_key: key_pair.public_key().as_ref().to_vec(),
        })
    }

    #[cfg(target_arch = "wasm32")]
    pub fn generate(_key_id: impl Into<String>) -> Result<Self, IdentityError> {
        Err(IdentityError::KeyMaterial)
    }

    pub fn key_id(&self) -> &str {
        &self.key_id
    }

    pub fn public_key(&self) -> &[u8] {
        &self.public_key
    }
}

#[derive(Clone)]
pub struct TestIdentitySigner {
    key: IdentityKeyPair,
    issuer: String,
}

impl fmt::Debug for TestIdentitySigner {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TestIdentitySigner")
            .field("key_id", &self.key.key_id)
            .field("issuer", &self.issuer)
            .field("private_key", &"<redacted>")
            .finish()
    }
}

impl TestIdentitySigner {
    pub fn new(key: IdentityKeyPair, issuer: impl Into<String>) -> Self {
        Self {
            key,
            issuer: issuer.into(),
        }
    }

    pub fn key_id(&self) -> &str {
        self.key.key_id()
    }

    pub fn public_key(&self) -> &[u8] {
        self.key.public_key()
    }
}

#[async_trait]
impl RequestIdentitySigner for TestIdentitySigner {
    async fn sign(&self, mut claims: IdentityClaims) -> Result<String, IdentityError> {
        if claims.iss.is_empty() {
            claims.iss.clone_from(&self.issuer);
        }
        if claims.kid.is_empty() {
            claims.kid.clone_from(&self.key.key_id);
        }
        claims.validate()?;
        VerifiedIdentity::encode_token(&self.key.private_key, &claims)
    }
}

pub(super) struct ReplayCache {
    max_entries: usize,
    seen: BTreeMap<String, i64>,
}

impl ReplayCache {
    pub(super) fn new(max_entries: usize) -> Self {
        Self {
            max_entries,
            seen: BTreeMap::new(),
        }
    }

    pub(super) fn check_and_insert(
        &mut self,
        jti: &str,
        expires_at: i64,
        now: i64,
        allow_when_full: bool,
    ) -> Result<(), IdentityError> {
        // Expired IDs no longer need capacity. In permissive mode a full cache
        // accepts without inserting; strict mode fails closed instead.
        self.seen.retain(|_, expiry| *expiry >= now);
        if self.seen.contains_key(jti) {
            return Err(IdentityError::Replayed { jti: jti.into() });
        }
        if self.seen.len() >= self.max_entries {
            return if allow_when_full {
                Ok(())
            } else {
                Err(IdentityError::ReplayCacheFull)
            };
        }
        self.seen.insert(jti.into(), expires_at);
        Ok(())
    }
}

#[derive(Clone)]
pub struct TestIdentityVerifier {
    keys: Arc<RwLock<BTreeMap<String, Vec<u8>>>>,
    replay: Arc<Mutex<ReplayCache>>,
    mode: IdentityMode,
}

impl fmt::Debug for TestIdentityVerifier {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TestIdentityVerifier")
            .field(
                "key_ids",
                &self
                    .keys
                    .read()
                    .map(|keys| keys.keys().cloned().collect::<Vec<_>>())
                    .ok(),
            )
            .field("mode", &self.mode)
            .field("replay", &"<bounded cache>")
            .finish()
    }
}

impl TestIdentityVerifier {
    pub fn new(max_replay_entries: usize) -> Self {
        Self::with_mode(max_replay_entries, IdentityMode::Required)
    }

    pub fn with_mode(max_replay_entries: usize, mode: IdentityMode) -> Self {
        Self {
            keys: Arc::new(RwLock::new(BTreeMap::new())),
            replay: Arc::new(Mutex::new(ReplayCache::new(max_replay_entries))),
            mode,
        }
    }

    pub fn add_public_key(&self, key_id: impl Into<String>, public_key: &[u8]) {
        if let Ok(mut keys) = self.keys.write() {
            keys.insert(key_id.into(), public_key.to_vec());
        }
    }

    pub fn remove_key(&self, key_id: &str) {
        if let Ok(mut keys) = self.keys.write() {
            keys.remove(key_id);
        }
    }

    pub fn mode(&self) -> IdentityMode {
        self.mode
    }

    pub(super) fn verify_inner(
        &self,
        token: &str,
        expected_audience: &str,
        now: DateTime<Utc>,
    ) -> Result<VerifiedIdentity, IdentityError> {
        let (header_part, claims_part, signature_part) = VerifiedIdentity::split_token(token)?;
        let header: IdentityHeader = VerifiedIdentity::decode_json(header_part)?;
        if header.alg != IDENTITY_ALGORITHM {
            return Err(IdentityError::UnsupportedAlgorithm { got: header.alg });
        }
        if header.typ != "flektor-identity" {
            return Err(IdentityError::MalformedToken(
                "unexpected token type".into(),
            ));
        }
        let claims: IdentityClaims = VerifiedIdentity::decode_json(claims_part)?;
        claims.validate()?;
        if claims.kid != header.kid {
            return Err(IdentityError::InvalidClaims(
                "header kid does not match claims".into(),
            ));
        }
        let key = self
            .keys
            .read()
            .map_err(|_| IdentityError::KeyMaterial)?
            .get(&header.kid)
            .cloned()
            .ok_or_else(|| IdentityError::UnknownKey {
                kid: header.kid.clone(),
            })?;
        let signature = VerifiedIdentity::decode_part(signature_part)?;
        let signing_input = format!("{header_part}.{claims_part}");
        verify_identity_signature(&signing_input, &signature, key.as_slice())?;

        let now = now.timestamp();
        if now < claims.nbf {
            return Err(IdentityError::NotYetValid {
                nbf: claims.nbf,
                now,
            });
        }
        if now > claims.exp {
            return Err(IdentityError::Expired {
                exp: claims.exp,
                now,
            });
        }
        if claims.aud != expected_audience {
            return Err(IdentityError::AudienceMismatch {
                expected: expected_audience.into(),
                got: claims.aud,
            });
        }
        let principal = Principal {
            subject: claims.sub.clone().unwrap_or_else(|| claims.iss.clone()),
            kind: PrincipalKind::Service,
            on_behalf_of: None,
        };
        let identity = VerifiedIdentity {
            principal,
            issuer: claims.iss.clone(),
            key_id: claims.kid.clone(),
            expires_at: DateTime::from_timestamp(claims.exp, 0)
                .ok_or_else(|| IdentityError::InvalidClaims("expiration is out of range".into()))?,
        };
        self.replay
            .lock()
            .map_err(|_| IdentityError::KeyMaterial)?
            .check_and_insert(
                &claims.jti,
                claims.exp,
                now,
                self.mode == IdentityMode::Permissive,
            )?;
        Ok(identity)
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn verify_identity_signature(
    signing_input: &str,
    signature: &[u8],
    public_key: &[u8],
) -> Result<(), IdentityError> {
    UnparsedPublicKey::new(&ED25519, public_key)
        .verify(signing_input.as_bytes(), signature)
        .map_err(|_| IdentityError::BadSignature)
}

#[cfg(target_arch = "wasm32")]
fn verify_identity_signature(
    _signing_input: &str,
    _signature: &[u8],
    _public_key: &[u8],
) -> Result<(), IdentityError> {
    Err(IdentityError::BadSignature)
}

#[async_trait]
impl RequestIdentityVerifier for TestIdentityVerifier {
    async fn verify(
        &self,
        token: &str,
        expected_audience: &str,
        now: DateTime<Utc>,
    ) -> Result<VerifiedIdentity, IdentityError> {
        self.verify_inner(token, expected_audience, now)
    }
}

pub struct TestIdentity {
    key: IdentityKeyPair,
    signer: TestIdentitySigner,
    verifier: TestIdentityVerifier,
}

impl fmt::Debug for TestIdentity {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TestIdentity")
            .field("key_id", &self.key.key_id)
            .field("signer", &self.signer)
            .field("verifier", &self.verifier)
            .finish()
    }
}

impl TestIdentity {
    pub fn generate(
        key_id: impl Into<String>,
        issuer: impl Into<String>,
    ) -> Result<Self, IdentityError> {
        let key = IdentityKeyPair::generate(key_id)?;
        let signer = TestIdentitySigner::new(key.clone(), issuer);
        let verifier = TestIdentityVerifier::new(DEFAULT_IDENTITY_REPLAY_CAPACITY);
        verifier.add_public_key(key.key_id.clone(), &key.public_key);
        Ok(Self {
            key,
            signer,
            verifier,
        })
    }

    pub fn signer(&self) -> &TestIdentitySigner {
        &self.signer
    }

    pub fn verifier(&self) -> &TestIdentityVerifier {
        &self.verifier
    }

    pub fn key_id(&self) -> &str {
        self.key.key_id()
    }

    pub fn public_key(&self) -> &[u8] {
        self.key.public_key()
    }
}

impl VerifiedIdentity {
    pub async fn admit_identity(
        verifier: Option<&dyn RequestIdentityVerifier>,
        token: Option<&str>,
        expected_audience: &str,
        now: DateTime<Utc>,
        mode: IdentityMode,
    ) -> Result<Option<VerifiedIdentity>, IdentityError> {
        if mode == IdentityMode::Disabled {
            return Ok(None);
        }
        let Some(token) = token.filter(|token| !token.trim().is_empty()) else {
            return if mode == IdentityMode::Required {
                Err(IdentityError::MissingToken)
            } else {
                Ok(None)
            };
        };
        let Some(verifier) = verifier else {
            let error = IdentityError::KeyMaterial;
            return if mode == IdentityMode::Required {
                Err(error)
            } else {
                Ok(None)
            };
        };
        match verifier.verify(token, expected_audience, now).await {
            Ok(identity) => Ok(Some(identity)),
            Err(_error) if mode == IdentityMode::Permissive => Ok(None),
            Err(error) => Err(error),
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    fn encode_token(private_key: &[u8], claims: &IdentityClaims) -> Result<String, IdentityError> {
        let header = IdentityHeader {
            alg: IDENTITY_ALGORITHM.into(),
            kid: claims.kid.clone(),
            typ: "flektor-identity".into(),
        };
        let encoder = EngineGeneralPurposeURLSAFENOPAD;
        let header_part =
            encoder.encode(serde_json::to_vec(&header).map_err(|_| IdentityError::KeyMaterial)?);
        let claims_part =
            encoder.encode(serde_json::to_vec(claims).map_err(|_| IdentityError::KeyMaterial)?);
        // The signature covers the encoded header and claims exactly as they
        // appear in the token; verification reconstructs this same input.
        let signing_input = format!("{header_part}.{claims_part}");
        let key_pair =
            Ed25519KeyPair::from_pkcs8(private_key).map_err(|_| IdentityError::KeyMaterial)?;
        let signature = key_pair.sign(signing_input.as_bytes());
        Ok(format!(
            "{signing_input}.{}",
            encoder.encode(signature.as_ref())
        ))
    }

    #[cfg(target_arch = "wasm32")]
    fn encode_token(
        _private_key: &[u8],
        _claims: &IdentityClaims,
    ) -> Result<String, IdentityError> {
        Err(IdentityError::KeyMaterial)
    }

    fn split_token(token: &str) -> Result<(&str, &str, &str), IdentityError> {
        let mut parts = token.split('.');
        let header = parts.next();
        let claims = parts.next();
        let signature = parts.next();
        if parts.next().is_some() || header.is_none() || claims.is_none() || signature.is_none() {
            return Err(IdentityError::MalformedToken(
                "expected three segments".into(),
            ));
        }
        Ok((
            header.unwrap_or_default(),
            claims.unwrap_or_default(),
            signature.unwrap_or_default(),
        ))
    }

    fn decode_part(part: &str) -> Result<Vec<u8>, IdentityError> {
        EngineGeneralPurposeURLSAFENOPAD
            .decode(part)
            .map_err(|_| IdentityError::MalformedToken("invalid base64 segment".into()))
    }

    fn decode_json<T: for<'de> Deserialize<'de>>(part: &str) -> Result<T, IdentityError> {
        let bytes = VerifiedIdentity::decode_part(part)?;
        serde_json::from_slice(&bytes)
            .map_err(|_| IdentityError::MalformedToken("invalid JSON segment".into()))
    }
}
