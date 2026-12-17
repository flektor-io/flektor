use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::fmt::{Display, Formatter, Result as FmtResult};
use std::str::FromStr;
use thiserror::Error;

use crate::domain::context::{ExecutionRef, InvocationTarget, ProductScope, Scope};
use crate::domain::error::CoreError;
use crate::domain::utils::CanonicalJson;
use flektor_plugin_sdk::effect_key;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum IdempotencyError {
    #[error("idempotency key must not be empty")]
    EmptyKey,
    #[error("idempotency key must not have surrounding whitespace")]
    SurroundingWhitespace,
    #[error("idempotency key exceeds the 256 byte limit")]
    KeyTooLong,
    #[error("request fingerprint must have the form sha256:<64 lowercase hex characters>")]
    InvalidFingerprint,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct IdempotencyKey(String);

impl IdempotencyKey {
    pub const MAX_BYTES: usize = 256;

    pub fn new(value: impl Into<String>) -> Result<Self, IdempotencyError> {
        let value = value.into();
        if value.is_empty() {
            return Err(IdempotencyError::EmptyKey);
        }
        if value.trim() != value {
            return Err(IdempotencyError::SurroundingWhitespace);
        }
        if value.len() > Self::MAX_BYTES {
            return Err(IdempotencyError::KeyTooLong);
        }
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl AsRef<str> for IdempotencyKey {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl Display for IdempotencyKey {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "camelCase")]
pub enum Idempotency {
    #[default]
    None,
    Key(IdempotencyKey),
}

/// Derives the stable key shared by attempts and redeliveries of one node activation.
pub fn invocation_effect_key(
    scope: &ProductScope,
    execution: &ExecutionRef,
    node_id: &str,
    iteration_path: &[u32],
    invocation_id: &str,
) -> Result<String, CoreError> {
    scope.validate()?;
    execution.validate()?;
    if node_id.trim().is_empty() || invocation_id.trim().is_empty() {
        return Err(CoreError::InvalidCommand {
            reason: "effect identity requires a node and invocation".into(),
        });
    }
    let activation_identity =
        serde_json::to_string(&(execution.run_id.as_str(), iteration_path, invocation_id))
            .map_err(|_| CoreError::InvalidCommand {
                reason: "serialize effect identity".into(),
            })?;
    Ok(effect_key(
        &scope.canonical_key(),
        &execution.execution_id,
        node_id,
        &activation_identity,
    ))
}

impl Idempotency {
    pub fn key(&self) -> Option<&IdempotencyKey> {
        match self {
            Self::None => None,
            Self::Key(key) => Some(key),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RequestFingerprint(String);

impl RequestFingerprint {
    pub fn new(value: impl Into<String>) -> Result<Self, IdempotencyError> {
        let value = value.into();
        let fingerprint = Self(value);
        fingerprint.validate()?;
        Ok(fingerprint)
    }

    pub fn validate(&self) -> Result<(), IdempotencyError> {
        let valid = self.0.len() == 71
            && self.0.starts_with("sha256:")
            && self.0[7..].bytes().all(|byte| byte.is_ascii_hexdigit())
            && self.0[7..]
                .chars()
                .all(|character| !character.is_ascii_uppercase());
        if valid {
            Ok(())
        } else {
            Err(IdempotencyError::InvalidFingerprint)
        }
    }

    fn from_digest(digest: [u8; 32]) -> Self {
        Self(format!("sha256:{}", hex::encode(digest)))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl AsRef<str> for RequestFingerprint {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl Display for RequestFingerprint {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter.write_str(self.as_str())
    }
}

impl FromStr for RequestFingerprint {
    type Err = IdempotencyError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::new(value)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProfileIdentity<'a> {
    pub fingerprint: &'a str,
    pub version: u64,
}

#[derive(Clone, Copy, Debug)]
pub struct RequestIdentity<'a> {
    pub target: &'a str,
    pub scope: &'a str,
    pub input: &'a Value,
    pub definition_hash: Option<&'a str>,
    pub profile: Option<ProfileIdentity<'a>>,
}

impl<'a> RequestIdentity<'a> {
    pub fn new(target: &'a str, scope: &'a str, input: &'a Value) -> Self {
        Self {
            target,
            scope,
            input,
            definition_hash: None,
            profile: None,
        }
    }

    pub fn with_definition_hash(mut self, definition_hash: &'a str) -> Self {
        self.definition_hash = Some(definition_hash);
        self
    }

    pub fn with_profile(mut self, profile: Option<ProfileIdentity<'a>>) -> Self {
        self.profile = profile;
        self
    }
}

impl IdempotencyKey {
    pub const KEYED_IDENTITY_DOMAIN: &'static [u8] = b"flektor.inv.v1";
    pub const KEYLESS_BASE_DOMAIN: &'static [u8] = b"flektor.fanout.base.v1";
    pub const KEYLESS_IDENTITY_DOMAIN: &'static [u8] = b"flektor.fanout.id.v1";
    pub const KEYLESS_FANOUT_BUCKET_COUNT: u16 = 32;

    pub fn derive_execution_id(target: &str, scope: &str, key: &IdempotencyKey) -> String {
        // The domain separator and zero-delimited fields are part of the
        // persisted identity contract. Do not reorder or rename them without
        // an explicit compatibility migration.
        let mut hasher = Sha256::new();
        hasher.update(Self::KEYED_IDENTITY_DOMAIN);
        hasher.update([0]);
        hasher.update(target.as_bytes());
        hasher.update([0]);
        hasher.update(scope.as_bytes());
        hasher.update([0]);
        hasher.update(key.as_str().as_bytes());
        format!("idemp_{}", hex::encode(hasher.finalize()))
    }

    pub fn derive_keyless_execution_id(
        definition_id: &str,
        scope: &str,
        input: &Value,
        bucket_count: Option<u16>,
        bucket: Option<u16>,
    ) -> String {
        let input_hash = RequestFingerprint::of(definition_id, scope, input).to_string();
        let selected_bucket = bucket
            .map(|value| {
                bucket_count
                    .filter(|count| *count > 0)
                    .map_or(value, |count| value % count)
            })
            .unwrap_or_else(|| {
                bucket_count
                    .filter(|count| *count > 0)
                    .map(|count| Self::derive_keyless_bucket(definition_id, &input_hash, count))
                    .unwrap_or(0)
            });
        let mut hasher = Sha256::new();
        hasher.update(Self::KEYLESS_IDENTITY_DOMAIN);
        hasher.update([0]);
        hasher.update(definition_id.as_bytes());
        hasher.update([0]);
        hasher.update(input_hash.as_bytes());
        hasher.update([0]);
        hasher.update(selected_bucket.to_string().as_bytes());
        format!("fanout_{}", hex::encode(hasher.finalize()))
    }

    pub fn derive_keyless_bucket(definition_id: &str, input_hash: &str, bucket_count: u16) -> u16 {
        // A zero bucket count is a programmer/configuration error; callers that
        // receive an optional count normalize it before reaching this helper.
        assert!(bucket_count > 0);
        let mut base = Sha256::new();
        base.update(Self::KEYLESS_BASE_DOMAIN);
        base.update([0]);
        base.update(definition_id.as_bytes());
        base.update([0]);
        base.update(input_hash.as_bytes());
        let digest = base.finalize();
        u16::from_be_bytes([digest[0], digest[1]]) % bucket_count
    }

    pub fn derive_keyless_execution_id_for_target(
        target: &InvocationTarget,
        input: &Value,
        bucket_count: Option<u16>,
        bucket: Option<u16>,
    ) -> Result<String, CoreError> {
        target.validate()?;
        Ok(Self::derive_keyless_execution_id(
            &target.canonical(),
            target.scope().map_or("", Scope::as_str),
            input,
            bucket_count,
            bucket,
        ))
    }

    pub fn derive_execution_id_for_target(
        target: &InvocationTarget,
        key: &IdempotencyKey,
    ) -> Result<String, CoreError> {
        target.validate()?;
        Ok(IdempotencyKey::derive_execution_id(
            &target.canonical(),
            target.scope().map_or("", Scope::as_str),
            key,
        ))
    }

    pub fn derive_execution_id_for_invocation(
        target: &InvocationTarget,
        namespace: &str,
        key: &IdempotencyKey,
    ) -> Result<String, CoreError> {
        target.validate()?;
        Ok(IdempotencyKey::derive_execution_id(
            &target.canonical(),
            namespace,
            key,
        ))
    }
}

impl RequestFingerprint {
    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: JSON values are serializable."
    )]
    pub fn for_identity(identity: &RequestIdentity<'_>) -> RequestFingerprint {
        let mut canonical = serde_json::Map::new();
        canonical.insert("input".into(), CanonicalJson::canonicalize(identity.input));
        canonical.insert("scope".into(), Value::String(identity.scope.into()));
        canonical.insert("target".into(), Value::String(identity.target.into()));
        if let Some(definition_hash) = identity.definition_hash {
            canonical.insert(
                "definitionHash".into(),
                Value::String(definition_hash.into()),
            );
        }
        if let Some(profile) = identity.profile {
            canonical.insert(
                "profile".into(),
                serde_json::json!({
                    "fingerprint": profile.fingerprint,
                    "version": profile.version,
                }),
            );
        }
        let encoded =
            serde_json::to_vec(&Value::Object(canonical)).expect("JSON values are serializable");
        RequestFingerprint::from_digest(Sha256::digest(encoded).into())
    }

    pub fn of(target: &str, scope: &str, input: &Value) -> RequestFingerprint {
        RequestFingerprint::for_identity(&RequestIdentity::new(target, scope, input))
    }

    pub fn for_target(
        target: &InvocationTarget,
        input: &Value,
    ) -> Result<RequestFingerprint, CoreError> {
        target.validate()?;
        Ok(RequestFingerprint::of(
            &target.canonical(),
            target.scope().map_or("", Scope::as_str),
            input,
        ))
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::context::{ExecutionRef, ProductScope};
    use crate::domain::runtime::{
        Idempotency, IdempotencyError, IdempotencyKey, InvocationTarget, ProfileIdentity,
        RequestFingerprint, RequestIdentity, Scope, invocation_effect_key,
    };
    use crate::domain::utils::Version;
    use std::collections::BTreeSet as CollectionsBTreeSet;

    use serde_json::json;

    fn target() -> InvocationTarget {
        InvocationTarget::WorkflowRun {
            workflow_id: "orders".into(),
            version: Version::init(),
            scope: Some(Scope::new("tenant").expect("scope")),
        }
    }

    fn unavailable() -> InvocationTarget {
        InvocationTarget::Service {
            service: "  ".into(),
            handler: "charge".into(),
            scope: None,
        }
    }

    #[test]
    fn an_idempotency_key_rejects_an_empty_padded_or_oversized_value() {
        // Arrange
        let empty = "";
        let padded = " key ";
        let oversized = "x".repeat(IdempotencyKey::MAX_BYTES + 1);

        // Act
        let empty_result = IdempotencyKey::new(empty);
        let padded_result = IdempotencyKey::new(padded);
        let oversized_result = IdempotencyKey::new(oversized);
        let valid = IdempotencyKey::new("order-1").expect("valid key");

        // Assert
        assert_eq!(empty_result, Err(IdempotencyError::EmptyKey));
        assert_eq!(padded_result, Err(IdempotencyError::SurroundingWhitespace));
        assert_eq!(oversized_result, Err(IdempotencyError::KeyTooLong));
        assert_eq!(valid.as_str(), "order-1");
        assert_eq!(valid.as_ref(), "order-1");
        assert_eq!(valid.to_string(), "order-1");
    }

    #[test]
    fn the_idempotency_wrapper_reports_the_key_it_carries() {
        // Arrange
        let key = IdempotencyKey::new("order-1").expect("valid key");
        let none = Idempotency::default();
        let some = Idempotency::Key(key.clone());

        // Act
        let missing = none.key();
        let present = some.key().cloned();

        // Assert
        assert!(missing.is_none());
        assert_eq!(present, Some(key));
        assert_eq!(none, Idempotency::None);
    }

    #[test]
    fn the_idempotency_wrapper_round_trips_through_its_tagged_json_form() {
        // Arrange
        let value = Idempotency::Key(IdempotencyKey::new("order-1").expect("valid key"));

        // Act
        let encoded = serde_json::to_value(&value).expect("serialize");
        let decoded: Idempotency = serde_json::from_value(encoded.clone()).expect("decode");

        // Assert
        assert_eq!(encoded["kind"], json!("key"));
        assert_eq!(decoded, value);
    }

    #[test]
    fn a_request_fingerprint_only_accepts_lowercase_sha256_hex() {
        // Arrange
        let valid = format!("sha256:{}", "a".repeat(64));
        let short = "sha256:abc".to_string();
        let upper = format!("sha256:{}", "A".repeat(64));
        let wrong_prefix = format!("md5:{}", "a".repeat(64));

        // Act
        let valid_result = RequestFingerprint::new(valid.clone());
        let short_result = RequestFingerprint::new(short);
        let upper_result = RequestFingerprint::new(upper);
        let prefix_result = RequestFingerprint::new(wrong_prefix);
        let parsed: Result<RequestFingerprint, IdempotencyError> = valid.parse();

        // Assert
        assert_eq!(valid_result.expect("valid").as_str(), valid);
        assert_eq!(short_result, Err(IdempotencyError::InvalidFingerprint));
        assert_eq!(upper_result, Err(IdempotencyError::InvalidFingerprint));
        assert_eq!(prefix_result, Err(IdempotencyError::InvalidFingerprint));
        assert!(parsed.is_ok());
    }

    #[test]
    fn a_request_fingerprint_renders_as_its_text() {
        // Arrange
        let fingerprint =
            RequestFingerprint::new(format!("sha256:{}", "a".repeat(64))).expect("valid");

        // Act
        let displayed = fingerprint.to_string();
        let borrowed: &str = fingerprint.as_ref();

        // Assert
        assert_eq!(displayed, fingerprint.as_str());
        assert_eq!(borrowed, fingerprint.as_str());
    }

    #[test]
    fn every_idempotency_error_renders_a_message() {
        // Arrange
        let errors = [
            IdempotencyError::EmptyKey,
            IdempotencyError::SurroundingWhitespace,
            IdempotencyError::KeyTooLong,
            IdempotencyError::InvalidFingerprint,
        ];

        // Act
        let rendered: Vec<String> = errors.iter().map(ToString::to_string).collect();

        // Assert
        assert!(rendered.iter().all(|message| !message.is_empty()));
    }

    #[test]
    fn a_request_identity_carries_its_optional_definition_hash_and_profile() {
        // Arrange
        let input = json!({"a": 1});
        let profile = ProfileIdentity {
            fingerprint: "sha256:cfg",
            version: 3,
        };

        // Act
        let identity = RequestIdentity::new("target", "scope", &input)
            .with_definition_hash("hash")
            .with_profile(Some(profile));

        // Assert
        assert_eq!(identity.definition_hash, Some("hash"));
        assert_eq!(identity.profile, Some(profile));
    }

    #[test]
    fn invocation_effect_identity_is_retry_stable_and_iteration_scoped() {
        let scope = ProductScope::new("org", "project", "production").expect("scope");
        let execution = ExecutionRef::new("exec-1", "run-1").expect("execution");
        let retry = invocation_effect_key(&scope, &execution, "charge", &[2], "invocation-7")
            .expect("effect key");
        let redelivery = invocation_effect_key(&scope, &execution, "charge", &[2], "invocation-7")
            .expect("redelivery key");
        let next_iteration =
            invocation_effect_key(&scope, &execution, "charge", &[3], "invocation-7")
                .expect("next iteration key");
        let next_run = invocation_effect_key(
            &scope,
            &ExecutionRef::new("exec-1", "run-2").expect("next run"),
            "charge",
            &[2],
            "invocation-7",
        )
        .expect("next run key");

        assert_eq!(retry, redelivery);
        assert_ne!(retry, next_iteration);
        assert_ne!(retry, next_run);
        assert!(retry.starts_with("fx:v1:"));
    }

    #[test]
    fn the_fingerprint_changes_with_the_definition_hash_and_the_profile() {
        // Arrange
        let input = json!({"a": 1});
        let plain = RequestIdentity::new("target", "scope", &input);
        let with_hash = RequestIdentity::new("target", "scope", &input).with_definition_hash("h");
        let with_profile =
            RequestIdentity::new("target", "scope", &input).with_profile(Some(ProfileIdentity {
                fingerprint: "sha256:cfg",
                version: 1,
            }));

        // Act
        let plain_print = RequestFingerprint::for_identity(&plain);
        let hash_print = RequestFingerprint::for_identity(&with_hash);
        let profile_print = RequestFingerprint::for_identity(&with_profile);

        // Assert
        assert_ne!(plain_print, hash_print);
        assert_ne!(plain_print, profile_print);
        assert_ne!(hash_print, profile_print);
    }

    #[test]
    fn the_fingerprint_ignores_the_key_order_of_the_input() {
        // Arrange
        let first = json!({"a": 1, "b": 2});
        let second = json!({"b": 2, "a": 1});

        // Act
        let left = RequestFingerprint::of("target", "scope", &first);
        let right = RequestFingerprint::of("target", "scope", &second);

        // Assert
        assert_eq!(left, right);
        assert!(left.as_str().starts_with("sha256:"));
    }

    #[test]
    fn deriving_an_execution_id_from_a_target_validates_it_first() {
        // Arrange
        let key = IdempotencyKey::new("order-1").expect("valid key");

        // Act
        let derived =
            IdempotencyKey::derive_execution_id_for_target(&target(), &key).expect("derives");
        let rejected = IdempotencyKey::derive_execution_id_for_target(&unavailable(), &key);

        // Assert
        assert!(derived.starts_with("idemp_"));
        assert!(rejected.is_err());
    }

    #[test]
    fn deriving_an_execution_id_in_a_namespace_separates_the_namespaces() {
        // Arrange
        let key = IdempotencyKey::new("order-1").expect("valid key");

        // Act
        let first = IdempotencyKey::derive_execution_id_for_invocation(&target(), "a", &key)
            .expect("derives");
        let second = IdempotencyKey::derive_execution_id_for_invocation(&target(), "b", &key)
            .expect("derives");
        let rejected =
            IdempotencyKey::derive_execution_id_for_invocation(&unavailable(), "a", &key);

        // Assert
        assert_ne!(first, second);
        assert!(rejected.is_err());
    }

    #[test]
    fn the_target_fingerprint_validates_the_target_first() {
        // Arrange
        let input = json!({"a": 1});

        // Act
        let derived = RequestFingerprint::for_target(&target(), &input).expect("derives");
        let rejected = RequestFingerprint::for_target(&unavailable(), &input);

        // Assert
        assert!(derived.as_str().starts_with("sha256:"));
        assert!(rejected.is_err());
    }

    #[test]
    fn validates_keys_and_fingerprints() {
        // Arrange
        let too_long = "x".repeat(IdempotencyKey::MAX_BYTES + 1);

        // Act
        let padded = IdempotencyKey::new(" request");
        let empty = IdempotencyKey::new("");
        let oversized = IdempotencyKey::new(too_long);
        let valid = IdempotencyKey::new("request-1");
        let short_fingerprint = RequestFingerprint::new("sha256:abcd");

        // Assert
        assert_eq!(padded, Err(IdempotencyError::SurroundingWhitespace));
        assert_eq!(empty, Err(IdempotencyError::EmptyKey));
        assert_eq!(oversized, Err(IdempotencyError::KeyTooLong));
        assert!(valid.is_ok());
        assert!(short_fingerprint.is_err());
    }

    #[test]
    fn canonical_fingerprint_ignores_object_order() {
        // Arrange
        let left = RequestFingerprint::of("wf@1", "tenant-a", &json!({"b": 2, "a": 1}));
        let right =

        // Act
            RequestFingerprint::of("wf@1", "tenant-a", &json!({"a": 1, "b": 2}));

        // Assert
        assert_eq!(left, right);
        assert_ne!(
            left,
            RequestFingerprint::of("wf@1", "tenant-a", &json!({"a": 2, "b": 2}))
        );
    }

    #[test]
    fn the_profile_and_the_definition_move_the_fingerprint() {
        // Arrange
        let input = json!({"a": 1});
        let base = RequestIdentity::new("wf@1", "tenant-a", &input);
        let staging = base.with_profile(Some(ProfileIdentity {
            fingerprint: "sha256:staging",
            version: 3,
        }));
        let production = base.with_profile(Some(ProfileIdentity {
            fingerprint: "sha256:production",
            version: 3,
        }));

        assert_ne!(
            RequestFingerprint::for_identity(&staging),
            RequestFingerprint::for_identity(&production)
        );

        // Act

        assert_ne!(
            RequestFingerprint::for_identity(&staging),
            RequestFingerprint::for_identity(&base.with_profile(Some(ProfileIdentity {
                fingerprint: "sha256:staging",
                version: 4,
            })))
        );

        // Assert
        assert_ne!(
            RequestFingerprint::for_identity(&base),
            RequestFingerprint::for_identity(&base.with_definition_hash("abc"))
        );
    }

    #[test]
    fn an_identity_without_profile_matches_the_bare_fingerprint() {
        // Arrange
        let input = json!({"a": 1});

        // Act
        let for_identity =
            RequestFingerprint::for_identity(&RequestIdentity::new("wf@1", "tenant-a", &input));
        let bare = RequestFingerprint::of("wf@1", "tenant-a", &input);

        // Assert
        assert_eq!(for_identity, bare);
    }

    #[test]
    fn execution_identity_has_a_frozen_vector() {
        // Arrange
        let key = IdempotencyKey::new("order-42").expect("key");

        // Act
        let execution_id = IdempotencyKey::derive_execution_id("payments@1.0.0", "tenant-a", &key);

        // Assert
        assert_eq!(
            execution_id,
            "idemp_8a107fadf016b6e9c06fe0b7d3c3dc62729a06c282d023911c50c0e453de5f21"
        );
    }

    #[test]
    fn keyless_identity_is_stable_for_replay_and_key_order() {
        // Arrange
        let first = json!({"a": 1, "b": 2});
        let second = json!({"b": 2, "a": 1});

        // Act
        let first_id = IdempotencyKey::derive_keyless_execution_id(
            "orders@1",
            "tenant",
            &first,
            Some(32),
            None,
        );
        let second_id = IdempotencyKey::derive_keyless_execution_id(
            "orders@1",
            "tenant",
            &second,
            Some(32),
            None,
        );

        // Assert
        assert_eq!(first_id, second_id);
        assert_eq!(
            first_id,
            IdempotencyKey::derive_keyless_execution_id(
                "orders@1",
                "tenant",
                &first,
                Some(32),
                None
            )
        );
    }

    #[test]
    fn keyless_identity_has_distinct_versioned_ids_for_buckets() {
        // Arrange
        let input = json!({"order": 42});

        // Act
        let ids: CollectionsBTreeSet<_> = (0..32)
            .map(|bucket| {
                IdempotencyKey::derive_keyless_execution_id(
                    "orders@1",
                    "tenant",
                    &input,
                    Some(32),
                    Some(bucket),
                )
            })
            .collect();

        // Assert
        assert_eq!(ids.len(), 32);
        assert!(ids.iter().all(|id| id.starts_with("fanout_")));
    }

    #[test]
    fn keyless_bucket_is_bounded_and_distinct_inputs_are_distributed() {
        // Arrange
        let count = 32u16;
        let mut buckets = CollectionsBTreeSet::new();

        // Act
        for value in 0..1000 {
            let input = json!({"value": value});
            let id = IdempotencyKey::derive_keyless_execution_id(
                "orders@1",
                "tenant",
                &input,
                Some(count),
                None,
            );
            let input_hash = RequestFingerprint::of("orders@1", "tenant", &input).to_string();
            let bucket = IdempotencyKey::derive_keyless_bucket("orders@1", &input_hash, count);
            assert!(id.starts_with("fanout_"));
            buckets.insert(bucket);
        }

        // Assert
        assert!(buckets.len() >= 24);
    }
}
