use serde::ser::Serializer;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use std::fmt::{Debug, Display, Formatter, Result as FmtResult};
use std::str::from_utf8 as StrFromUtf8;
use std::sync::Arc;
use thiserror::Error;
use zeroize::Zeroize;

use crate::domain::error::CoreError;

pub const REDACTED_PLACEHOLDER: &str = "*****";

pub struct SecretString(Vec<u8>);

impl SecretString {
    pub fn new(value: impl AsRef<str>) -> Self {
        Self(value.as_ref().as_bytes().to_vec())
    }
    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: SecretString preserves UTF-8."
    )]
    pub fn expose(&self) -> &str {
        StrFromUtf8(&self.0).expect("SecretString preserves UTF-8")
    }
    pub fn digest(&self) -> String {
        let encoded = hex::encode(Sha256::digest(&self.0));
        format!("sha256:{}", &encoded[..12])
    }
    pub fn shared(self) -> Arc<Self> {
        Arc::new(self)
    }
}

impl Drop for SecretString {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}
impl Debug for SecretString {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        f.write_str("*****")
    }
}
impl Display for SecretString {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        f.write_str("*****")
    }
}
impl serde::Serialize for SecretString {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(REDACTED_PLACEHOLDER)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SecretLabels {
    pub names: Vec<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum SensitiveValue {
    Public(Value),
    SecretDerived { value: Value, labels: SecretLabels },
}

pub trait PersistenceRedactor {
    fn redact_for_persistence(&self, value: SensitiveValue) -> Value;
}

pub struct SecretScope {
    values: HashMap<String, SecretString>,
    redaction_ids: BTreeMap<String, String>,
}

impl SecretScope {
    pub fn new(values: HashMap<String, SecretString>) -> Self {
        Self {
            values,
            redaction_ids: BTreeMap::new(),
        }
    }
    pub fn with_redaction_id(
        mut self,
        name: impl Into<String>,
        redaction_id: impl Into<String>,
    ) -> Self {
        self.redaction_ids.insert(name.into(), redaction_id.into());
        self
    }
    pub fn redaction_id(&self, name: &str) -> Option<&str> {
        self.redaction_ids.get(name).map(String::as_str)
    }
    fn placeholder(&self, name: &str) -> String {
        self.redaction_ids
            .get(name)
            .map(|id| format!("[redacted:{id}]"))
            .unwrap_or_else(|| REDACTED_PLACEHOLDER.to_string())
    }
    pub fn get(&self, name: &str) -> Option<&SecretString> {
        self.values.get(name)
    }
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }
    pub fn handles(&self) -> impl Iterator<Item = &str> {
        let mut names = self.values.keys().map(String::as_str).collect::<Vec<_>>();
        names.sort_unstable();
        names.into_iter()
    }
    pub fn replace_with_handles(&self, value: &Value) -> Value {
        match value {
            Value::String(text) => {
                let mut replaced = text.clone();
                let mut entries = self.values.iter().collect::<Vec<_>>();
                entries.sort_by(|(ln, left), (rn, right)| {
                    right
                        .expose()
                        .len()
                        .cmp(&left.expose().len())
                        .then_with(|| ln.cmp(rn))
                });
                for (name, secret) in entries {
                    if !secret.expose().is_empty() {
                        replaced = replaced.replace(secret.expose(), &format!("@secret.{name}"));
                    }
                }
                Value::String(replaced)
            }
            Value::Array(items) => Value::Array(
                items
                    .iter()
                    .map(|item| self.replace_with_handles(item))
                    .collect(),
            ),
            Value::Object(object) => Value::Object(
                object
                    .iter()
                    .map(|(key, child)| (key.clone(), self.replace_with_handles(child)))
                    .collect(),
            ),
            other => other.clone(),
        }
    }
    pub fn redact_value(&self, value: &Value) -> Value {
        match value {
            Value::String(text) => {
                let mut redacted = text.clone();
                let mut entries = self.values.iter().collect::<Vec<_>>();
                entries.sort_by(|(ln, left), (rn, right)| {
                    right
                        .expose()
                        .len()
                        .cmp(&left.expose().len())
                        .then_with(|| ln.cmp(rn))
                });
                for (name, secret) in entries {
                    if !secret.expose().is_empty() {
                        redacted = redacted.replace(secret.expose(), &self.placeholder(name));
                    }
                }
                Value::String(redacted)
            }
            Value::Array(items) => {
                Value::Array(items.iter().map(|item| self.redact_value(item)).collect())
            }
            Value::Object(object) => Value::Object(
                object
                    .iter()
                    .map(|(key, child)| (key.clone(), self.redact_value(child)))
                    .collect::<Map<_, _>>(),
            ),
            other => other.clone(),
        }
    }
    pub fn redact_text(&self, text: &str) -> String {
        self.redact_value(&Value::String(text.into()))
            .as_str()
            .unwrap_or(REDACTED_PLACEHOLDER)
            .to_string()
    }
}

impl Debug for SecretScope {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter
            .debug_struct("SecretScope")
            .field("entries", &self.values.len())
            .finish()
    }
}

impl PersistenceRedactor for SecretScope {
    fn redact_for_persistence(&self, value: SensitiveValue) -> Value {
        match value {
            SensitiveValue::Public(value) => self.redact_value(&value),
            SensitiveValue::SecretDerived { value, labels } => {
                let redacted = self.redact_value(&value);
                if labels.names.is_empty() || redacted != value {
                    return redacted;
                }
                Value::String(
                    labels
                        .names
                        .iter()
                        .map(|name| self.placeholder(name))
                        .collect::<Vec<_>>()
                        .join(" "),
                )
            }
        }
    }
}

#[derive(Clone, Copy)]
pub enum SecretMode<'a> {
    Deny,
    Redact,
    Expose(&'a SecretScope),
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum SecretError {
    #[error("secret '<redacted>' was not found")]
    NotFound(String),
    #[error("secret provider failed: <redacted>")]
    Provider(String),
    #[error("secret reference or provider configuration is invalid: <redacted>")]
    InvalidFormat(String),
    #[error("secret access is not allowed in this context")]
    Denied,
    #[error("secret '<redacted>' version {version} is revoked")]
    Revoked { secret: String, version: String },
    #[error("secret provider is unavailable: <redacted>")]
    Unavailable(String),
    #[error("secret resolution exceeds the {limit} limit: {measured} > {max}")]
    LimitExceeded {
        limit: String,
        measured: usize,
        max: usize,
    },
}

impl From<SecretError> for CoreError {
    fn from(error: SecretError) -> Self {
        match error {
            SecretError::NotFound(secret) => Self::SecretReferenceNotFound { secret },
            SecretError::Revoked { secret, version } => {
                Self::SecretVersionRevoked { secret, version }
            }
            SecretError::Unavailable(reason) | SecretError::Provider(reason) => {
                Self::SecretProviderUnavailable { reason }
            }
            SecretError::InvalidFormat(reason) => Self::PolicyRejected { reason },
            SecretError::LimitExceeded {
                limit,
                measured,
                max,
            } => Self::SecretResolutionLimitExceeded {
                limit,
                measured,
                max,
            },
            SecretError::Denied => Self::PolicyRejected {
                reason: error.to_string(),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::runtime::{
        Arc, CoreError, HashMap, PersistenceRedactor, REDACTED_PLACEHOLDER, SecretError,
        SecretLabels, SecretMode, SecretScope, SecretString, SensitiveValue,
    };
    use serde_json::json;

    fn scope() -> SecretScope {
        SecretScope::new(HashMap::from([
            ("token".to_string(), SecretString::new("abc123")),
            ("short".to_string(), SecretString::new("ab")),
        ]))
    }

    #[test]
    fn secrets_of_equal_length_are_ordered_by_name() {
        // Arrange
        let scope = SecretScope::new(HashMap::from([
            ("beta".to_string(), SecretString::new("xxx")),
            ("alpha".to_string(), SecretString::new("yyy")),
        ]));
        let value = json!("xxx and yyy");

        // Act
        let replaced = scope.replace_with_handles(&value);
        let redacted = scope.redact_value(&value);

        // Assert
        assert_eq!(replaced, json!("@secret.beta and @secret.alpha"));
        assert!(redacted.as_str().is_some_and(|text| !text.contains("xxx")));
    }

    #[test]
    fn a_secret_string_exposes_its_value_but_never_renders_it() {
        // Arrange
        let secret = SecretString::new("hunter2");

        // Act
        let exposed = secret.expose().to_string();
        let debug = format!("{secret:?}");
        let display = secret.to_string();
        let encoded = serde_json::to_value(&secret).expect("serialize");

        // Assert
        assert_eq!(exposed, "hunter2");
        assert_eq!(debug, REDACTED_PLACEHOLDER);
        assert_eq!(display, REDACTED_PLACEHOLDER);
        assert_eq!(encoded, json!(REDACTED_PLACEHOLDER));
    }

    #[test]
    fn the_secret_digest_is_stable_short_and_prefixed() {
        // Arrange
        let secret = SecretString::new("hunter2");
        let same = SecretString::new("hunter2");
        let other = SecretString::new("hunter3");

        // Act
        let digest = secret.digest();

        // Assert
        assert_eq!(digest, same.digest());
        assert_ne!(digest, other.digest());
        assert_eq!(digest.len(), "sha256:".len() + 12);
    }

    #[test]
    fn a_secret_can_be_shared_behind_an_arc() {
        // Arrange
        let secret = SecretString::new("hunter2");

        // Act
        let shared = secret.shared();

        // Assert
        assert_eq!(shared.expose(), "hunter2");
        assert_eq!(Arc::strong_count(&shared), 1);
    }

    #[test]
    fn the_scope_reports_its_handles_in_sorted_order() {
        // Arrange
        let scope = scope();

        // Act
        let handles: Vec<&str> = scope.handles().collect();

        // Assert
        assert_eq!(handles, vec!["short", "token"]);
        assert!(!scope.is_empty());
        assert!(SecretScope::new(HashMap::new()).is_empty());
    }

    #[test]
    fn the_scope_looks_up_a_secret_by_name() {
        // Arrange
        let scope = scope();

        // Act
        let found = scope.get("token").map(|secret| secret.expose().to_string());
        let missing = scope.get("nope").is_none();

        // Assert
        assert_eq!(found.as_deref(), Some("abc123"));
        assert!(missing);
    }

    #[test]
    fn a_redaction_id_replaces_the_default_placeholder() {
        // Arrange
        let scope = scope().with_redaction_id("token", "rid-1");

        // Act
        let declared = scope.redaction_id("token").map(str::to_owned);
        let missing = scope.redaction_id("short");
        let redacted = scope.redact_text("value abc123 end");

        // Assert
        assert_eq!(declared.as_deref(), Some("rid-1"));
        assert!(missing.is_none());
        assert_eq!(redacted, "value [redacted:rid-1] end");
    }

    #[test]
    fn redaction_replaces_the_longest_secret_first() {
        // Arrange
        let scope = SecretScope::new(HashMap::from([
            ("long".to_string(), SecretString::new("abcdef")),
            ("short".to_string(), SecretString::new("abc")),
        ]));

        // Act
        let redacted = scope.redact_text("abcdef");

        // Assert
        assert_eq!(redacted, REDACTED_PLACEHOLDER);
    }

    #[test]
    fn redaction_walks_arrays_objects_and_leaves_other_scalars_alone() {
        // Arrange
        let scope = scope();
        let value = json!({
            "text": "abc123",
            "list": ["abc123", 4],
            "number": 7,
            "flag": true,
            "null": null
        });

        // Act
        let redacted = scope.redact_value(&value);

        // Assert
        assert_eq!(redacted["text"], json!(REDACTED_PLACEHOLDER));
        assert_eq!(redacted["list"][0], json!(REDACTED_PLACEHOLDER));
        assert_eq!(redacted["list"][1], json!(4));
        assert_eq!(redacted["number"], json!(7));
        assert_eq!(redacted["flag"], json!(true));
        assert_eq!(redacted["null"], json!(null));
    }

    #[test]
    fn an_empty_secret_never_replaces_anything() {
        // Arrange
        let scope = SecretScope::new(HashMap::from([(
            "empty".to_string(),
            SecretString::new(""),
        )]));

        // Act
        let redacted = scope.redact_text("untouched");

        // Assert
        assert_eq!(redacted, "untouched");
    }

    #[test]
    fn replace_with_handles_rewrites_secrets_as_references() {
        // Arrange
        let scope = scope();
        let value = json!({"header": "Bearer abc123", "list": ["ab"], "n": 1});

        // Act
        let replaced = scope.replace_with_handles(&value);

        // Assert
        assert_eq!(replaced["header"], json!("Bearer @secret.token"));
        assert_eq!(replaced["list"][0], json!("@secret.short"));
        assert_eq!(replaced["n"], json!(1));
    }

    #[test]
    fn replace_with_handles_skips_empty_secrets() {
        // Arrange
        let scope = SecretScope::new(HashMap::from([(
            "empty".to_string(),
            SecretString::new(""),
        )]));

        // Act
        let replaced = scope.replace_with_handles(&json!("untouched"));

        // Assert
        assert_eq!(replaced, json!("untouched"));
    }

    #[test]
    fn a_public_value_is_redacted_by_content() {
        // Arrange
        let scope = scope();

        // Act
        let redacted = scope.redact_for_persistence(SensitiveValue::Public(json!("abc123")));

        // Assert
        assert_eq!(redacted, json!(REDACTED_PLACEHOLDER));
    }

    #[test]
    fn a_secret_derived_value_falls_back_to_its_labels_when_nothing_matched() {
        // Arrange
        let scope = scope().with_redaction_id("token", "rid-1");

        // Act
        let redacted = scope.redact_for_persistence(SensitiveValue::SecretDerived {
            value: json!("derived"),
            labels: SecretLabels {
                names: vec!["token".into(), "short".into()],
            },
        });

        // Assert
        assert_eq!(redacted, json!("[redacted:rid-1] *****"));
    }

    #[test]
    fn a_secret_derived_value_without_labels_keeps_its_redacted_content() {
        // Arrange
        let scope = scope();

        // Act
        let unlabelled = scope.redact_for_persistence(SensitiveValue::SecretDerived {
            value: json!("plain"),
            labels: SecretLabels::default(),
        });
        let matched = scope.redact_for_persistence(SensitiveValue::SecretDerived {
            value: json!("abc123"),
            labels: SecretLabels {
                names: vec!["token".into()],
            },
        });

        // Assert
        assert_eq!(unlabelled, json!("plain"));
        assert_eq!(matched, json!(REDACTED_PLACEHOLDER));
    }

    #[test]
    fn redact_text_falls_back_to_the_placeholder_for_a_non_string_result() {
        // Arrange
        let scope = SecretScope::new(HashMap::new());

        // Act
        let redacted = scope.redact_text("plain");

        // Assert
        assert_eq!(redacted, "plain");
    }

    #[test]
    fn the_scope_debug_form_reports_only_how_many_entries_it_holds() {
        // Arrange
        let scope = scope();

        // Act
        let rendered = format!("{scope:?}");

        // Assert
        assert!(rendered.contains("SecretScope"));
        assert!(rendered.contains("entries: 2"));
        assert!(!rendered.contains("abc123"));
    }

    #[test]
    fn every_secret_error_maps_to_its_core_error() {
        // Arrange
        let errors = [
            SecretError::NotFound("token".into()),
            SecretError::Revoked {
                secret: "token".into(),
                version: "2".into(),
            },
            SecretError::Unavailable("down".into()),
            SecretError::Provider("boom".into()),
            SecretError::InvalidFormat("invalid reference".into()),
            SecretError::LimitExceeded {
                limit: "bytes".into(),
                measured: 2,
                max: 1,
            },
            SecretError::Denied,
        ];

        // Act
        let mapped: Vec<CoreError> = errors.iter().cloned().map(CoreError::from).collect();

        // Assert
        assert!(matches!(
            mapped[0],
            CoreError::SecretReferenceNotFound { .. }
        ));
        assert!(matches!(mapped[1], CoreError::SecretVersionRevoked { .. }));
        assert!(matches!(
            mapped[2],
            CoreError::SecretProviderUnavailable { .. }
        ));
        assert!(matches!(
            mapped[3],
            CoreError::SecretProviderUnavailable { .. }
        ));
        assert!(matches!(mapped[4], CoreError::PolicyRejected { .. }));
        assert!(matches!(
            mapped[5],
            CoreError::SecretResolutionLimitExceeded { .. }
        ));
        assert!(matches!(mapped[6], CoreError::PolicyRejected { .. }));
    }

    #[test]
    fn every_secret_error_renders_a_message() {
        // Arrange
        let errors = [
            SecretError::NotFound("token".into()),
            SecretError::Provider("boom".into()),
            SecretError::InvalidFormat("invalid reference".into()),
            SecretError::Denied,
            SecretError::Revoked {
                secret: "token".into(),
                version: "2".into(),
            },
            SecretError::Unavailable("down".into()),
            SecretError::LimitExceeded {
                limit: "bytes".into(),
                measured: 2,
                max: 1,
            },
        ];

        // Act
        let messages: Vec<String> = errors.iter().map(ToString::to_string).collect();

        // Assert
        assert!(messages.iter().all(|message| !message.is_empty()));
        assert!(messages[0].contains("<redacted>"));
        assert!(!messages[0].contains("token"));
    }

    #[test]
    fn the_secret_mode_variants_can_be_copied_and_matched() {
        // Arrange
        let scope = scope();
        let modes = [
            SecretMode::Deny,
            SecretMode::Redact,
            SecretMode::Expose(&scope),
        ];

        // Act
        let exposed = modes
            .iter()
            .filter(|mode| matches!(mode, SecretMode::Expose(_)))
            .count();

        // Assert
        assert_eq!(exposed, 1);
        assert!(matches!(modes[0], SecretMode::Deny));
        assert!(matches!(modes[1], SecretMode::Redact));
    }

    #[test]
    fn secret_labels_compare_and_clone_by_value() {
        // Arrange
        let labels = SecretLabels {
            names: vec!["token".into()],
        };

        // Act
        let cloned = labels.clone();

        // Assert
        assert_eq!(cloned, labels);
        assert_ne!(labels, SecretLabels::default());
        assert!(format!("{labels:?}").contains("token"));
    }

    #[test]
    fn a_sensitive_value_compares_and_clones_by_value() {
        // Arrange
        let value = SensitiveValue::SecretDerived {
            value: json!("v"),
            labels: SecretLabels::default(),
        };

        // Act
        let cloned = value.clone();

        // Assert
        assert_eq!(cloned, value);
        assert_ne!(value, SensitiveValue::Public(json!("v")));
    }
}
