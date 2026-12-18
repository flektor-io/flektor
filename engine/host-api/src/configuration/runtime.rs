use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures::stream::BoxStream;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use std::error::Error as ErrorError;
use std::fmt::Result as FmtResult;
use std::fmt::{Display, Formatter};

use crate::domain::error::CoreError;

pub const RUNTIME_CONFIG_SCHEMA_VERSION: u32 = 1;
pub const DEFAULT_RUNTIME_CONFIG_POLL_INTERVAL_MS: u64 = 30_000;
pub const RUNTIME_CONFIG_FINGERPRINT_ALGORITHM: &str = "sha256";

pub type RuntimeConfigValues = Map<String, Value>;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RuntimeConfigContext {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub environment: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Immutable, schema-versioned runtime configuration with a canonical fingerprint.
///
/// [`RuntimeConfigSnapshot::normalized`] rejects unsupported schemas, blank
/// revisions, and fingerprints that do not match `values`. A missing
/// fingerprint is computed from canonical JSON, and a missing `loaded_at` is
/// populated during normalization.
///
/// # Errors
///
/// Normalization returns [`RuntimeConfigContractError`] for an unsupported
/// schema, an empty revision, or a fingerprint mismatch.
///
/// # Examples
///
/// ```
/// use flektor_contracts::configuration::{
///     RuntimeConfigSnapshot, RuntimeConfigValues,
/// };
/// use serde_json::json;
///
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let values: RuntimeConfigValues = serde_json::from_value(
///     json!({"worker": {"concurrency": 4}}),
/// )?;
/// let snapshot = RuntimeConfigSnapshot::new("revision-7", values).normalized()?;
/// assert_eq!(snapshot.fingerprint, snapshot.compute_fingerprint());
/// # Ok(())
/// # }
/// ```
pub struct RuntimeConfigSnapshot {
    #[serde(default = "default_schema_version")]
    pub schema_version: u32,
    pub revision: String,
    pub values: RuntimeConfigValues,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub fingerprint: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub loaded_at: Option<DateTime<Utc>>,
}

impl RuntimeConfigSnapshot {
    pub fn new(revision: impl Into<String>, values: RuntimeConfigValues) -> Self {
        let mut snapshot = Self {
            schema_version: RUNTIME_CONFIG_SCHEMA_VERSION,
            revision: revision.into(),
            values,
            fingerprint: String::new(),
            loaded_at: None,
        };
        snapshot.fingerprint = snapshot.compute_fingerprint();
        snapshot
    }

    pub fn compute_fingerprint(&self) -> String {
        // Exclude revision and load time: equal normalized values keep the
        // same fingerprint across provider reloads and clock differences.
        let canonical = canonical_json(&Value::Object(self.values.clone()));
        let digest = Sha256::digest(canonical.as_bytes());
        format!(
            "{RUNTIME_CONFIG_FINGERPRINT_ALGORITHM}:{}",
            hex::encode(digest)
        )
    }

    pub fn normalized(mut self) -> Result<Self, RuntimeConfigContractError> {
        if self.schema_version != RUNTIME_CONFIG_SCHEMA_VERSION {
            return Err(RuntimeConfigContractError::UnsupportedSchema {
                found: self.schema_version,
                supported: RUNTIME_CONFIG_SCHEMA_VERSION,
            });
        }
        if self.revision.trim().is_empty() {
            return Err(RuntimeConfigContractError::Invalid(
                "revision must not be empty".into(),
            ));
        }
        if self.fingerprint.is_empty() {
            self.fingerprint = self.compute_fingerprint();
        } else if self.fingerprint != self.compute_fingerprint() {
            return Err(RuntimeConfigContractError::Invalid(
                "fingerprint does not match values".into(),
            ));
        }
        self.loaded_at.get_or_insert_with(Utc::now);
        Ok(self)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RuntimeConfigContractError {
    Invalid(String),
    UnsupportedSchema { found: u32, supported: u32 },
}

impl Display for RuntimeConfigContractError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        match self {
            Self::Invalid(message) => formatter.write_str(message),
            Self::UnsupportedSchema { found, supported } => write!(
                formatter,
                "runtime config schema {found} is newer than supported schema {supported}"
            ),
        }
    }
}

impl ErrorError for RuntimeConfigContractError {}

#[async_trait]
pub trait RuntimeConfigProvider: Send + Sync {
    async fn load(
        &self,
        context: &RuntimeConfigContext,
    ) -> Result<RuntimeConfigSnapshot, CoreError>;

    fn watch(
        &self,
        _context: RuntimeConfigContext,
    ) -> Option<BoxStream<'static, Result<RuntimeConfigSnapshot, CoreError>>> {
        None
    }
}

pub fn canonical_json(value: &Value) -> String {
    match value {
        Value::Null => "null".into(),
        Value::Bool(value) => value.to_string(),
        Value::Number(value) => value.to_string(),
        Value::String(value) => serde_json::to_string(value).unwrap_or_else(|_| "\"\"".into()),
        Value::Array(values) => format!(
            "[{}]",
            values
                .iter()
                .map(canonical_json)
                .collect::<Vec<_>>()
                .join(",")
        ),
        Value::Object(values) => {
            let mut entries = values.iter().collect::<Vec<_>>();
            entries.sort_by(|left, right| left.0.cmp(right.0));
            format!(
                "{{{}}}",
                entries
                    .into_iter()
                    .map(|(key, value)| format!(
                        "{}:{}",
                        serde_json::to_string(key).unwrap_or_else(|_| "\"\"".into()),
                        canonical_json(value)
                    ))
                    .collect::<Vec<_>>()
                    .join(",")
            )
        }
    }
}

fn default_schema_version() -> u32 {
    RUNTIME_CONFIG_SCHEMA_VERSION
}

#[cfg(test)]
mod tests {
    use crate::configuration::runtime::{RUNTIME_CONFIG_SCHEMA_VERSION, RuntimeConfigSnapshot};
    use serde_json::json;

    #[test]
    fn fingerprints_are_stable_across_object_insertion_order() {
        let first = RuntimeConfigSnapshot::new(
            "one",
            serde_json::from_value(json!({"worker": {"concurrency": 2}, "limits": {}}))
                .expect("values"),
        );
        let second = RuntimeConfigSnapshot::new(
            "one",
            serde_json::from_value(json!({"limits": {}, "worker": {"concurrency": 2}}))
                .expect("values"),
        );
        assert_eq!(first.fingerprint, second.fingerprint);
    }

    #[test]
    fn missing_fingerprint_is_computed_and_invalid_one_is_rejected() {
        let values = serde_json::from_value(json!({"worker": {}})).expect("values");
        let mut snapshot = RuntimeConfigSnapshot {
            schema_version: RUNTIME_CONFIG_SCHEMA_VERSION,
            revision: "one".into(),
            values,
            fingerprint: String::new(),
            loaded_at: None,
        };
        snapshot = snapshot.normalized().expect("normalized");
        assert!(snapshot.fingerprint.starts_with("sha256:"));
        snapshot.fingerprint = "sha256:invalid".into();
        assert!(snapshot.normalized().is_err());
    }
}
