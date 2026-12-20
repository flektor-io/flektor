use chrono::{DateTime, SecondsFormat, Utc};
use serde::de::Error as DeError;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::error::Error as ErrorError;
use std::fmt::{Display, Formatter, Result as FmtResult};

use crate::domain::utils::{
    CanonicalJson, CanonicalJsonError, FINGERPRINT_PREFIX, MAX_SAFE_INTEGER,
};

/// Current schema version for resolved feature-decision snapshots.
pub const FEATURE_DECISION_SCHEMA_VERSION: u16 = 1;
/// Capability identifier used to negotiate deterministic feature decisions.
pub const FEATURE_DECISION_CAPABILITY: &str = "deterministic-feature-decisions-v1";
/// Current schema version for feature-decision catalogs.
pub const FEATURE_DECISION_CATALOG_SCHEMA_VERSION: u16 = 1;
/// Maximum number of resolved decisions in one snapshot.
pub const FEATURE_DECISION_MAX_COUNT: usize = 64;
/// Maximum UTF-8 byte length of a feature-decision key.
pub const FEATURE_DECISION_MAX_KEY_BYTES: usize = 128;
/// Maximum UTF-8 byte length of a decision variant name.
pub const FEATURE_DECISION_MAX_VARIANT_BYTES: usize = 128;
/// Maximum UTF-8 byte length of a decision reason.
pub const FEATURE_DECISION_MAX_REASON_BYTES: usize = 256;
/// Maximum UTF-8 byte length of a decision provider name.
pub const FEATURE_DECISION_MAX_PROVIDER_BYTES: usize = 64;
/// Maximum UTF-8 byte length of a source revision identifier.
pub const FEATURE_DECISION_MAX_SOURCE_REVISION_BYTES: usize = 128;
/// Maximum canonical byte size of one object-valued decision.
pub const FEATURE_DECISION_MAX_OBJECT_BYTES: usize = 16 * 1024;
/// Maximum nesting depth of an object-valued decision.
pub const FEATURE_DECISION_MAX_DEPTH: usize = 8;
/// Maximum number of values in a decision object or array.
pub const FEATURE_DECISION_MAX_ITEMS: usize = 256;
/// Maximum canonical byte size of an encoded feature-decision snapshot.
pub const FEATURE_DECISION_MAX_SNAPSHOT_BYTES: usize = 64 * 1024;
/// Largest integer value supported by the canonical JSON profile.
pub const FEATURE_DECISION_MAX_SAFE_INTEGER: u64 = MAX_SAFE_INTEGER;
/// Stable fingerprint for an empty feature-decision context.
pub const FEATURE_DECISION_EMPTY_CONTEXT_FINGERPRINT: &str =
    "sha256:44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a";
const FEATURE_DECISION_EMPTY_SNAPSHOT_FINGERPRINT: &str =
    "sha256:524b084ddd237c33b2b5a303e240bc7bba3ec87edda842d3010935c7be5cd94a";
/// Digest of the built-in feature-decision catalog contract.
pub const FEATURE_DECISION_CATALOG_DIGEST: &str =
    "sha256:ad689c6b4befef9f813477235c622932bb2455720dad9542d311a66dded98055";

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
/// JSON value type allowed for one resolved feature decision.
pub enum FeatureDecisionType {
    /// A JSON boolean.
    Boolean,
    /// A JSON string.
    String,
    /// An integral JSON number.
    Integer,
    /// A finite JSON number.
    Number,
    /// A bounded JSON object.
    Object,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// One resolved value and its optional provider decision metadata.
#[allow(missing_docs)]
pub struct ResolvedFeatureDecision {
    pub key: String,
    #[serde(rename = "type")]
    pub value_type: FeatureDecisionType,
    pub value: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub variant: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_revision: Option<String>,
}

/// Canonical, replayable set of feature decisions for one execution context.
///
/// Decisions are ordered by UTF-8 key order and covered by both a context
/// fingerprint and a snapshot fingerprint. The limits in this module prevent
/// feature-resolution data from becoming an unbounded durable payload.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[allow(missing_docs)]
pub struct FeatureDecisionSnapshot {
    pub schema_version: u16,
    pub context_fingerprint: String,
    pub resolved_at: DateTime<Utc>,
    pub decisions: Vec<ResolvedFeatureDecision>,
    pub fingerprint: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
/// Invalid, incompatible, or conflicting feature-decision data.
#[allow(missing_docs)]
pub enum FeatureDecisionError {
    Invalid(String),
    Incompatible(String),
    Conflict,
}

impl Display for FeatureDecisionError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        match self {
            Self::Invalid(_reason) => {
                formatter.write_str("invalid feature decision snapshot: <redacted>")
            }
            Self::Incompatible(_reason) => {
                formatter.write_str("incompatible feature decision snapshot: <redacted>")
            }
            Self::Conflict => {
                formatter.write_str("feature decision snapshot conflicts with the existing request")
            }
        }
    }
}

impl ErrorError for FeatureDecisionError {}

impl From<CanonicalJsonError> for FeatureDecisionError {
    fn from(error: CanonicalJsonError) -> Self {
        Self::Invalid(error.to_string())
    }
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(transparent)]
/// Validated digest identifying a feature-decision catalog.
pub struct FeatureDecisionCatalogDigest(String);

impl FeatureDecisionCatalogDigest {
    /// Returns the built-in feature-decision catalog digest.
    pub fn current() -> Self {
        Self(FEATURE_DECISION_CATALOG_DIGEST.into())
    }

    /// Parses and validates a catalog digest string.
    pub fn parse(value: impl Into<String>) -> Result<Self, FeatureDecisionError> {
        let value = value.into();
        validate_digest(&value, "feature decision catalog digest")?;
        Ok(Self(value))
    }

    /// Returns the digest string in its stable wire form.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Default for FeatureDecisionCatalogDigest {
    fn default() -> Self {
        Self::current()
    }
}

impl Display for FeatureDecisionCatalogDigest {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter.write_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for FeatureDecisionCatalogDigest {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        Self::parse(value).map_err(DeError::custom)
    }
}

impl Default for FeatureDecisionSnapshot {
    fn default() -> Self {
        Self::empty()
    }
}

impl<'de> Deserialize<'de> for FeatureDecisionSnapshot {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase", deny_unknown_fields)]
        struct SnapshotFields {
            schema_version: u16,
            context_fingerprint: String,
            resolved_at: String,
            decisions: Vec<ResolvedFeatureDecision>,
            fingerprint: String,
        }
        let fields = SnapshotFields::deserialize(deserializer)?;
        let resolved_at = DateTime::parse_from_rfc3339(&fields.resolved_at)
            .map_err(DeError::custom)?
            .with_timezone(&Utc);
        if resolved_at.to_rfc3339_opts(SecondsFormat::AutoSi, true) != fields.resolved_at {
            return Err(DeError::custom(
                "resolvedAt is not in canonical UTC RFC3339 form",
            ));
        }
        Self::from_fields(
            fields.schema_version,
            fields.context_fingerprint,
            resolved_at,
            fields.decisions,
            fields.fingerprint,
        )
        .map_err(DeError::custom)
    }
}

impl FeatureDecisionSnapshot {
    /// Computes the canonical fingerprint for a decision-resolution context.
    pub fn context_fingerprint(context: &Value) -> Result<String, FeatureDecisionError> {
        let bytes = canonical_bytes(context)?;
        Ok(format!(
            "{FINGERPRINT_PREFIX}{}",
            hex::encode(Sha256::digest(bytes))
        ))
    }

    /// Creates the canonical empty snapshot.
    pub fn empty() -> Self {
        Self {
            schema_version: FEATURE_DECISION_SCHEMA_VERSION,
            context_fingerprint: FEATURE_DECISION_EMPTY_CONTEXT_FINGERPRINT.into(),
            resolved_at: DateTime::<Utc>::UNIX_EPOCH,
            decisions: Vec::new(),
            fingerprint: FEATURE_DECISION_EMPTY_SNAPSHOT_FINGERPRINT.into(),
        }
    }

    /// Creates a snapshot from a context fingerprint and resolved decisions.
    pub fn new(
        context_fingerprint: impl Into<String>,
        resolved_at: DateTime<Utc>,
        mut decisions: Vec<ResolvedFeatureDecision>,
    ) -> Result<Self, FeatureDecisionError> {
        // UTF-8 key ordering is part of the snapshot fingerprint. Normalize
        // before computing the digest so provider iteration order cannot alter
        // replay behavior.
        decisions.sort_by(|left, right| left.key.as_bytes().cmp(right.key.as_bytes()));
        Self::from_fields(
            FEATURE_DECISION_SCHEMA_VERSION,
            context_fingerprint.into(),
            resolved_at,
            decisions,
            String::new(),
        )
    }

    /// Normalizes values and key order, validates limits, and verifies or fills the fingerprint.
    pub fn normalized(mut self) -> Result<Self, FeatureDecisionError> {
        for decision in &mut self.decisions {
            normalize_json_numbers(&mut decision.value);
        }
        self.decisions
            .sort_by(|left, right| left.key.as_bytes().cmp(right.key.as_bytes()));
        self.validate_fields()?;
        if self.fingerprint.is_empty() {
            self.fingerprint = self.compute_fingerprint()?;
        } else if self.fingerprint != self.compute_fingerprint()? {
            return Err(FeatureDecisionError::Invalid(
                "fingerprint does not match the canonical snapshot".into(),
            ));
        }
        self.validate_encoded_size()?;
        Ok(self)
    }

    /// Validates canonical ordering, value types, limits, and the snapshot fingerprint.
    ///
    /// # Errors
    ///
    /// Returns [`FeatureDecisionError`] if a decision is malformed, exceeds a
    /// limit, is not in canonical order, or does not match the stored digest.
    ///
    /// # Panics
    ///
    /// This method does not panic for deserialized decision values.
    pub fn validate(&self) -> Result<(), FeatureDecisionError> {
        let normalized = self.clone().normalized()?;
        if normalized != *self {
            return Err(FeatureDecisionError::Invalid(
                "decisions are not in canonical UTF-8 order".into(),
            ));
        }
        Ok(())
    }

    /// Serializes this validated snapshot as canonical JSON bytes.
    pub fn canonical_bytes(&self) -> Result<Vec<u8>, FeatureDecisionError> {
        self.validate()?;
        let bytes = CanonicalJson::serialize(self)?;
        if bytes.len() > FEATURE_DECISION_MAX_SNAPSHOT_BYTES {
            return Err(FeatureDecisionError::Invalid(
                "canonical snapshot exceeds the byte limit".into(),
            ));
        }
        Ok(bytes)
    }

    /// Returns the canonical bytes covered by the snapshot fingerprint.
    pub fn fingerprint_bytes(&self) -> Result<Vec<u8>, FeatureDecisionError> {
        self.validate()?;
        self.fingerprint_input_bytes()
    }

    /// Computes the domain-separated fingerprint for the snapshot's canonical contents.
    pub fn compute_fingerprint(&self) -> Result<String, FeatureDecisionError> {
        let bytes = self.fingerprint_input_bytes()?;
        Ok(format!(
            "{FINGERPRINT_PREFIX}{}",
            hex::encode(Sha256::digest(bytes))
        ))
    }

    /// Finds a resolved decision by its stable key.
    pub fn decision(&self, key: &str) -> Option<&ResolvedFeatureDecision> {
        self.decisions
            .binary_search_by(|decision| decision.key.as_bytes().cmp(key.as_bytes()))
            .ok()
            .map(|index| &self.decisions[index])
    }

    /// Looks up a decision after checking its declared value type.
    pub fn lookup(
        &self,
        key: &str,
        expected: FeatureDecisionType,
    ) -> Result<Option<&Value>, FeatureDecisionError> {
        let Some(decision) = self.decision(key) else {
            return Ok(None);
        };
        if decision.value_type != expected {
            return Err(FeatureDecisionError::Incompatible(
                "decision type is not supported by the requested lookup".into(),
            ));
        }
        Ok(Some(&decision.value))
    }

    /// Looks up a boolean decision by key.
    pub fn bool(&self, key: &str) -> Result<Option<bool>, FeatureDecisionError> {
        Ok(self
            .lookup(key, FeatureDecisionType::Boolean)?
            .and_then(Value::as_bool))
    }

    /// Looks up a string decision by key.
    pub fn string(&self, key: &str) -> Result<Option<&str>, FeatureDecisionError> {
        Ok(self
            .lookup(key, FeatureDecisionType::String)?
            .and_then(Value::as_str))
    }

    /// Looks up an integer decision by key.
    pub fn integer(&self, key: &str) -> Result<Option<i64>, FeatureDecisionError> {
        Ok(self
            .lookup(key, FeatureDecisionType::Integer)?
            .and_then(Value::as_i64))
    }

    /// Looks up a numeric decision by key.
    pub fn number(&self, key: &str) -> Result<Option<f64>, FeatureDecisionError> {
        Ok(self
            .lookup(key, FeatureDecisionType::Number)?
            .and_then(Value::as_f64))
    }

    /// Looks up an object-valued decision by key.
    pub fn object(&self, key: &str) -> Result<Option<&Map<String, Value>>, FeatureDecisionError> {
        Ok(self
            .lookup(key, FeatureDecisionType::Object)?
            .and_then(Value::as_object))
    }

    fn from_fields(
        schema_version: u16,
        context_fingerprint: String,
        resolved_at: DateTime<Utc>,
        decisions: Vec<ResolvedFeatureDecision>,
        fingerprint: String,
    ) -> Result<Self, FeatureDecisionError> {
        let mut snapshot = Self {
            schema_version,
            context_fingerprint,
            resolved_at,
            decisions,
            fingerprint,
        };
        for decision in &mut snapshot.decisions {
            normalize_json_numbers(&mut decision.value);
        }
        snapshot.validate_fields()?;
        if snapshot.fingerprint.is_empty() {
            snapshot.fingerprint = snapshot.compute_fingerprint()?;
        } else if snapshot.fingerprint != snapshot.compute_fingerprint()? {
            return Err(FeatureDecisionError::Invalid(
                "fingerprint does not match the canonical snapshot".into(),
            ));
        }
        snapshot.validate_encoded_size()?;
        Ok(snapshot)
    }

    fn validate_fields(&self) -> Result<(), FeatureDecisionError> {
        if self.schema_version != FEATURE_DECISION_SCHEMA_VERSION {
            return Err(FeatureDecisionError::Invalid(
                "unsupported snapshot schema version".into(),
            ));
        }
        validate_digest(&self.context_fingerprint, "context fingerprint")?;
        if self.decisions.len() > FEATURE_DECISION_MAX_COUNT {
            return Err(FeatureDecisionError::Invalid(
                "snapshot contains too many decisions".into(),
            ));
        }
        for pair in self.decisions.windows(2) {
            match pair[0].key.as_bytes().cmp(pair[1].key.as_bytes()) {
                Ordering::Equal => {
                    return Err(FeatureDecisionError::Invalid(
                        "snapshot contains duplicate decision keys".into(),
                    ));
                }
                Ordering::Greater => {
                    return Err(FeatureDecisionError::Invalid(
                        "decisions are not in canonical UTF-8 order".into(),
                    ));
                }
                Ordering::Less => {}
            }
        }
        for decision in &self.decisions {
            validate_key(&decision.key)?;
            validate_value(decision.value_type, &decision.value)?;
            validate_optional_string(
                decision.variant.as_deref(),
                FEATURE_DECISION_MAX_VARIANT_BYTES,
                "variant",
            )?;
            validate_optional_string(
                decision.reason.as_deref(),
                FEATURE_DECISION_MAX_REASON_BYTES,
                "reason",
            )?;
            validate_optional_string(
                decision.provider.as_deref(),
                FEATURE_DECISION_MAX_PROVIDER_BYTES,
                "provider",
            )?;
            validate_optional_string(
                decision.source_revision.as_deref(),
                FEATURE_DECISION_MAX_SOURCE_REVISION_BYTES,
                "source revision",
            )?;
        }
        Ok(())
    }

    fn validate_encoded_size(&self) -> Result<(), FeatureDecisionError> {
        let bytes = CanonicalJson::serialize(self)?;
        if bytes.len() > FEATURE_DECISION_MAX_SNAPSHOT_BYTES {
            return Err(FeatureDecisionError::Invalid(
                "canonical snapshot exceeds the byte limit".into(),
            ));
        }
        Ok(())
    }

    fn fingerprint_input_bytes(&self) -> Result<Vec<u8>, FeatureDecisionError> {
        let value = json!({
            "schemaVersion": self.schema_version,
            "contextFingerprint": self.context_fingerprint,
            "resolvedAt": self.resolved_at.to_rfc3339_opts(SecondsFormat::AutoSi, true),
            "decisions": self.decisions,
        });
        CanonicalJson::to_vec(&value).map_err(FeatureDecisionError::from)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
/// Negotiated set of feature-decision keys and their required value types.
pub struct SemanticDecisionCatalog {
    entries: BTreeMap<String, FeatureDecisionType>,
}

impl Default for SemanticDecisionCatalog {
    fn default() -> Self {
        Self::empty()
    }
}

impl SemanticDecisionCatalog {
    /// Creates an empty semantic decision catalog.
    pub fn empty() -> Self {
        Self {
            entries: BTreeMap::new(),
        }
    }

    /// Creates a catalog from unique keys and their required value types.
    pub fn new(
        entries: impl IntoIterator<Item = (String, FeatureDecisionType)>,
    ) -> Result<Self, FeatureDecisionError> {
        let mut catalog = BTreeMap::new();
        for (key, value_type) in entries {
            validate_key(&key)?;
            if catalog.insert(key, value_type).is_some() {
                return Err(FeatureDecisionError::Invalid(
                    "catalog contains duplicate decision keys".into(),
                ));
            }
        }
        Ok(Self { entries: catalog })
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: catalog serializes."
    )]
    /// Returns the canonical digest of this catalog.
    pub fn digest(&self) -> String {
        let decisions = self
            .entries
            .iter()
            .map(|(key, value_type)| json!({"key": key, "type": value_type}))
            .collect::<Vec<_>>();
        let value = json!({
            "schemaVersion": FEATURE_DECISION_CATALOG_SCHEMA_VERSION,
            "decisions": decisions,
        });
        format!(
            "sha256:{}",
            hex::encode(Sha256::digest(
                canonical_bytes(&value).expect("catalog serializes")
            ))
        )
    }

    /// Borrows the catalog entries in key order.
    pub fn entries(&self) -> &BTreeMap<String, FeatureDecisionType> {
        &self.entries
    }

    /// Returns the capability identifier used for catalog negotiation.
    pub fn capability(&self) -> &'static str {
        FEATURE_DECISION_CAPABILITY
    }

    /// Verifies the negotiated digest and checks a snapshot against this catalog.
    pub fn validate_negotiated(
        &self,
        digest: &FeatureDecisionCatalogDigest,
        snapshot: &FeatureDecisionSnapshot,
    ) -> Result<(), FeatureDecisionError> {
        if digest.as_str() != self.digest() {
            return Err(FeatureDecisionError::Incompatible(
                "catalog digest does not match the negotiated catalog".into(),
            ));
        }
        self.validate(snapshot)
    }

    /// Validates each decision key and value type against the catalog.
    pub fn validate(&self, snapshot: &FeatureDecisionSnapshot) -> Result<(), FeatureDecisionError> {
        snapshot.validate()?;
        for decision in &snapshot.decisions {
            match self.entries.get(&decision.key) {
                Some(value_type) if *value_type == decision.value_type => {}
                _ => {
                    return Err(FeatureDecisionError::Incompatible(
                        "snapshot contains a key or type outside the negotiated catalog".into(),
                    ));
                }
            }
        }
        Ok(())
    }
}

fn validate_key(key: &str) -> Result<(), FeatureDecisionError> {
    let bytes = key.as_bytes();
    if bytes.is_empty() || bytes.len() > FEATURE_DECISION_MAX_KEY_BYTES {
        return Err(FeatureDecisionError::Invalid(
            "decision key length is outside the supported limit".into(),
        ));
    }
    if !bytes[0].is_ascii_lowercase() {
        return Err(FeatureDecisionError::Invalid(
            "decision key does not use the supported form".into(),
        ));
    }
    let mut separator = false;
    for byte in bytes.iter().copied().skip(1) {
        if byte.is_ascii_lowercase() || byte.is_ascii_digit() {
            separator = false;
        } else if matches!(byte, b'.' | b'_' | b'-') && !separator {
            separator = true;
        } else {
            return Err(FeatureDecisionError::Invalid(
                "decision key does not use the supported form".into(),
            ));
        }
    }
    if separator {
        return Err(FeatureDecisionError::Invalid(
            "decision key does not use the supported form".into(),
        ));
    }
    Ok(())
}

fn validate_optional_string(
    value: Option<&str>,
    maximum: usize,
    field: &str,
) -> Result<(), FeatureDecisionError> {
    if value.is_some_and(|value| value.len() > maximum) {
        return Err(FeatureDecisionError::Invalid(format!(
            "{field} exceeds the supported byte limit"
        )));
    }
    Ok(())
}

fn validate_value(
    value_type: FeatureDecisionType,
    value: &Value,
) -> Result<(), FeatureDecisionError> {
    let valid = match value_type {
        FeatureDecisionType::Boolean => value.is_boolean(),
        FeatureDecisionType::String => value.is_string(),
        FeatureDecisionType::Integer => {
            value.as_i64().is_some_and(|number| {
                number <= FEATURE_DECISION_MAX_SAFE_INTEGER as i64
                    && number >= -(FEATURE_DECISION_MAX_SAFE_INTEGER as i64)
            }) || value
                .as_u64()
                .is_some_and(|number| number <= FEATURE_DECISION_MAX_SAFE_INTEGER)
        }
        FeatureDecisionType::Number => value.as_f64().is_some_and(f64::is_finite),
        FeatureDecisionType::Object => value.is_object(),
    };
    if !valid {
        return Err(FeatureDecisionError::Invalid(
            "decision value does not match its declared type".into(),
        ));
    }
    validate_json_limits(value, 1, &mut 0)?;
    if value.is_object() && canonical_bytes(value)?.len() > FEATURE_DECISION_MAX_OBJECT_BYTES {
        return Err(FeatureDecisionError::Invalid(
            "decision object exceeds the byte limit".into(),
        ));
    }
    Ok(())
}

fn validate_json_limits(
    value: &Value,
    depth: usize,
    items: &mut usize,
) -> Result<(), FeatureDecisionError> {
    if depth > FEATURE_DECISION_MAX_DEPTH {
        return Err(FeatureDecisionError::Invalid(
            "decision value exceeds the depth limit".into(),
        ));
    }
    match value {
        Value::Number(number) => {
            CanonicalJson::validate_number(number)?;
        }
        Value::Array(values) => {
            *items = items.saturating_add(values.len());
            if *items > FEATURE_DECISION_MAX_ITEMS {
                return Err(FeatureDecisionError::Invalid(
                    "decision value exceeds the item limit".into(),
                ));
            }
            for value in values {
                validate_json_limits(value, depth + 1, items)?;
            }
        }
        Value::Object(values) => {
            *items = items.saturating_add(values.len());
            if *items > FEATURE_DECISION_MAX_ITEMS {
                return Err(FeatureDecisionError::Invalid(
                    "decision value exceeds the item limit".into(),
                ));
            }
            for value in values.values() {
                validate_json_limits(value, depth + 1, items)?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn normalize_json_numbers(value: &mut Value) {
    match value {
        Value::Number(number) if number.is_f64() => {
            if let Some(number_value) = number.as_f64() {
                if number_value == 0.0 {
                    *value = Value::from(0);
                } else if number_value.fract() == 0.0
                    && number_value.abs() <= FEATURE_DECISION_MAX_SAFE_INTEGER as f64
                {
                    if number_value < 0.0 {
                        *value = Value::from(number_value as i64);
                    } else {
                        *value = Value::from(number_value as u64);
                    }
                }
            }
        }
        Value::Array(values) => {
            for value in values {
                normalize_json_numbers(value);
            }
        }
        Value::Object(values) => {
            for value in values.values_mut() {
                normalize_json_numbers(value);
            }
        }
        _ => {}
    }
}

fn canonical_bytes(value: &Value) -> Result<Vec<u8>, FeatureDecisionError> {
    CanonicalJson::to_vec(value).map_err(FeatureDecisionError::from)
}

fn validate_digest(value: &str, field: &str) -> Result<(), FeatureDecisionError> {
    let Some(hex_value) = value.strip_prefix("sha256:") else {
        return Err(FeatureDecisionError::Invalid(format!(
            "{field} must use the sha256 identifier"
        )));
    };
    if hex_value.len() != 64
        || !hex_value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(FeatureDecisionError::Invalid(format!(
            "{field} must contain lowercase hexadecimal SHA-256"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::domain::state::{
        FEATURE_DECISION_CAPABILITY, FEATURE_DECISION_CATALOG_DIGEST,
        FEATURE_DECISION_EMPTY_CONTEXT_FINGERPRINT, FEATURE_DECISION_MAX_COUNT,
        FEATURE_DECISION_MAX_DEPTH, FEATURE_DECISION_MAX_ITEMS, FEATURE_DECISION_MAX_KEY_BYTES,
        FEATURE_DECISION_MAX_OBJECT_BYTES, FEATURE_DECISION_MAX_PROVIDER_BYTES,
        FEATURE_DECISION_MAX_REASON_BYTES, FEATURE_DECISION_MAX_SAFE_INTEGER,
        FEATURE_DECISION_MAX_SNAPSHOT_BYTES, FEATURE_DECISION_MAX_SOURCE_REVISION_BYTES,
        FEATURE_DECISION_MAX_VARIANT_BYTES, FeatureDecisionCatalogDigest, FeatureDecisionError,
        FeatureDecisionSnapshot, FeatureDecisionType, ResolvedFeatureDecision,
        SemanticDecisionCatalog,
    };
    use chrono::DateTime;

    use proptest::prelude::*;

    use serde_json::{Value, json};

    fn context() -> &'static str {
        FEATURE_DECISION_EMPTY_CONTEXT_FINGERPRINT
    }

    fn decision(
        key: &str,
        value_type: FeatureDecisionType,
        value: Value,
    ) -> ResolvedFeatureDecision {
        ResolvedFeatureDecision {
            key: key.into(),
            value_type,
            value,
            variant: None,
            reason: None,
            provider: None,
            source_revision: None,
        }
    }

    #[test]
    fn snapshots_normalize_utf8_order_and_fingerprint() {
        // Arrange
        let decisions = vec![
            decision("zeta", FeatureDecisionType::Boolean, json!(true)),
            decision("alpha.value", FeatureDecisionType::Integer, json!(7)),
        ];

        // Act
        let snapshot = FeatureDecisionSnapshot::new(context(), DateTime::UNIX_EPOCH, decisions)
            .expect("snapshot");

        // Assert
        assert_eq!(snapshot.decisions[0].key, "alpha.value");
        assert_eq!(snapshot.bool("zeta").expect("lookup"), Some(true));
        assert!(snapshot.fingerprint.starts_with("sha256:"));
        assert_eq!(
            snapshot.compute_fingerprint().expect("fingerprint"),
            snapshot.fingerprint
        );
    }

    #[test]
    fn empty_snapshot_is_stable_and_catalog_is_closed() {
        // Arrange
        let snapshot = FeatureDecisionSnapshot::empty();
        let catalog = SemanticDecisionCatalog::empty();

        // Act
        let bytes = snapshot.canonical_bytes().expect("canonical bytes");
        let result = catalog.validate(&snapshot);

        // Assert
        assert_eq!(FeatureDecisionSnapshot::empty(), snapshot);
        assert_eq!(
            snapshot
                .compute_fingerprint()
                .expect("empty snapshot digest"),
            snapshot.fingerprint
        );
        assert!(bytes.windows(13).any(|window| window == b"schemaVersion"));
        assert!(result.is_ok());
        assert_eq!(catalog.digest(), FEATURE_DECISION_CATALOG_DIGEST);
        assert_eq!(
            FeatureDecisionCatalogDigest::default().as_str(),
            FEATURE_DECISION_CATALOG_DIGEST
        );
        assert!(
            catalog
                .validate_negotiated(&FeatureDecisionCatalogDigest::current(), &snapshot)
                .is_ok()
        );
    }

    #[test]
    fn catalog_digest_requires_a_canonical_sha256_identifier() {
        // Arrange
        let invalid = "SHA256:ABCD";

        // Act
        let result = FeatureDecisionCatalogDigest::parse(invalid);

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn invalid_values_and_catalog_keys_are_rejected_without_value_details() {
        // Arrange
        let invalid = FeatureDecisionSnapshot::new(
            context(),
            DateTime::UNIX_EPOCH,
            vec![decision(
                "Bad",
                FeatureDecisionType::Boolean,
                json!("secret"),
            )],
        );

        // Act
        let error = invalid.expect_err("invalid decision");

        // Assert
        assert!(!error.to_string().contains("secret"));
        let nonempty = FeatureDecisionSnapshot::new(
            context(),
            DateTime::UNIX_EPOCH,
            vec![decision(
                "payments.enabled",
                FeatureDecisionType::Boolean,
                json!(true),
            )],
        )
        .expect("snapshot");
        assert!(
            SemanticDecisionCatalog::empty()
                .validate(&nonempty)
                .is_err()
        );
    }

    #[test]
    fn typed_lookups_cover_all_decision_types_and_missing_keys() {
        // Arrange
        let snapshot = FeatureDecisionSnapshot::new(
            context(),
            DateTime::UNIX_EPOCH,
            vec![
                decision("enabled", FeatureDecisionType::Boolean, json!(true)),
                decision("label", FeatureDecisionType::String, json!("stable")),
                decision("limit", FeatureDecisionType::Integer, json!(-3)),
                decision("ratio", FeatureDecisionType::Number, json!(1.5)),
                decision(
                    "payload",
                    FeatureDecisionType::Object,
                    json!({"nested": {"value": 1}}),
                ),
            ],
        )
        .expect("snapshot");

        // Act
        let enabled = snapshot.bool("enabled").expect("boolean lookup");
        let label = snapshot.string("label").expect("string lookup");
        let limit = snapshot.integer("limit").expect("integer lookup");
        let ratio = snapshot.number("ratio").expect("number lookup");
        let payload = snapshot.object("payload").expect("object lookup");
        let missing = snapshot.decision("missing");
        let incompatible = snapshot.bool("label");

        // Assert
        assert_eq!(enabled, Some(true));
        assert_eq!(label, Some("stable"));
        assert_eq!(limit, Some(-3));
        assert_eq!(ratio, Some(1.5));
        assert_eq!(
            payload.and_then(|value| value.get("nested")),
            Some(&json!({"value": 1}))
        );
        assert!(missing.is_none());
        assert!(matches!(
            incompatible,
            Err(FeatureDecisionError::Incompatible(_))
        ));
    }

    #[test]
    fn context_fingerprints_and_canonical_objects_are_stable() {
        // Arrange
        let first = json!({"b": [3, {"z": false, "a": true}], "a": 2});
        let second = json!({"a": 2, "b": [3, {"a": true, "z": false}]});

        // Act
        let first_fingerprint = FeatureDecisionSnapshot::context_fingerprint(&first)
            .expect("first context fingerprint");
        let second_fingerprint = FeatureDecisionSnapshot::context_fingerprint(&second)
            .expect("second context fingerprint");
        let snapshot = FeatureDecisionSnapshot::new(
            first_fingerprint.clone(),
            DateTime::UNIX_EPOCH,
            vec![decision(
                "payload",
                FeatureDecisionType::Object,
                json!({"b": 2, "a": 1}),
            )],
        )
        .expect("snapshot");

        // Assert
        assert_eq!(first_fingerprint, second_fingerprint);
        assert_eq!(snapshot.context_fingerprint, first_fingerprint);
        assert!(
            snapshot
                .canonical_bytes()
                .expect("canonical snapshot")
                .windows(7)
                .any(|window| window == b"payload")
        );
    }

    #[test]
    fn deserialization_rejects_unknown_fields_noncanonical_order_and_bad_fingerprints() {
        // Arrange
        let snapshot = FeatureDecisionSnapshot::new(
            context(),
            DateTime::UNIX_EPOCH,
            vec![
                decision("alpha", FeatureDecisionType::Boolean, json!(true)),
                decision("zeta", FeatureDecisionType::Boolean, json!(false)),
            ],
        )
        .expect("snapshot");
        let mut value = serde_json::to_value(&snapshot).expect("snapshot value");

        // Act
        let unknown = {
            value["unknown"] = json!(true);
            serde_json::from_value::<FeatureDecisionSnapshot>(value.clone())
        };
        let mut reversed = value;
        reversed.as_object_mut().expect("object").remove("unknown");
        reversed["decisions"] = json!([
            reversed["decisions"][1].clone(),
            reversed["decisions"][0].clone()
        ]);
        let out_of_order = serde_json::from_value::<FeatureDecisionSnapshot>(reversed);
        let mut tampered = serde_json::to_value(&snapshot).expect("snapshot value");
        tampered["fingerprint"] =
            json!("sha256:0000000000000000000000000000000000000000000000000000000000000000");
        let bad_fingerprint = serde_json::from_value::<FeatureDecisionSnapshot>(tampered);

        // Assert
        assert!(unknown.is_err());
        assert!(out_of_order.is_err());
        assert!(matches!(
            bad_fingerprint,
            Err(error) if error.to_string().contains("<redacted>")
        ));
    }

    #[test]
    fn validation_enforces_key_metadata_numeric_and_nested_limits() {
        // Arrange
        let invalid_keys = ["", "A", "1key", "key.", "key..part", "key/part", "ключ"];

        // Act
        let key_errors = invalid_keys
            .iter()
            .map(|key| {
                FeatureDecisionSnapshot::new(
                    context(),
                    DateTime::UNIX_EPOCH,
                    vec![decision(key, FeatureDecisionType::Boolean, json!(true))],
                )
                .is_err()
            })
            .collect::<Vec<_>>();
        let unsafe_integer = FeatureDecisionSnapshot::new(
            context(),
            DateTime::UNIX_EPOCH,
            vec![decision(
                "unsafe",
                FeatureDecisionType::Integer,
                json!(FEATURE_DECISION_MAX_SAFE_INTEGER + 1),
            )],
        );
        let long_variant = decision("variant", FeatureDecisionType::Boolean, json!(true));
        let mut long_variant = long_variant;
        long_variant.variant = Some("é".repeat(65));
        let metadata_error =
            FeatureDecisionSnapshot::new(context(), DateTime::UNIX_EPOCH, vec![long_variant]);
        let mut deep = json!(true);
        for _ in 0..9 {
            deep = json!([deep]);
        }
        let depth_error = FeatureDecisionSnapshot::new(
            context(),
            DateTime::UNIX_EPOCH,
            vec![decision(
                "deep",
                FeatureDecisionType::Object,
                json!({"value": deep}),
            )],
        );
        let item_error = FeatureDecisionSnapshot::new(
            context(),
            DateTime::UNIX_EPOCH,
            vec![decision(
                "items",
                FeatureDecisionType::Object,
                json!({"items": (0..257).collect::<Vec<_>>() }),
            )],
        );
        let object_error = FeatureDecisionSnapshot::new(
            context(),
            DateTime::UNIX_EPOCH,
            vec![decision(
                "large",
                FeatureDecisionType::Object,
                json!({"value": "x".repeat(FEATURE_DECISION_MAX_OBJECT_BYTES)}),
            )],
        );

        // Assert
        assert!(key_errors.into_iter().all(|is_error| is_error));
        assert!(unsafe_integer.is_err());
        assert!(metadata_error.is_err());
        assert!(depth_error.is_err());
        assert!(item_error.is_err());
        assert!(object_error.is_err());
    }

    #[test]
    fn catalog_rejects_duplicates_and_enforces_type_compatibility() {
        // Arrange
        let duplicate = SemanticDecisionCatalog::new([
            ("enabled".into(), FeatureDecisionType::Boolean),
            ("enabled".into(), FeatureDecisionType::String),
        ]);
        let catalog =
            SemanticDecisionCatalog::new([("enabled".into(), FeatureDecisionType::Boolean)])
                .expect("catalog");
        let wrong_type = FeatureDecisionSnapshot::new(
            context(),
            DateTime::UNIX_EPOCH,
            vec![decision(
                "enabled",
                FeatureDecisionType::String,
                json!("yes"),
            )],
        )
        .expect("snapshot");

        // Act
        let result = catalog.validate(&wrong_type);

        // Assert
        assert!(duplicate.is_err());
        assert!(matches!(result, Err(FeatureDecisionError::Incompatible(_))));
        assert_eq!(catalog.capability(), FEATURE_DECISION_CAPABILITY);
        assert_eq!(catalog.entries().len(), 1);
    }

    #[test]
    fn shared_fixture_matches_rust_canonical_bytes_and_fingerprint() {
        // Arrange
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../../contracts/1.0.0/fixtures/feature-decision-snapshot.json"
        ))
        .expect("feature decision fixture");
        let snapshot: FeatureDecisionSnapshot =
            serde_json::from_value(fixture["snapshot"].clone()).expect("valid snapshot");

        // Act
        let canonical = snapshot.canonical_bytes().expect("canonical snapshot");
        let fingerprint_input = snapshot.fingerprint_bytes().expect("fingerprint input");

        // Assert
        assert_eq!(
            canonical,
            fixture["canonicalSnapshotUtf8"]
                .as_str()
                .expect("canonical snapshot string")
                .as_bytes()
        );
        assert_eq!(
            fingerprint_input,
            fixture["fingerprintInputCanonicalUtf8"]
                .as_str()
                .expect("fingerprint input string")
                .as_bytes()
        );
        assert_eq!(
            snapshot.fingerprint,
            "sha256:2493e41aec61b722acc5abe62c8b1261e86c973411f227ab6609205ec25de02d"
        );
    }

    #[test]
    fn shared_contract_limits_match_domain_constants() {
        // Arrange
        let contract: Value = serde_json::from_str(include_str!(
            "../../../../../contracts/1.0.0/feature-decisions.json"
        ))
        .expect("feature decision contract");
        let limits = &contract["limits"];

        // Act
        let actual = [
            limits["maxDecisions"].as_u64(),
            limits["maxKeyBytes"].as_u64(),
            limits["maxVariantBytes"].as_u64(),
            limits["maxReasonBytes"].as_u64(),
            limits["maxProviderBytes"].as_u64(),
            limits["maxSourceRevisionBytes"].as_u64(),
            limits["maxObjectBytes"].as_u64(),
            limits["maxDepth"].as_u64(),
            limits["maxItems"].as_u64(),
            limits["maxSnapshotBytes"].as_u64(),
            limits["maxSafeInteger"].as_u64(),
        ];

        // Assert
        assert_eq!(
            actual,
            [
                Some(FEATURE_DECISION_MAX_COUNT as u64),
                Some(FEATURE_DECISION_MAX_KEY_BYTES as u64),
                Some(FEATURE_DECISION_MAX_VARIANT_BYTES as u64),
                Some(FEATURE_DECISION_MAX_REASON_BYTES as u64),
                Some(FEATURE_DECISION_MAX_PROVIDER_BYTES as u64),
                Some(FEATURE_DECISION_MAX_SOURCE_REVISION_BYTES as u64),
                Some(FEATURE_DECISION_MAX_OBJECT_BYTES as u64),
                Some(FEATURE_DECISION_MAX_DEPTH as u64),
                Some(FEATURE_DECISION_MAX_ITEMS as u64),
                Some(FEATURE_DECISION_MAX_SNAPSHOT_BYTES as u64),
                Some(FEATURE_DECISION_MAX_SAFE_INTEGER),
            ]
        );
    }

    #[test]
    fn canonical_serialization_is_invariant_to_producer_order() {
        // Arrange
        let decisions = vec![
            decision("delta", FeatureDecisionType::Boolean, json!(true)),
            decision("alpha", FeatureDecisionType::Integer, json!(5)),
            decision("charlie", FeatureDecisionType::String, json!("c")),
            decision("bravo", FeatureDecisionType::Number, json!(2.5)),
        ];
        let expected =
            FeatureDecisionSnapshot::new(context(), DateTime::UNIX_EPOCH, decisions.clone())
                .expect("baseline snapshot");

        // Act
        let normalized = [0, 1, 2, 3].map(|rotation| {
            let mut rotated = decisions.clone();
            rotated.rotate_left(rotation);
            FeatureDecisionSnapshot::new(context(), DateTime::UNIX_EPOCH, rotated)
                .expect("normalized snapshot")
        });

        // Assert
        for snapshot in normalized {
            assert_eq!(snapshot.fingerprint, expected.fingerprint);
            assert_eq!(snapshot.canonical_bytes(), expected.canonical_bytes());
        }
    }

    proptest! {
        #[test]
        fn insertion_order_never_changes_snapshot_fingerprint(rotation in 0usize..4) {
            let mut decisions = vec![
                decision("delta", FeatureDecisionType::Boolean, json!(true)),
                decision("alpha", FeatureDecisionType::Integer, json!(5)),
                decision("charlie", FeatureDecisionType::String, json!("c")),
                decision("bravo", FeatureDecisionType::Number, json!(2.5)),
            ];
            decisions.rotate_left(rotation);
            let snapshot = FeatureDecisionSnapshot::new(
                context(),
                DateTime::UNIX_EPOCH,
                decisions,
            ).expect("snapshot");
            prop_assert_eq!(snapshot.fingerprint, "sha256:5f960835755452b9e8c60476b464924080ceae2e5b5b975eb9cbd58dd02c003b");
        }
    }

    #[test]
    fn metadata_and_value_limits_accept_boundaries_and_reject_overflow() {
        // Arrange
        let mut boundary = decision(
            &format!("a{}", "b".repeat(FEATURE_DECISION_MAX_KEY_BYTES - 1)),
            FeatureDecisionType::Object,
            json!({"x": "v".repeat(FEATURE_DECISION_MAX_OBJECT_BYTES - 8)}),
        );
        boundary.variant = Some("é".repeat(FEATURE_DECISION_MAX_VARIANT_BYTES / 2));
        boundary.reason = Some("r".repeat(FEATURE_DECISION_MAX_REASON_BYTES));
        boundary.provider = Some("p".repeat(FEATURE_DECISION_MAX_PROVIDER_BYTES));
        boundary.source_revision = Some("s".repeat(FEATURE_DECISION_MAX_SOURCE_REVISION_BYTES));
        let valid_boundary =
            FeatureDecisionSnapshot::new(context(), DateTime::UNIX_EPOCH, vec![boundary]);
        let invalid_key = FeatureDecisionSnapshot::new(
            context(),
            DateTime::UNIX_EPOCH,
            vec![decision(
                &format!("a{}", "b".repeat(FEATURE_DECISION_MAX_KEY_BYTES)),
                FeatureDecisionType::Boolean,
                json!(true),
            )],
        );
        let invalid_object = FeatureDecisionSnapshot::new(
            context(),
            DateTime::UNIX_EPOCH,
            vec![decision(
                "large",
                FeatureDecisionType::Object,
                json!({"x": "v".repeat(FEATURE_DECISION_MAX_OBJECT_BYTES - 7)}),
            )],
        );

        // Act
        let boundary_result = valid_boundary.is_ok();
        let key_result = invalid_key.is_err();
        let object_result = invalid_object.is_err();

        // Assert
        assert!(boundary_result);
        assert!(key_result);
        assert!(object_result);
    }

    #[test]
    fn snapshot_count_depth_item_and_total_byte_limits_are_enforced() {
        // Arrange
        let decisions = (0..FEATURE_DECISION_MAX_COUNT)
            .map(|index| {
                decision(
                    &format!("decision.k{index:02}"),
                    FeatureDecisionType::Boolean,
                    json!(true),
                )
            })
            .collect::<Vec<_>>();
        let count_boundary =
            FeatureDecisionSnapshot::new(context(), DateTime::UNIX_EPOCH, decisions);
        let count_overflow = FeatureDecisionSnapshot::new(
            context(),
            DateTime::UNIX_EPOCH,
            (0..=FEATURE_DECISION_MAX_COUNT)
                .map(|index| {
                    decision(
                        &format!("decision.k{index:02}"),
                        FeatureDecisionType::Boolean,
                        json!(true),
                    )
                })
                .collect(),
        );
        let exact_items = FeatureDecisionSnapshot::new(
            context(),
            DateTime::UNIX_EPOCH,
            vec![decision(
                "items",
                FeatureDecisionType::Object,
                json!({"items": (0..FEATURE_DECISION_MAX_ITEMS - 1).collect::<Vec<_>>() }),
            )],
        );
        let mut depth_boundary = json!(true);
        for _ in 0..FEATURE_DECISION_MAX_DEPTH - 2 {
            depth_boundary = json!([depth_boundary]);
        }
        let depth_boundary = FeatureDecisionSnapshot::new(
            context(),
            DateTime::UNIX_EPOCH,
            vec![decision(
                "depth",
                FeatureDecisionType::Object,
                json!({"value": depth_boundary}),
            )],
        );
        let too_large = FeatureDecisionSnapshot::new(
            context(),
            DateTime::UNIX_EPOCH,
            (0..5)
                .map(|index| {
                    decision(
                        &format!("payload.k{index}"),
                        FeatureDecisionType::Object,
                        json!({"x": "v".repeat(15_900)}),
                    )
                })
                .collect(),
        );

        // Act
        let count_valid = count_boundary.is_ok();
        let count_invalid = count_overflow.is_err();
        let items_valid = exact_items.is_ok();
        let depth_valid = depth_boundary.is_ok();
        let size_invalid = too_large.is_err();

        // Assert
        assert!(count_valid);
        assert!(count_invalid);
        assert!(items_valid);
        assert!(depth_valid);
        assert!(size_invalid);
    }

    #[test]
    fn timestamp_digest_duplicate_and_normalization_failures_are_typed() {
        // Arrange
        let duplicate = FeatureDecisionSnapshot::new(
            context(),
            DateTime::UNIX_EPOCH,
            vec![
                decision("same", FeatureDecisionType::Boolean, json!(true)),
                decision("same", FeatureDecisionType::Boolean, json!(false)),
            ],
        );
        let mut snapshot = FeatureDecisionSnapshot::empty();
        snapshot.context_fingerprint = "sha256:ABC".into();
        let bad_digest = snapshot.validate();
        let valid = FeatureDecisionSnapshot::empty();
        let mut invalid_timestamp: Value = serde_json::to_value(valid).expect("snapshot");
        invalid_timestamp["resolvedAt"] = json!("1970-01-01T00:00:00+00:00");
        let timestamp_error = serde_json::from_value::<FeatureDecisionSnapshot>(invalid_timestamp);

        // Act
        let duplicate_result = duplicate.is_err();

        // Assert
        assert!(duplicate_result);
        assert!(matches!(bad_digest, Err(FeatureDecisionError::Invalid(_))));
        assert!(timestamp_error.is_err());
    }

    #[test]
    fn floating_point_canonicalization_matches_ecmascript_json_numbers() {
        // Arrange
        let snapshot = FeatureDecisionSnapshot::new(
            context(),
            DateTime::UNIX_EPOCH,
            vec![
                decision("decimal", FeatureDecisionType::Number, json!(1.0)),
                decision("negative-zero", FeatureDecisionType::Number, json!(-0.0)),
                decision(
                    "small-decimal",
                    FeatureDecisionType::Number,
                    json!(0.000001),
                ),
                decision(
                    "small-exponent",
                    FeatureDecisionType::Number,
                    json!(0.0000001),
                ),
            ],
        )
        .expect("snapshot");

        // Act
        let canonical = String::from_utf8(snapshot.canonical_bytes().expect("canonical bytes"))
            .expect("UTF-8 canonical snapshot");

        // Assert
        assert!(canonical.contains("\"key\":\"decimal\",\"type\":\"number\",\"value\":1"));
        assert!(canonical.contains("\"key\":\"negative-zero\",\"type\":\"number\",\"value\":0"));
        assert!(
            canonical.contains("\"key\":\"small-decimal\",\"type\":\"number\",\"value\":0.000001")
        );
        assert!(
            canonical.contains("\"key\":\"small-exponent\",\"type\":\"number\",\"value\":1e-7")
        );

        let unsafe_number = FeatureDecisionSnapshot::new(
            context(),
            DateTime::UNIX_EPOCH,
            vec![decision(
                "unsafe-number",
                FeatureDecisionType::Number,
                json!(9_007_199_254_740_992.0),
            )],
        );
        assert!(unsafe_number.is_err());
    }
}
