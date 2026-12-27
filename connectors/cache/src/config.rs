use flektor_plugin_sdk::{CapabilityRequirement, OperatorError};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::cache::fingerprint::CacheInput;

const MAX_BATCH_KEYS: usize = 256;
const MAX_BATCH_INPUT_BYTES: usize = 8 * 1_048_576;
const MAX_USER_KEY_BYTES: usize = 65_536;
const MAX_COUNTER_ABS: i64 = 9_007_199_254_740_991;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CacheConfig {
    #[serde(default)]
    pub operation: String,
    #[serde(default)]
    pub key: String,
    #[serde(default)]
    pub provider: String,
    #[serde(default)]
    pub value: Option<Value>,
    #[serde(default)]
    pub codec: Option<CacheCodecConfig>,
    #[serde(default)]
    pub ttl_ms: i64,
    #[serde(default)]
    pub inputs: Vec<CacheInput>,
    #[serde(default)]
    pub produce: Option<Value>,
    #[serde(default)]
    pub keys: Vec<String>,
    #[serde(default)]
    pub values: Vec<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delta: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_value: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_value: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub negative_cache_ttl_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stale_for_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub write_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_cache_error: Option<String>,
    #[serde(default)]
    pub promote_fallback: bool,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CacheCodecConfig {
    #[serde(default = "default_compression")]
    pub compression: String,
    #[serde(default = "default_encoding")]
    pub encoding: String,
    #[serde(default = "default_envelope")]
    pub envelope: String,
}

fn default_compression() -> String {
    "none".into()
}

fn default_encoding() -> String {
    "raw".into()
}

fn default_envelope() -> String {
    "none".into()
}

impl CacheConfig {
    pub fn operation_name(&self) -> String {
        if self.operation.trim().is_empty() {
            "get".into()
        } else {
            self.operation.trim().to_ascii_lowercase()
        }
    }

    pub fn validate(&self) -> Result<(), OperatorError> {
        let operation = self.operation_name();
        let operations_without_single_key = [
            "cache",
            "cache_aside",
            "mget",
            "mset",
            "mdelete",
            "invalidate_namespace",
        ];
        if !operations_without_single_key.contains(&operation.as_str())
            && self.key.trim().is_empty()
        {
            return Err(OperatorError::invalid("CACHE key is required"));
        }
        if self.key.contains('\0') {
            return Err(OperatorError::invalid(
                "CACHE key must not contain NUL bytes",
            ));
        }
        if self.key.len() > MAX_USER_KEY_BYTES {
            return Err(OperatorError::invalid(
                "CACHE key exceeds the maximum length",
            ));
        }
        if ![
            "get",
            "set",
            "delete",
            "exists",
            "get_or_set",
            "increment",
            "decrement",
            "get_counter",
            "set_if_absent",
            "compare_and_set",
            "mget",
            "mset",
            "mdelete",
            "ttl",
            "touch",
            "invalidate_namespace",
            "cache",
            "cache_aside",
        ]
        .iter()
        .any(|candidate| *candidate == operation)
        {
            return Err(OperatorError::invalid("CACHE operation is invalid"));
        }
        if self.ttl_ms < 0 {
            return Err(OperatorError::invalid("CACHE ttlMs must not be negative"));
        }
        if let Some(codec) = &self.codec {
            codec.validate()?;
        }
        if operation == "cache" {
            if self.inputs.is_empty() {
                return Err(OperatorError::invalid("CACHE inputs are required"));
            }
            for input in &self.inputs {
                input.validate().map_err(OperatorError::invalid)?;
            }
            validate_producer(self.produce.as_ref())?;
        }
        if operation == "cache_aside" {
            if self.keys.is_empty()
                || self.keys.len() > MAX_BATCH_KEYS
                || self.keys.iter().any(|key| {
                    key.trim().is_empty() || key.len() > MAX_USER_KEY_BYTES || key.contains('\0')
                })
            {
                return Err(OperatorError::invalid(
                    "CACHE cache_aside requires non-empty keys without NUL bytes",
                ));
            }
            if self
                .on_cache_error
                .as_deref()
                .is_some_and(|value| value != "fail" && value != "miss")
            {
                return Err(OperatorError::invalid(
                    "CACHE onCacheError must be fail or miss",
                ));
            }
            if self
                .write_key
                .as_deref()
                .is_some_and(|key| key.trim().is_empty())
            {
                return Err(OperatorError::invalid("CACHE writeKey must not be empty"));
            }
            if let Some(produce) = self.produce.as_ref() {
                validate_producer(Some(produce))?;
            }
            if self.negative_cache_ttl_ms.is_some_and(|ttl_ms| ttl_ms <= 0)
                || self
                    .stale_for_ms
                    .is_some_and(|stale_for_ms| stale_for_ms <= 0)
            {
                return Err(OperatorError::invalid(
                    "CACHE cache_aside windows must be positive",
                ));
            }
            if self
                .negative_cache_ttl_ms
                .is_some_and(|negative_ttl| self.ttl_ms.checked_add(negative_ttl).is_none())
                || self
                    .stale_for_ms
                    .is_some_and(|stale_for| self.ttl_ms.checked_add(stale_for).is_none())
            {
                return Err(OperatorError::invalid("CACHE cache_aside TTL overflows"));
            }
        } else if self.negative_cache_ttl_ms.is_some() || self.stale_for_ms.is_some() {
            return Err(OperatorError::invalid(
                "CACHE negative and stale windows require cache_aside",
            ));
        }
        if let Some(namespace) = self.namespace.as_deref()
            && (namespace.trim().is_empty()
                || namespace.len() > 128
                || namespace.bytes().any(|byte| byte.is_ascii_control()))
        {
            return Err(OperatorError::invalid("CACHE namespace is invalid"));
        }
        if operation == "invalidate_namespace" && self.namespace.is_none() {
            return Err(OperatorError::invalid(
                "CACHE invalidate_namespace requires a namespace",
            ));
        }
        if operation == "invalidate_namespace"
            && (!self.keys.is_empty() || self.value.is_some() || !self.values.is_empty())
        {
            return Err(OperatorError::invalid(
                "CACHE invalidate_namespace does not accept keys or values",
            ));
        }
        if matches!(operation.as_str(), "mget" | "mset" | "mdelete") {
            if self.keys.is_empty()
                || self.keys.len() > MAX_BATCH_KEYS
                || self.keys.iter().any(|key| {
                    key.trim().is_empty() || key.len() > MAX_USER_KEY_BYTES || key.contains('\0')
                })
            {
                return Err(OperatorError::invalid("CACHE batch keys are invalid"));
            }
            if operation == "mset" && self.values.len() != self.keys.len() {
                return Err(OperatorError::invalid(
                    "CACHE mset requires one value per key",
                ));
            }
            if operation != "mset" && !self.values.is_empty() {
                return Err(OperatorError::invalid(
                    "CACHE values are only valid for mset",
                ));
            }
            let total_key_bytes = self.keys.iter().map(String::len).sum::<usize>();
            if total_key_bytes > MAX_BATCH_INPUT_BYTES {
                return Err(OperatorError::invalid(
                    "CACHE batch keys exceed the byte limit",
                ));
            }
        } else if !self.values.is_empty() {
            return Err(OperatorError::invalid(
                "CACHE values are only valid for mset",
            ));
        }
        if matches!(operation.as_str(), "increment" | "decrement") {
            if self
                .delta
                .is_none_or(|delta| delta <= 0 || delta > MAX_COUNTER_ABS)
                || self
                    .min_value
                    .is_some_and(|value| !(-MAX_COUNTER_ABS..=MAX_COUNTER_ABS).contains(&value))
                || self
                    .max_value
                    .is_some_and(|value| !(-MAX_COUNTER_ABS..=MAX_COUNTER_ABS).contains(&value))
                || self
                    .min_value
                    .zip(self.max_value)
                    .is_some_and(|(minimum, maximum)| minimum > maximum)
            {
                return Err(OperatorError::invalid("CACHE counter bounds are invalid"));
            }
        } else if self.delta.is_some() || self.min_value.is_some() || self.max_value.is_some() {
            return Err(OperatorError::invalid(
                "CACHE counter fields require increment or decrement",
            ));
        }
        if matches!(
            operation.as_str(),
            "set" | "set_if_absent" | "compare_and_set"
        ) && self.value.is_none()
        {
            return Err(OperatorError::invalid("CACHE write requires a value"));
        }
        if matches!(operation.as_str(), "mget" | "mdelete") && self.value.is_some() {
            return Err(OperatorError::invalid("CACHE value is only valid for mset"));
        }
        if let Some(digest) = self.expected_digest.as_deref()
            && !digest.is_empty()
            && !digest.strip_prefix("sha256:").is_some_and(|hex| {
                hex.len() == 64 && hex.bytes().all(|byte| byte.is_ascii_hexdigit())
            })
        {
            return Err(OperatorError::invalid("CACHE expectedDigest is invalid"));
        }
        if operation == "compare_and_set" && self.expected_digest.is_none() {
            return Err(OperatorError::invalid(
                "CACHE compare_and_set requires expectedDigest",
            ));
        }
        if !matches!(operation.as_str(), "compare_and_set") && self.expected_digest.is_some() {
            return Err(OperatorError::invalid(
                "CACHE expectedDigest is only valid for compare_and_set",
            ));
        }
        Ok(())
    }
}

fn validate_producer(produce: Option<&Value>) -> Result<(), OperatorError> {
    let Some(produce) = produce else {
        return Err(OperatorError::invalid("CACHE produce is required"));
    };
    let Some(object) = produce.as_object() else {
        return Err(OperatorError::invalid(
            "CACHE produce must be an object with value, artifact, or capability",
        ));
    };
    let sources = ["value", "artifact", "capability"]
        .into_iter()
        .filter(|source| object.contains_key(*source))
        .count();
    if sources != 1 {
        return Err(OperatorError::invalid(
            "CACHE produce must select exactly one source",
        ));
    }
    if let Some(artifact) = object.get("artifact")
        && artifact
            .as_str()
            .is_none_or(|value| value.trim().is_empty())
    {
        return Err(OperatorError::invalid(
            "CACHE produce artifact must be a non-empty string",
        ));
    }
    if let Some(capability) = object.get("capability") {
        let Some(capability) = capability.as_object() else {
            return Err(OperatorError::invalid(
                "CACHE produce capability must be an object",
            ));
        };
        let name = capability
            .get("name")
            .and_then(Value::as_str)
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| OperatorError::invalid("CACHE produce capability name is required"))?;
        if CapabilityRequirement::standard(name).is_err() {
            return Err(OperatorError::invalid(
                "CACHE produce capability name must be an exact versioned capability",
            ));
        }
    }
    Ok(())
}

impl CacheCodecConfig {
    pub fn validate(&self) -> Result<(), OperatorError> {
        if !["none", "gzip"]
            .iter()
            .any(|value| value.eq_ignore_ascii_case(self.compression.trim()))
        {
            return Err(OperatorError::invalid("CACHE codec compression is invalid"));
        }
        if !["raw", "base64"]
            .iter()
            .any(|value| value.eq_ignore_ascii_case(self.encoding.trim()))
        {
            return Err(OperatorError::invalid("CACHE codec encoding is invalid"));
        }
        if !["none", "data"]
            .iter()
            .any(|value| value.eq_ignore_ascii_case(self.envelope.trim()))
        {
            return Err(OperatorError::invalid("CACHE codec envelope is invalid"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use crate::cache::CacheInput;
    use crate::cache::config::{CacheCodecConfig, CacheConfig, MAX_COUNTER_ABS};

    fn config(operation: &str) -> CacheConfig {
        CacheConfig {
            operation: operation.into(),
            key: "orders:1".into(),
            ..Default::default()
        }
    }

    #[test]
    fn configuration_preserves_defaults_and_rejects_invalid_limits() {
        // Arrange
        let defaults: CacheCodecConfig =
            serde_json::from_value(serde_json::json!({})).expect("codec defaults");
        let valid = CacheConfig {
            key: "orders:1".into(),
            operation: "GET_OR_SET".into(),
            codec: Some(defaults.clone()),
            ..Default::default()
        };
        let invalid = CacheConfig {
            key: "orders:1".into(),
            ttl_ms: -1,
            ..Default::default()
        };

        // Act
        let valid_result = valid.validate();
        let invalid_result = invalid.validate();

        // Assert
        assert!(valid_result.is_ok());
        assert_eq!(defaults.compression, "none");
        assert!(invalid_result.is_err());
    }

    #[test]
    fn operation_names_are_normalized_and_default_to_get() {
        // Act
        let default_operation = CacheConfig::default().operation_name();
        let normalized_operation = config("  GET_OR_SET ").operation_name();

        // Assert
        assert_eq!(default_operation, "get");
        assert_eq!(normalized_operation, "get_or_set");
    }

    #[test]
    fn validates_supported_operations_and_required_keys() {
        // Arrange
        let supported = [
            "get",
            "set",
            "delete",
            "exists",
            "get_or_set",
            "increment",
            "decrement",
            "get_counter",
            "set_if_absent",
            "compare_and_set",
            "mget",
            "mset",
            "mdelete",
            "ttl",
            "touch",
            "invalidate_namespace",
        ];
        let mut missing_key = config("get");
        missing_key.key.clear();
        let mut nul_key = config("get");
        nul_key.key = "orders\0:1".into();
        let unsupported = config("unsupported");

        // Act
        let supported_results = supported.map(|operation| {
            let mut candidate = config(operation);
            match operation {
                "increment" | "decrement" => candidate.delta = Some(1),
                "set" | "set_if_absent" => candidate.value = Some(serde_json::json!(1)),
                "compare_and_set" => {
                    candidate.value = Some(serde_json::json!(1));
                    candidate.expected_digest = Some(String::new());
                }
                "mget" | "mdelete" => candidate.keys = vec!["orders:1".into()],
                "mset" => {
                    candidate.keys = vec!["orders:1".into()];
                    candidate.values = vec![serde_json::json!(1)];
                }
                "invalidate_namespace" => candidate.namespace = Some("orders".into()),
                _ => {}
            }
            candidate.validate()
        });
        let missing_key_result = missing_key.validate();
        let nul_key_result = nul_key.validate();
        let unsupported_result = unsupported.validate();

        // Assert
        assert!(supported_results.iter().all(Result::is_ok));
        assert!(missing_key_result.is_err());
        assert!(nul_key_result.is_err());
        assert!(unsupported_result.is_err());
    }

    #[test]
    fn set_requires_a_value_before_calling_the_provider() {
        let invalid = config("set");
        assert!(invalid.validate().is_err());
    }

    #[test]
    fn codec_validation_accepts_supported_values_and_rejects_each_invalid_field() {
        // Arrange
        let valid = CacheCodecConfig {
            compression: " GZIP ".into(),
            encoding: "Base64".into(),
            envelope: "DATA".into(),
        };
        let invalid_codecs = [
            CacheCodecConfig {
                compression: "brotli".into(),
                ..Default::default()
            },
            CacheCodecConfig {
                encoding: "hex".into(),
                ..Default::default()
            },
            CacheCodecConfig {
                envelope: "custom".into(),
                ..Default::default()
            },
        ];

        // Act
        let valid_result = valid.validate();
        let invalid_results = invalid_codecs.map(|codec| codec.validate());

        // Assert
        assert!(valid_result.is_ok());
        assert!(invalid_results.iter().all(Result::is_err));
    }

    #[test]
    fn cache_operation_requires_inputs_and_a_single_valid_producer() {
        // Arrange
        let mut cache = config("cache");
        let missing_inputs_result = cache.validate();

        cache.inputs = vec![CacheInput::Bytes {
            bytes: b"input".to_vec(),
        }];
        let missing_producer_result = cache.validate();

        let invalid_producers = [
            json!(null),
            json!({"value": 1, "artifact": "payload.json"}),
            json!({"artifact": "  "}),
            json!({"capability": []}),
            json!({"capability": {}}),
            json!({"capability": {"name": "  "}}),
            json!({"capability": {"name": "cache.v1"}}),
        ];
        let invalid_results = invalid_producers.map(|produce| {
            cache.produce = Some(produce);
            cache.validate()
        });

        cache.produce = Some(json!({"value": {"status": "ready"}}));
        let value_result = cache.validate();
        cache.produce = Some(json!({"artifact": "payload.json"}));
        let artifact_result = cache.validate();
        cache.produce = Some(json!({
            "capability": {"name": "flektor.cache.operation.v1"}
        }));
        let capability_result = cache.validate();

        cache.inputs = vec![CacheInput::Path { path: "  ".into() }];
        let invalid_input_result = cache.validate();

        // Assert
        assert!(missing_inputs_result.is_err());
        assert!(missing_producer_result.is_err());
        assert!(invalid_results.iter().all(Result::is_err));
        assert!(value_result.is_ok());
        assert!(artifact_result.is_ok());
        assert!(capability_result.is_ok());
        assert!(invalid_input_result.is_err());
    }

    #[test]
    fn cache_aside_validates_keys_policies_write_key_and_optional_producer() {
        // Arrange
        let mut cache_aside = config("cache_aside");
        cache_aside.keys = vec!["orders:primary".into(), "orders:secondary".into()];
        cache_aside.on_cache_error = Some("miss".into());
        cache_aside.write_key = Some("orders:result".into());
        // Act
        let valid_result = cache_aside.validate();

        let invalid_keys = [
            vec![],
            vec!["".into()],
            vec!["  ".into()],
            vec!["orders\0:1".into()],
        ];
        let invalid_key_results = invalid_keys.map(|keys| {
            cache_aside.keys = keys;
            cache_aside.validate()
        });

        cache_aside.keys = vec!["orders:primary".into()];
        cache_aside.on_cache_error = Some("retry".into());
        let invalid_policy_result = cache_aside.validate();
        cache_aside.on_cache_error = Some("fail".into());
        cache_aside.write_key = Some("  ".into());
        let invalid_write_key_result = cache_aside.validate();
        cache_aside.write_key = None;
        cache_aside.produce = Some(json!({"value": 1, "artifact": "two-sources"}));
        let invalid_producer_result = cache_aside.validate();
        cache_aside.produce = Some(json!({"value": 1}));
        let valid_producer_result = cache_aside.validate();

        // Assert
        assert!(valid_result.is_ok());
        assert!(invalid_key_results.iter().all(Result::is_err));
        assert!(invalid_policy_result.is_err());
        assert!(invalid_write_key_result.is_err());
        assert!(invalid_producer_result.is_err());
        assert!(valid_producer_result.is_ok());
    }

    #[test]
    fn validates_bounded_batch_shapes_and_counter_ranges() {
        let mget = CacheConfig {
            operation: "mget".into(),
            keys: vec!["one".into(), "two".into()],
            ..Default::default()
        };
        let mset = CacheConfig {
            operation: "mset".into(),
            keys: vec!["one".into(), "two".into()],
            values: vec![json!(1), json!(2)],
            ..Default::default()
        };
        let mismatched_mset = CacheConfig {
            values: vec![json!(1)],
            ..mset.clone()
        };
        let increment = CacheConfig {
            operation: "increment".into(),
            key: "counter".into(),
            delta: Some(2),
            min_value: Some(-10),
            max_value: Some(10),
            ..Default::default()
        };
        let unsafe_counter = CacheConfig {
            delta: Some(MAX_COUNTER_ABS + 1),
            ..increment.clone()
        };

        assert!(mget.validate().is_ok());
        assert!(mset.validate().is_ok());
        assert!(mismatched_mset.validate().is_err());
        assert!(increment.validate().is_ok());
        assert!(unsafe_counter.validate().is_err());
    }

    #[test]
    fn validates_namespace_cas_and_cache_aside_windows() {
        let invalidate = CacheConfig {
            operation: "invalidate_namespace".into(),
            namespace: Some("orders".into()),
            ..Default::default()
        };
        let compare_and_set = CacheConfig {
            operation: "compare_and_set".into(),
            key: "orders:1".into(),
            value: Some(json!({"status": "ready"})),
            expected_digest: Some("sha256:".to_owned() + &"a".repeat(64)),
            ..Default::default()
        };
        let negative_cache = CacheConfig {
            operation: "cache_aside".into(),
            keys: vec!["orders:1".into()],
            negative_cache_ttl_ms: Some(1_000),
            stale_for_ms: Some(5_000),
            ..Default::default()
        };
        let invalid_stale = CacheConfig {
            operation: "get".into(),
            key: "orders:1".into(),
            stale_for_ms: Some(1_000),
            ..Default::default()
        };

        assert!(invalidate.validate().is_ok());
        assert!(compare_and_set.validate().is_ok());
        assert!(negative_cache.validate().is_ok());
        assert!(invalid_stale.validate().is_err());
    }
}
