use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CachePolicy {
    pub key: Value,

    #[serde(default)]
    pub ttl_seconds: Option<u64>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub condition: Option<Value>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<CacheKeyScope>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_error: Option<CacheErrorPolicy>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_value_bytes: Option<u64>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub store_when: Option<Value>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<Value>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_ttl_seconds: Option<u64>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lookup_when: Option<Value>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub single_flight: Option<bool>,
}

impl CachePolicy {
    pub const DEFAULT_MAX_VALUE_BYTES: u64 = 1024 * 1024;
    pub const MAX_VALUE_BYTES: u64 = 16 * 1024 * 1024;
    pub const DEFAULT_MAX_TTL_SECONDS: u64 = 30 * 24 * 60 * 60;
    pub const MAX_TTL_SECONDS: u64 = 365 * 24 * 60 * 60;

    pub fn validate_local(&self) -> Result<(), &'static str> {
        if self
            .max_value_bytes
            .is_some_and(|limit| !(1..=Self::MAX_VALUE_BYTES).contains(&limit))
        {
            return Err("cache maxValueBytes must be between 1 and 16777216");
        }
        if self
            .max_ttl_seconds
            .is_some_and(|limit| !(1..=Self::MAX_TTL_SECONDS).contains(&limit))
        {
            return Err("cache maxTtlSeconds must be between 1 and 31536000");
        }
        if self.expires_at.is_some() && self.ttl_seconds.is_some() {
            return Err("cache expiresAt and ttlSeconds are mutually exclusive");
        }
        match self.effective_scope() {
            CacheKeyScope::Node if self.namespace.is_some() => {
                Err("cache namespace is only valid with shared scope")
            }
            CacheKeyScope::Shared if !self.namespace.as_deref().is_some_and(valid_namespace) => {
                Err("shared cache scope requires a valid namespace")
            }
            _ => Ok(()),
        }
    }

    pub const fn effective_scope(&self) -> CacheKeyScope {
        match self.scope {
            Some(scope) => scope,
            None => CacheKeyScope::Node,
        }
    }

    pub const fn effective_on_error(&self) -> CacheErrorPolicy {
        match self.on_error {
            Some(policy) => policy,
            None => CacheErrorPolicy::Bypass,
        }
    }

    pub const fn effective_max_value_bytes(&self) -> u64 {
        match self.max_value_bytes {
            Some(limit) => limit,
            None => Self::DEFAULT_MAX_VALUE_BYTES,
        }
    }

    pub const fn effective_max_ttl_seconds(&self) -> u64 {
        match self.max_ttl_seconds {
            Some(limit) => limit,
            None => Self::DEFAULT_MAX_TTL_SECONDS,
        }
    }

    pub const fn single_flight_enabled(&self) -> bool {
        matches!(self.single_flight, Some(true))
    }
}

fn valid_namespace(namespace: &str) -> bool {
    let mut characters = namespace.chars();
    characters
        .next()
        .is_some_and(|character| character.is_ascii_alphabetic())
        && namespace.len() <= 128
        && characters.all(|character| {
            character.is_ascii_alphanumeric() || matches!(character, '.' | '_' | '-')
        })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CacheKeyScope {
    Node,
    Shared,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CacheErrorPolicy {
    Bypass,
    Fail,
}

#[cfg(test)]
mod tests {
    use super::{CacheKeyScope, CachePolicy};
    use serde_json::json;

    fn policy() -> CachePolicy {
        CachePolicy {
            key: json!("customer-1"),
            ttl_seconds: Some(60),
            condition: None,
            scope: None,
            namespace: None,
            on_error: None,
            max_value_bytes: None,
            store_when: None,
            expires_at: None,
            max_ttl_seconds: None,
            lookup_when: None,
            single_flight: None,
        }
    }

    #[test]
    fn cache_policy_rejects_invalid_limits_and_scope_combinations() {
        let mut bounded = policy();
        bounded.max_value_bytes = Some(0);
        assert!(bounded.validate_local().is_err());

        let mut shared = policy();
        shared.scope = Some(CacheKeyScope::Shared);
        assert!(shared.validate_local().is_err());

        let mut node_scoped = policy();
        node_scoped.namespace = Some("unused".into());
        assert!(node_scoped.validate_local().is_err());

        let mut mutually_exclusive = policy();
        mutually_exclusive.expires_at = Some(json!("@event.expiresAt"));
        assert!(mutually_exclusive.validate_local().is_err());
    }

    #[test]
    fn shared_cache_policy_accepts_a_bounded_namespace() {
        let mut shared = policy();
        shared.scope = Some(CacheKeyScope::Shared);
        shared.namespace = Some("decision-reuse.v1".into());

        assert!(shared.validate_local().is_ok());
    }

    #[test]
    fn legacy_cache_policy_serialization_keeps_its_original_shape() {
        let legacy = policy();

        assert_eq!(
            serde_json::to_value(legacy).expect("serialize legacy policy"),
            json!({"key": "customer-1", "ttl_seconds": 60})
        );
    }
}
