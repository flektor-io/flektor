use crate::domain::error::CoreError;
use crate::domain::utils::{CanonicalJsonError, Component};
use serde::{Deserialize, Serialize};

use crate::domain::context::RuntimeCapabilitySet;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "camelCase")]
pub enum ProfileVersionSelector {
    #[default]
    LatestAtAdmission,
    Pinned(u64),
}

impl ProfileVersionSelector {
    pub fn accepts(&self, resolved: u64) -> bool {
        match self {
            Self::LatestAtAdmission => true,
            Self::Pinned(version) => *version == resolved,
        }
    }

    pub fn pinned(&self) -> Option<u64> {
        match self {
            Self::LatestAtAdmission => None,
            Self::Pinned(version) => Some(*version),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProfileSelector {
    pub profile_id: String,
    #[serde(default)]
    pub version: ProfileVersionSelector,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
}

impl ProfileSelector {
    pub fn new(profile_id: impl Into<String>) -> Self {
        Self {
            profile_id: profile_id.into(),
            version: ProfileVersionSelector::LatestAtAdmission,
            namespace: None,
        }
    }

    pub fn pinned(profile_id: impl Into<String>, version: u64) -> Self {
        Self {
            profile_id: profile_id.into(),
            version: ProfileVersionSelector::Pinned(version),
            namespace: None,
        }
    }

    pub fn with_namespace(mut self, namespace: impl Into<String>) -> Self {
        self.namespace = Some(namespace.into());
        self
    }

    pub fn validate(&self) -> Result<(), CoreError> {
        if self.profile_id.trim().is_empty() {
            return Err(CoreError::InvalidCommand {
                reason: "runtime profile id is required".into(),
            });
        }
        Ok(())
    }

    pub fn canonical(&self) -> String {
        match self.version.pinned() {
            Some(version) => format!("{}@{version}", self.profile_id),
            None => format!("{}@latest", self.profile_id),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProfileScope {
    pub tenant: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
}

impl ProfileScope {
    pub fn new(tenant: impl Into<String>, namespace: Option<String>) -> Self {
        Self {
            tenant: tenant.into(),
            namespace,
        }
    }

    pub fn canonical(&self) -> String {
        match &self.namespace {
            Some(namespace) => format!("{}:{namespace}", self.tenant),
            None => self.tenant.clone(),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RuntimeProfileRef {
    pub profile_id: String,
    pub version: u64,
    pub scope: ProfileScope,
    pub fingerprint: String,
}

impl RuntimeProfileRef {
    pub fn canonical(&self) -> String {
        format!(
            "{}@{}#{}",
            self.profile_id,
            self.version,
            self.scope.canonical()
        )
    }
}

pub type SecretVersionSelector = ProfileVersionSelector;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct VersionedSecretRef {
    pub secret_id: String,

    #[serde(default)]
    pub version: SecretVersionSelector,

    pub target_name: String,

    #[serde(default)]
    pub required: bool,

    pub redaction_id: String,
}

impl VersionedSecretRef {
    pub fn new(
        secret_id: impl Into<String>,
        target_name: impl Into<String>,
        version: u64,
    ) -> Result<Self, CanonicalJsonError> {
        let secret_id = secret_id.into();
        let target_name = target_name.into();
        // Secret versions are exact identifiers; represent the u64 as decimal text in this digest
        // input so its full range stays exact across languages.
        let redaction_id = Component::fingerprint(&serde_json::json!({
            "secretId": secret_id,
            "version": version.to_string()
        }))?;
        Ok(Self {
            secret_id,
            version: SecretVersionSelector::Pinned(version),
            target_name,
            required: true,
            redaction_id,
        })
    }
    pub fn optional(mut self) -> Self {
        self.required = false;
        self
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProfileLevel {
    Global,
    Tenant,
    Workspace,
    Workflow,
    Trigger,
}

impl ProfileLevel {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Global => "global",
            Self::Tenant => "tenant",
            Self::Workspace => "workspace",
            Self::Workflow => "workflow",
            Self::Trigger => "trigger",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProfileProvenance {
    pub level: ProfileLevel,
    pub profile_id: String,
    pub version: u64,
}

impl ProfileProvenance {
    pub fn new(level: ProfileLevel, profile_id: impl Into<String>, version: u64) -> Self {
        Self {
            level,
            profile_id: profile_id.into(),
            version,
        }
    }
    pub fn key(&self) -> (&str, u64) {
        (&self.profile_id, self.version)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RuntimeProfileBinding {
    pub requested: ProfileSelector,

    pub effective: RuntimeProfileRef,

    pub config_fingerprint: String,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub secret_refs: Vec<VersionedSecretRef>,

    #[serde(default, skip_serializing_if = "RuntimeCapabilitySet::is_empty")]
    pub capabilities: RuntimeCapabilitySet,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub provenance: Vec<ProfileProvenance>,

    pub resolved_at: chrono::DateTime<chrono::Utc>,
}

impl RuntimeProfileBinding {
    pub fn identity_fingerprint(&self) -> Result<String, CanonicalJsonError> {
        Component::fingerprint(&serde_json::json!({
            "capabilities": self.capabilities.iter().map(|capability| serde_json::to_value(capability).unwrap_or(serde_json::Value::Null)).collect::<Vec<_>>(),
            "config": self.config_fingerprint,
            "effective": self.effective,
            "provenance": self.provenance,
            "secrets": self.secret_refs,
        }))
    }
    pub fn target_names(&self) -> impl Iterator<Item = &str> {
        self.secret_refs
            .iter()
            .map(|reference| reference.target_name.as_str())
    }
    pub fn secret_for_target(&self, target_name: &str) -> Option<&VersionedSecretRef> {
        self.secret_refs
            .iter()
            .find(|reference| reference.target_name == target_name)
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::context::{
        ProfileLevel, ProfileProvenance, ProfileScope, ProfileSelector, ProfileVersionSelector,
        RuntimeCapabilitySet, RuntimeProfileBinding, RuntimeProfileRef, SecretVersionSelector,
        VersionedSecretRef,
    };
    use chrono::{DateTime, Utc};
    use serde_json::json;

    use crate::domain::context::RuntimeCapability;

    fn at(seconds: i64) -> DateTime<Utc> {
        DateTime::<Utc>::from_timestamp(seconds, 0).expect("valid timestamp")
    }

    fn profile_ref() -> RuntimeProfileRef {
        RuntimeProfileRef {
            profile_id: "http".into(),
            version: 3,
            scope: ProfileScope::new("acme", Some("prod".into())),
            fingerprint: "sha256:abc".into(),
        }
    }

    fn binding() -> RuntimeProfileBinding {
        RuntimeProfileBinding {
            requested: ProfileSelector::pinned("http", 3),
            effective: profile_ref(),
            config_fingerprint: "sha256:cfg".into(),
            secret_refs: vec![
                VersionedSecretRef::new("token", "AUTH", 1).expect("test secret reference"),
            ],
            capabilities: [RuntimeCapability::Extension("http".into())]
                .into_iter()
                .collect(),
            provenance: vec![ProfileProvenance::new(ProfileLevel::Tenant, "http", 3)],
            resolved_at: at(0),
        }
    }

    #[test]
    fn the_version_selector_accepts_any_version_when_it_tracks_the_latest() {
        // Arrange
        let selector = ProfileVersionSelector::default();

        // Act
        let accepts = selector.accepts(7);
        let pinned = selector.pinned();

        // Assert
        assert_eq!(selector, ProfileVersionSelector::LatestAtAdmission);
        assert!(accepts);
        assert_eq!(pinned, None);
    }

    #[test]
    fn a_pinned_version_selector_accepts_only_its_own_version() {
        // Arrange
        let selector = ProfileVersionSelector::Pinned(4);

        // Act
        let exact = selector.accepts(4);
        let other = selector.accepts(5);

        // Assert
        assert!(exact);
        assert!(!other);
        assert_eq!(selector.pinned(), Some(4));
    }

    #[test]
    fn the_version_selector_round_trips_through_its_tagged_json_form() {
        // Arrange
        let selector = ProfileVersionSelector::Pinned(2);

        // Act
        let encoded = serde_json::to_value(&selector).expect("serialize");
        let decoded: ProfileVersionSelector =
            serde_json::from_value(encoded.clone()).expect("deserialize");

        // Assert
        assert_eq!(encoded, json!({"kind": "pinned", "value": 2}));
        assert_eq!(decoded, selector);
    }

    #[test]
    fn the_selector_constructors_build_the_latest_and_the_pinned_forms() {
        // Arrange
        let id = "http";

        // Act
        let latest = ProfileSelector::new(id);
        let pinned = ProfileSelector::pinned(id, 9).with_namespace("prod");

        // Assert
        assert_eq!(latest.version, ProfileVersionSelector::LatestAtAdmission);
        assert_eq!(latest.namespace, None);
        assert_eq!(pinned.version, ProfileVersionSelector::Pinned(9));
        assert_eq!(pinned.namespace.as_deref(), Some("prod"));
    }

    #[test]
    fn the_selector_rejects_a_blank_profile_id() {
        // Arrange
        let blank = ProfileSelector::new("   ");
        let named = ProfileSelector::new("http");

        // Act
        let blank_result = blank.validate();
        let named_result = named.validate();

        // Assert
        assert!(blank_result.is_err());
        assert!(named_result.is_ok());
    }

    #[test]
    fn the_selector_canonical_form_reports_the_pinned_or_latest_version() {
        // Arrange
        let latest = ProfileSelector::new("http");
        let pinned = ProfileSelector::pinned("http", 9);

        // Act
        let latest_text = latest.canonical();
        let pinned_text = pinned.canonical();

        // Assert
        assert_eq!(latest_text, "http@latest");
        assert_eq!(pinned_text, "http@9");
    }

    #[test]
    fn the_selector_round_trips_through_json_and_rejects_unknown_fields() {
        // Arrange
        let selector = ProfileSelector::pinned("http", 1);

        // Act
        let encoded = serde_json::to_value(&selector).expect("serialize");
        let decoded: ProfileSelector =
            serde_json::from_value(encoded.clone()).expect("deserialize");
        let unknown =
            serde_json::from_value::<ProfileSelector>(json!({"profileId": "x", "nope": 1}));

        // Assert
        assert!(encoded.get("namespace").is_none());
        assert_eq!(decoded, selector);
        assert!(unknown.is_err());
    }

    #[test]
    fn the_profile_scope_canonical_form_appends_the_namespace_when_present() {
        // Arrange
        let tenant_only = ProfileScope::new("acme", None);
        let with_namespace = ProfileScope::new("acme", Some("prod".into()));

        // Act
        let tenant_text = tenant_only.canonical();
        let namespaced_text = with_namespace.canonical();

        // Assert
        assert_eq!(tenant_text, "acme");
        assert_eq!(namespaced_text, "acme:prod");
    }

    #[test]
    fn the_effective_profile_reference_renders_its_canonical_identity() {
        // Arrange
        let reference = profile_ref();

        // Act
        let canonical = reference.canonical();

        // Assert
        assert_eq!(canonical, "http@3#acme:prod");
    }

    #[test]
    fn a_versioned_secret_is_required_by_default_and_carries_a_redaction_id() {
        // Arrange
        let secret = VersionedSecretRef::new("token", "AUTH", 2).expect("test secret reference");

        // Act
        let optional = secret.clone().optional();

        // Assert
        assert!(secret.required);
        assert!(!optional.required);
        assert_eq!(secret.version, SecretVersionSelector::Pinned(2));
        assert!(secret.redaction_id.starts_with("sha256:"));
    }

    #[test]
    fn the_redaction_id_changes_with_the_secret_identity() {
        // Arrange
        let first = VersionedSecretRef::new("token", "AUTH", 1).expect("test secret reference");

        // Act
        let same = VersionedSecretRef::new("token", "OTHER", 1).expect("test secret reference");
        let different_version =
            VersionedSecretRef::new("token", "AUTH", 2).expect("test secret reference");

        // Assert
        assert_eq!(first.redaction_id, same.redaction_id);
        assert_ne!(first.redaction_id, different_version.redaction_id);
    }

    #[test]
    fn every_profile_level_renders_its_wire_name() {
        // Arrange
        let levels = [
            ProfileLevel::Global,
            ProfileLevel::Tenant,
            ProfileLevel::Workspace,
            ProfileLevel::Workflow,
            ProfileLevel::Trigger,
        ];

        // Act
        let names: Vec<&str> = levels.iter().map(|level| level.as_str()).collect();

        // Assert
        assert_eq!(
            names,
            vec!["global", "tenant", "workspace", "workflow", "trigger"]
        );
        assert_eq!(
            serde_json::to_value(ProfileLevel::Workspace).expect("serialize"),
            json!("workspace")
        );
    }

    #[test]
    fn the_profile_levels_are_ordered_from_global_to_trigger() {
        // Arrange
        let mut levels = vec![
            ProfileLevel::Trigger,
            ProfileLevel::Global,
            ProfileLevel::Workflow,
        ];

        // Act
        levels.sort();

        // Assert
        assert_eq!(
            levels,
            vec![
                ProfileLevel::Global,
                ProfileLevel::Workflow,
                ProfileLevel::Trigger
            ]
        );
    }

    #[test]
    fn provenance_reports_its_profile_and_version_as_a_key() {
        // Arrange
        let provenance = ProfileProvenance::new(ProfileLevel::Workflow, "http", 5);

        // Act
        let key = provenance.key();

        // Assert
        assert_eq!(key, ("http", 5));
        assert_eq!(provenance.level, ProfileLevel::Workflow);
    }

    #[test]
    fn the_binding_identity_fingerprint_is_stable_and_sensitive_to_configuration() {
        // Arrange
        let binding = binding();
        let other = RuntimeProfileBinding {
            config_fingerprint: "sha256:other".into(),
            ..binding.clone()
        };

        // Act
        let first = binding.identity_fingerprint().expect("binding identity");
        let second = binding.identity_fingerprint().expect("binding identity");
        let different = other.identity_fingerprint().expect("binding identity");

        // Assert
        assert_eq!(first, second);
        assert_ne!(first, different);
        assert!(first.starts_with("sha256:"));
    }

    #[test]
    fn the_binding_indexes_its_secrets_by_target_name() {
        // Arrange
        let binding = binding();

        // Act
        let targets: Vec<&str> = binding.target_names().collect();
        let found = binding.secret_for_target("AUTH");
        let missing = binding.secret_for_target("NOPE");

        // Assert
        assert_eq!(targets, vec!["AUTH"]);
        assert_eq!(found.map(|secret| secret.secret_id.as_str()), Some("token"));
        assert!(missing.is_none());
    }

    #[test]
    fn the_binding_round_trips_through_json_and_omits_its_empty_collections() {
        // Arrange
        let full = binding();
        let empty = RuntimeProfileBinding {
            secret_refs: Vec::new(),
            capabilities: RuntimeCapabilitySet::default(),
            provenance: Vec::new(),
            ..binding()
        };

        // Act
        let encoded = serde_json::to_value(&full).expect("serialize");
        let decoded: RuntimeProfileBinding = serde_json::from_value(encoded).expect("deserialize");
        let encoded_empty = serde_json::to_value(&empty).expect("serialize");

        // Assert
        assert_eq!(decoded, full);
        assert!(encoded_empty.get("secretRefs").is_none());
        assert!(encoded_empty.get("capabilities").is_none());
        assert!(encoded_empty.get("provenance").is_none());
    }

    #[test]
    fn the_default_binding_is_serializable_and_comparable() {
        // Arrange
        let binding = RuntimeProfileBinding::default();

        // Act
        let encoded = serde_json::to_value(&binding).expect("serialize");
        let decoded: RuntimeProfileBinding = serde_json::from_value(encoded).expect("deserialize");

        // Assert
        assert_eq!(decoded, binding);
        assert_eq!(binding.effective, RuntimeProfileRef::default());
        assert_eq!(binding.requested.profile_id, "");
    }
}
