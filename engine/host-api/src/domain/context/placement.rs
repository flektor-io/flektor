use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{Display, Formatter, Result as FmtResult};

use crate::domain::context::Scope;
use crate::domain::deployment::DeploymentBuild;
use crate::domain::error::CoreError;
use crate::domain::utils::{Component, ENGINE_SEMANTICS_VERSION, VersionRange};

pub const MAX_CAPABILITY_BYTES: usize = 64;
pub const MAX_WORKER_ID_BYTES: usize = 128;
pub const MAX_CAPACITY_CLASS_BYTES: usize = 64;
pub const MAX_SELECTOR_LABELS: usize = 64;
pub const MAX_SELECTOR_CAPABILITIES: usize = 64;
pub const MAX_WORKER_LABELS: usize = 128;
pub const MAX_WORKER_CAPABILITIES: usize = 64;
pub const MAX_WORKER_PORTS: usize = 256;
pub const MAX_ENGINE_INSTANCE_ID_BYTES: usize = 256;

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Capability(String);

impl Capability {
    pub fn new(value: impl Into<String>) -> Result<Self, CoreError> {
        let value = value.into();
        Component::validate_bounded(&value, "capability", MAX_CAPABILITY_BYTES)?;
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Display for Capability {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter.write_str(&self.0)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum WorkerState {
    #[default]
    Active,
    Draining,
    Unavailable,
    Stale,
}

impl WorkerState {
    pub fn is_eligible(self) -> bool {
        matches!(self, Self::Active)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Locality {
    Local,
    Remote,
    #[default]
    Any,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkerDescriptor {
    pub worker_id: String,
    pub generation: u64,
    #[serde(default)]
    pub build_id: String,
    #[serde(default)]
    pub available_slots: u32,
    #[serde(default)]
    pub active_leases: u32,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    #[serde(default)]
    pub capabilities: BTreeSet<Capability>,
    #[serde(default)]
    pub ports: BTreeSet<String>,
    #[serde(default)]
    pub protocol_range: VersionRange,
    #[serde(default)]
    pub scopes: BTreeSet<Scope>,
    #[serde(default = "default_capacity_class")]
    pub capacity_class: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub engine_instance_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub engine_epoch: Option<u64>,
    pub last_observed_at: DateTime<Utc>,
    #[serde(default)]
    pub state: WorkerState,
}

#[derive(Clone, Debug, PartialEq)]
pub struct WorkerPage {
    pub items: Vec<WorkerDescriptor>,
    pub next_page_token: Option<String>,
    pub deployment_builds: Vec<DeploymentBuild>,
}

impl WorkerPage {
    #[must_use]
    pub fn new(items: Vec<WorkerDescriptor>, next_page_token: Option<String>) -> Self {
        Self {
            items,
            next_page_token,
            deployment_builds: Vec::new(),
        }
    }
}

fn default_capacity_class() -> String {
    "default".into()
}

impl WorkerDescriptor {
    pub fn effective_slots(&self, maximum: u32) -> u32 {
        self.available_slots.min(maximum)
    }

    pub fn validate(&self) -> Result<(), CoreError> {
        Component::validate_bounded(&self.worker_id, "worker_id", MAX_WORKER_ID_BYTES)?;
        Component::validate_bounded(
            &self.capacity_class,
            "capacity_class",
            MAX_CAPACITY_CLASS_BYTES,
        )?;
        match (self.engine_instance_id.as_deref(), self.engine_epoch) {
            (Some(instance_id), Some(epoch)) => {
                Component::validate_bounded(
                    instance_id,
                    "engine_instance_id",
                    MAX_ENGINE_INSTANCE_ID_BYTES,
                )?;
                if epoch == 0 {
                    return Err(CoreError::InvalidFencing);
                }
            }
            (None, None) => {}
            _ => return Err(CoreError::InvalidFencing),
        }
        if self.labels.len() > MAX_WORKER_LABELS {
            return Err(CoreError::InvalidCommand {
                reason: "worker has too many labels".into(),
            });
        }
        if self.capabilities.len() > MAX_WORKER_CAPABILITIES {
            return Err(CoreError::InvalidCommand {
                reason: "worker has too many capabilities".into(),
            });
        }
        if self.ports.len() > MAX_WORKER_PORTS {
            return Err(CoreError::InvalidCommand {
                reason: "worker has too many ports".into(),
            });
        }
        for port in &self.ports {
            Component::validate_bounded(port, "worker port", 128)?;
        }
        for (key, value) in &self.labels {
            if key.trim().is_empty() {
                return Err(CoreError::InvalidCommand {
                    reason: "worker label keys must not be empty".into(),
                });
            }
            if value.trim().is_empty() {
                return Err(CoreError::InvalidCommand {
                    reason: "worker label values must not be empty".into(),
                });
            }
        }
        Ok(())
    }

    pub fn observed(mut self, at: DateTime<Utc>) -> Self {
        self.last_observed_at = at;
        self
    }

    pub fn with_state(mut self, state: WorkerState) -> Self {
        self.state = state;
        self
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkerSelector {
    #[serde(default)]
    pub required_labels: BTreeMap<String, String>,
    #[serde(default)]
    pub required_capabilities: BTreeSet<Capability>,
    #[serde(default)]
    pub required_ports: BTreeSet<String>,
    #[serde(default)]
    pub forbidden_labels: Option<BTreeMap<String, String>>,
    #[serde(default)]
    pub scope: Option<Scope>,
    #[serde(default)]
    pub locality: Locality,
}

impl WorkerSelector {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.required_labels.len() > MAX_SELECTOR_LABELS {
            return Err(CoreError::InvalidCommand {
                reason: "selector has too many required labels".into(),
            });
        }
        if self.required_capabilities.len() > MAX_SELECTOR_CAPABILITIES {
            return Err(CoreError::InvalidCommand {
                reason: "selector has too many required capabilities".into(),
            });
        }
        if self.required_ports.len() > MAX_SELECTOR_CAPABILITIES {
            return Err(CoreError::InvalidCommand {
                reason: "selector has too many required ports".into(),
            });
        }
        for port in &self.required_ports {
            Component::validate_bounded(port, "required port", 128)?;
        }
        if let Some(forbidden) = &self.forbidden_labels
            && forbidden.len() > MAX_SELECTOR_LABELS
        {
            return Err(CoreError::InvalidCommand {
                reason: "selector has too many forbidden labels".into(),
            });
        }
        for (key, value) in &self.required_labels {
            if key.trim().is_empty() || value.trim().is_empty() {
                return Err(CoreError::InvalidCommand {
                    reason: "selector required labels must have non-empty keys and values".into(),
                });
            }
        }
        for (key, value) in self.forbidden_labels.iter().flatten() {
            if key.trim().is_empty() || value.trim().is_empty() {
                return Err(CoreError::InvalidCommand {
                    reason: "selector forbidden labels must have non-empty keys and values".into(),
                });
            }
        }
        Ok(())
    }

    pub fn is_permissive(&self) -> bool {
        self.required_labels.is_empty()
            && self.required_capabilities.is_empty()
            && self.required_ports.is_empty()
            && self
                .forbidden_labels
                .as_ref()
                .is_none_or(BTreeMap::is_empty)
            && self.scope.is_none()
            && self.locality == Locality::Any
    }

    pub fn fingerprint(&self) -> SelectorFingerprint {
        // Selector identity is derived from the serialized selector rather than
        // iteration order of hash-based collections. The resulting digest is
        // safe to use as a stable scheduling/cache key.
        let canonical = serde_json::to_value(self).unwrap_or(serde_json::Value::Null);
        let mut hasher = Sha256::new();
        hasher.update(canonical.to_string().as_bytes());
        SelectorFingerprint(format!(
            "sha256:{}",
            WorkerSelector::hex_sha(hasher.finalize().into())
        ))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SelectorFingerprint(String);

impl SelectorFingerprint {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Display for SelectorFingerprint {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter.write_str(&self.0)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MatchResult {
    pub matched: bool,
    pub missing_labels: BTreeSet<String>,
    pub missing_capabilities: BTreeSet<Capability>,
    pub missing_ports: BTreeSet<String>,
    pub incompatible_protocol: bool,
    pub rejected_by_forbidden_label: bool,
    pub out_of_scope: bool,
}

impl MatchResult {
    pub fn reject(field: RejectField) -> Self {
        Self {
            matched: false,
            incompatible_protocol: field == RejectField::Protocol,
            out_of_scope: field == RejectField::Scope,
            ..Self::default()
        }
    }

    pub fn missing(&self) -> (BTreeSet<String>, BTreeSet<Capability>) {
        (
            self.missing_labels.clone(),
            self.missing_capabilities.clone(),
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RejectField {
    Protocol,
    Scope,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NoMatchingWorker {
    pub selector_fingerprint: SelectorFingerprint,
    pub missing_labels: BTreeSet<String>,
    pub missing_capabilities: BTreeSet<Capability>,
    pub observed_at: DateTime<Utc>,
}

impl WorkerSelector {
    pub fn match_selector(selector: &WorkerSelector, worker: &WorkerDescriptor) -> MatchResult {
        // Non-active workers are never eligible, even when all capability and
        // label predicates would otherwise match.
        if worker.state != WorkerState::Active {
            return MatchResult::default();
        }
        let mut missing_labels = BTreeSet::new();
        for (key, value) in &selector.required_labels {
            if worker.labels.get(key) != Some(value) {
                missing_labels.insert(key.clone());
            }
        }
        let mut missing_capabilities = BTreeSet::new();
        for capability in &selector.required_capabilities {
            if !worker.capabilities.contains(capability) {
                missing_capabilities.insert(capability.clone());
            }
        }
        let missing_ports = selector
            .required_ports
            .iter()
            .filter(|port| !worker.ports.contains(*port))
            .cloned()
            .collect::<BTreeSet<_>>();
        let rejected_by_forbidden_label = selector
            .forbidden_labels
            .iter()
            .flatten()
            .any(|(key, value)| worker.labels.get(key) == Some(value));
        let out_of_scope = selector
            .scope
            .as_ref()
            .is_some_and(|scope| !worker.scopes.contains(scope));
        let compatible_protocol = worker.protocol_range.contains(ENGINE_SEMANTICS_VERSION);
        let incompatible_protocol = !compatible_protocol;
        let matched = missing_labels.is_empty()
            && missing_capabilities.is_empty()
            && missing_ports.is_empty()
            && !rejected_by_forbidden_label
            && !out_of_scope
            && !incompatible_protocol;
        MatchResult {
            matched,
            missing_labels,
            missing_capabilities,
            missing_ports,
            incompatible_protocol,
            rejected_by_forbidden_label,
            out_of_scope,
        }
    }

    pub fn first_compatible<'a>(
        selector: &WorkerSelector,
        workers: impl IntoIterator<Item = &'a WorkerDescriptor>,
    ) -> Option<(&'a WorkerDescriptor, MatchResult)> {
        let mut aggregated = MatchResult::default();
        let mut candidate = None;
        for worker in workers {
            let result = WorkerSelector::match_selector(selector, worker);
            aggregated
                .missing_labels
                .extend(result.missing_labels.iter().cloned());
            aggregated
                .missing_capabilities
                .extend(result.missing_capabilities.iter().cloned());
            if candidate.is_none() && result.matched {
                candidate = Some(worker);
            }
        }
        candidate.map(|worker| (worker, aggregated))
    }

    fn hex_sha(bytes: [u8; 32]) -> String {
        bytes.iter().map(|byte| format!("{byte:02x}")).collect()
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::context::{
        BTreeMap, BTreeSet, Capability, CoreError, DateTime, Locality, MAX_CAPABILITY_BYTES,
        MAX_SELECTOR_CAPABILITIES, MAX_SELECTOR_LABELS, MAX_WORKER_CAPABILITIES, MAX_WORKER_LABELS,
        MatchResult, NoMatchingWorker, RejectField, Scope, Utc, WorkerDescriptor, WorkerSelector,
        WorkerState,
    };
    use crate::domain::utils::{Version, VersionRange};

    use serde_json::json;

    fn at(seconds: i64) -> DateTime<Utc> {
        DateTime::<Utc>::from_timestamp(seconds, 0).expect("valid timestamp")
    }

    fn capability(name: &str) -> Capability {
        Capability::new(name).expect("valid capability")
    }

    fn worker() -> WorkerDescriptor {
        WorkerDescriptor {
            worker_id: "worker-1".into(),
            generation: 1,
            build_id: "build-1".into(),
            available_slots: 8,
            active_leases: 2,
            labels: BTreeMap::from([("zone".to_string(), "eu".to_string())]),
            capabilities: BTreeSet::from([capability("http")]),
            ports: BTreeSet::new(),
            protocol_range: VersionRange::default(),
            scopes: BTreeSet::from([Scope::new("tenant").expect("valid scope")]),
            capacity_class: "default".into(),
            engine_instance_id: None,
            engine_epoch: None,
            last_observed_at: at(0),
            state: WorkerState::Active,
        }
    }

    #[test]
    fn declared_slots_are_clamped_to_the_host_cap() {
        // Arrange
        let descriptor = worker();

        // Act
        let effective = descriptor.effective_slots(4);

        // Assert
        assert_eq!(effective, 4);
        assert_eq!(descriptor.effective_slots(16), 8);
    }

    #[test]
    fn a_selector_label_without_a_key_or_a_value_is_rejected() {
        // Arrange
        let blank_required = WorkerSelector {
            required_labels: BTreeMap::from([(" ".to_string(), "eu".to_string())]),
            ..WorkerSelector::default()
        };
        let blank_forbidden = WorkerSelector {
            forbidden_labels: Some(BTreeMap::from([("region".to_string(), " ".to_string())])),
            ..WorkerSelector::default()
        };
        let valid = WorkerSelector {
            required_labels: BTreeMap::from([("region".to_string(), "eu".to_string())]),
            forbidden_labels: Some(BTreeMap::from([("tier".to_string(), "spot".to_string())])),
            ..WorkerSelector::default()
        };

        // Act
        let required_result = blank_required.validate();
        let forbidden_result = blank_forbidden.validate();
        let valid_result = valid.validate();

        // Assert
        assert!(required_result.is_err());
        assert!(forbidden_result.is_err());
        assert!(valid_result.is_ok());
    }

    #[test]
    fn a_capability_is_bounded_and_renders_as_its_text() {
        // Arrange
        let raw = "http";

        // Act
        let value = capability(raw);
        let too_long = Capability::new("x".repeat(MAX_CAPABILITY_BYTES + 1));

        // Assert
        assert_eq!(value.as_str(), raw);
        assert_eq!(value.to_string(), raw);
        assert!(too_long.is_err());
    }

    #[test]
    fn only_the_active_worker_state_is_eligible() {
        // Arrange
        let states = [
            WorkerState::Active,
            WorkerState::Draining,
            WorkerState::Unavailable,
            WorkerState::Stale,
        ];

        // Act
        let eligible: Vec<bool> = states.iter().map(|state| state.is_eligible()).collect();

        // Assert
        assert_eq!(eligible, vec![true, false, false, false]);
        assert_eq!(WorkerState::default(), WorkerState::Active);
    }

    #[test]
    fn the_default_locality_is_any() {
        // Arrange
        let locality = Locality::default();

        // Act
        let encoded = serde_json::to_value(locality).expect("serialize");

        // Assert
        assert_eq!(locality, Locality::Any);
        assert_eq!(encoded, json!("any"));
    }

    #[test]
    fn a_well_formed_worker_validates() {
        // Arrange
        let descriptor = worker();

        // Act
        let result = descriptor.validate();

        // Assert
        assert!(result.is_ok());
    }

    #[test]
    fn worker_engine_identity_requires_a_complete_nonzero_epoch() {
        // Arrange
        let missing_epoch = WorkerDescriptor {
            engine_instance_id: Some("engine-1/boot-1".into()),
            ..worker()
        };
        let missing_instance = WorkerDescriptor {
            engine_epoch: Some(1),
            ..worker()
        };
        let zero_epoch = WorkerDescriptor {
            engine_instance_id: Some("engine-1/boot-1".into()),
            engine_epoch: Some(0),
            ..worker()
        };

        // Act
        let missing_epoch_result = missing_epoch.validate();
        let missing_instance_result = missing_instance.validate();
        let zero_epoch_result = zero_epoch.validate();

        // Assert
        assert!(matches!(
            missing_epoch_result,
            Err(CoreError::InvalidFencing)
        ));
        assert!(matches!(
            missing_instance_result,
            Err(CoreError::InvalidFencing)
        ));
        assert!(matches!(zero_epoch_result, Err(CoreError::InvalidFencing)));
    }

    #[test]
    fn a_worker_with_a_blank_id_or_capacity_class_is_rejected() {
        // Arrange
        let blank_id = WorkerDescriptor {
            worker_id: "  ".into(),
            ..worker()
        };
        let blank_class = WorkerDescriptor {
            capacity_class: "  ".into(),
            ..worker()
        };

        // Act
        let id_result = blank_id.validate();
        let class_result = blank_class.validate();

        // Assert
        assert!(id_result.is_err());
        assert!(class_result.is_err());
    }

    #[test]
    fn a_worker_over_the_label_or_capability_limit_is_rejected() {
        // Arrange
        let many_labels = WorkerDescriptor {
            labels: (0..=MAX_WORKER_LABELS)
                .map(|index| (format!("k{index}"), "v".to_string()))
                .collect(),
            ..worker()
        };
        let many_capabilities = WorkerDescriptor {
            capabilities: (0..=MAX_WORKER_CAPABILITIES)
                .map(|index| capability(&format!("c{index}")))
                .collect(),
            ..worker()
        };

        // Act
        let labels_result = many_labels.validate();
        let capabilities_result = many_capabilities.validate();

        // Assert
        assert!(labels_result.is_err());
        assert!(capabilities_result.is_err());
    }

    #[test]
    fn a_worker_with_a_blank_label_key_or_value_is_rejected() {
        // Arrange
        let blank_key = WorkerDescriptor {
            labels: BTreeMap::from([("  ".to_string(), "eu".to_string())]),
            ..worker()
        };
        let blank_value = WorkerDescriptor {
            labels: BTreeMap::from([("zone".to_string(), "  ".to_string())]),
            ..worker()
        };

        // Act
        let key_result = blank_key.validate();
        let value_result = blank_value.validate();

        // Assert
        assert!(key_result.is_err());
        assert!(value_result.is_err());
    }

    #[test]
    fn the_builders_replace_the_observation_time_and_the_state() {
        // Arrange
        let descriptor = worker();

        // Act
        let updated = descriptor
            .observed(at(90))
            .with_state(WorkerState::Draining);

        // Assert
        assert_eq!(updated.last_observed_at, at(90));
        assert_eq!(updated.state, WorkerState::Draining);
    }

    #[test]
    fn a_worker_round_trips_through_json_and_defaults_the_capacity_class() {
        // Arrange
        let descriptor = worker();

        // Act
        let encoded = serde_json::to_value(&descriptor).expect("serialize");
        let decoded: WorkerDescriptor =
            serde_json::from_value(encoded.clone()).expect("deserialize");
        let minimal: WorkerDescriptor = serde_json::from_value(json!({
            "workerId": "w",
            "generation": 0,
            "lastObservedAt": "1970-01-01T00:00:00Z"
        }))
        .expect("defaults apply");
        let unknown = serde_json::from_value::<WorkerDescriptor>(json!({
            "workerId": "w",
            "generation": 0,
            "lastObservedAt": "1970-01-01T00:00:00Z",
            "extra": 1
        }));

        // Assert
        assert_eq!(decoded, descriptor);
        assert_eq!(minimal.capacity_class, "default");
        assert_eq!(minimal.state, WorkerState::Active);
        assert!(unknown.is_err());
    }

    #[test]
    fn an_empty_selector_is_permissive_and_validates() {
        // Arrange
        let selector = WorkerSelector::default();

        // Act
        let permissive = selector.is_permissive();
        let result = selector.validate();

        // Assert
        assert!(permissive);
        assert!(result.is_ok());
    }

    #[test]
    fn any_declared_constraint_makes_the_selector_non_permissive() {
        // Arrange
        let with_label = WorkerSelector {
            required_labels: BTreeMap::from([("zone".to_string(), "eu".to_string())]),
            ..WorkerSelector::default()
        };
        let with_capability = WorkerSelector {
            required_capabilities: BTreeSet::from([capability("http")]),
            ..WorkerSelector::default()
        };
        let with_forbidden = WorkerSelector {
            forbidden_labels: Some(BTreeMap::from([("zone".to_string(), "us".to_string())])),
            ..WorkerSelector::default()
        };
        let with_scope = WorkerSelector {
            scope: Some(Scope::new("tenant").expect("valid scope")),
            ..WorkerSelector::default()
        };
        let with_locality = WorkerSelector {
            locality: Locality::Local,
            ..WorkerSelector::default()
        };

        // Act
        let permissive: Vec<bool> = [
            &with_label,
            &with_capability,
            &with_forbidden,
            &with_scope,
            &with_locality,
        ]
        .iter()
        .map(|selector| selector.is_permissive())
        .collect();

        // Assert
        assert_eq!(permissive, vec![false; 5]);
    }

    #[test]
    fn an_empty_forbidden_map_keeps_the_selector_permissive() {
        // Arrange
        let selector = WorkerSelector {
            forbidden_labels: Some(BTreeMap::new()),
            ..WorkerSelector::default()
        };

        // Act
        let permissive = selector.is_permissive();

        // Assert
        assert!(permissive);
    }

    #[test]
    fn a_selector_over_its_limits_or_with_blank_labels_is_rejected() {
        // Arrange
        let many_labels = WorkerSelector {
            required_labels: (0..=MAX_SELECTOR_LABELS)
                .map(|index| (format!("k{index}"), "v".to_string()))
                .collect(),
            ..WorkerSelector::default()
        };
        let many_capabilities = WorkerSelector {
            required_capabilities: (0..=MAX_SELECTOR_CAPABILITIES)
                .map(|index| capability(&format!("c{index}")))
                .collect(),
            ..WorkerSelector::default()
        };
        let many_forbidden = WorkerSelector {
            forbidden_labels: Some(
                (0..=MAX_SELECTOR_LABELS)
                    .map(|index| (format!("k{index}"), "v".to_string()))
                    .collect(),
            ),
            ..WorkerSelector::default()
        };
        let blank_required = WorkerSelector {
            required_labels: BTreeMap::from([("  ".to_string(), "v".to_string())]),
            ..WorkerSelector::default()
        };
        let blank_forbidden = WorkerSelector {
            forbidden_labels: Some(BTreeMap::from([("k".to_string(), "  ".to_string())])),
            ..WorkerSelector::default()
        };

        // Act
        let results: Vec<Result<(), CoreError>> = [
            &many_labels,
            &many_capabilities,
            &many_forbidden,
            &blank_required,
            &blank_forbidden,
        ]
        .iter()
        .map(|selector| selector.validate())
        .collect();

        // Assert
        assert!(results.iter().all(Result::is_err));
    }

    #[test]
    fn the_selector_fingerprint_is_stable_and_prefixed() {
        // Arrange
        let selector = WorkerSelector {
            required_labels: BTreeMap::from([("zone".to_string(), "eu".to_string())]),
            ..WorkerSelector::default()
        };
        let other = WorkerSelector::default();

        // Act
        let first = selector.fingerprint();
        let second = selector.fingerprint();
        let different = other.fingerprint();

        // Assert
        assert_eq!(first, second);
        assert_ne!(first, different);
        assert!(first.as_str().starts_with("sha256:"));
        assert_eq!(first.to_string(), first.as_str());
    }

    #[test]
    fn a_matching_worker_reports_no_missing_requirements() {
        // Arrange
        let selector = WorkerSelector {
            required_labels: BTreeMap::from([("zone".to_string(), "eu".to_string())]),
            required_capabilities: BTreeSet::from([capability("http")]),
            scope: Some(Scope::new("tenant").expect("valid scope")),
            ..WorkerSelector::default()
        };

        // Act
        let result = WorkerSelector::match_selector(&selector, &worker());

        // Assert
        assert!(result.matched);
        assert_eq!(result.missing(), (BTreeSet::new(), BTreeSet::new()));
        assert!(!result.incompatible_protocol);
    }

    #[test]
    fn a_non_active_worker_never_matches() {
        // Arrange
        let selector = WorkerSelector::default();
        let draining = worker().with_state(WorkerState::Draining);

        // Act
        let result = WorkerSelector::match_selector(&selector, &draining);

        // Assert
        assert_eq!(result, MatchResult::default());
    }

    #[test]
    fn the_match_result_reports_every_reason_a_worker_was_rejected() {
        // Arrange
        let selector = WorkerSelector {
            required_labels: BTreeMap::from([("zone".to_string(), "us".to_string())]),
            required_capabilities: BTreeSet::from([capability("sql")]),
            forbidden_labels: Some(BTreeMap::from([("zone".to_string(), "eu".to_string())])),
            scope: Some(Scope::new("other").expect("valid scope")),
            ..WorkerSelector::default()
        };

        // Act
        let result = WorkerSelector::match_selector(&selector, &worker());

        // Assert
        assert!(!result.matched);
        assert!(result.missing_labels.contains("zone"));
        assert!(result.missing_capabilities.contains(&capability("sql")));
        assert!(result.rejected_by_forbidden_label);
        assert!(result.out_of_scope);
    }

    #[test]
    fn a_worker_outside_the_engine_protocol_range_is_incompatible() {
        // Arrange
        let selector = WorkerSelector::default();
        let stale_protocol = WorkerDescriptor {
            protocol_range: VersionRange::new(Version::new(9, 0, 0), Version::new(9, 1, 0)),
            ..worker()
        };

        // Act
        let result = WorkerSelector::match_selector(&selector, &stale_protocol);

        // Assert
        assert!(!result.matched);
        assert!(result.incompatible_protocol);
    }

    #[test]
    fn first_compatible_returns_the_first_match_and_aggregates_what_was_missing() {
        // Arrange
        let selector = WorkerSelector {
            required_capabilities: BTreeSet::from([capability("http")]),
            ..WorkerSelector::default()
        };
        let without = WorkerDescriptor {
            worker_id: "worker-0".into(),
            capabilities: BTreeSet::new(),
            ..worker()
        };
        let workers = [without, worker()];

        // Act
        let found = WorkerSelector::first_compatible(&selector, workers.iter());

        // Assert
        let (chosen, aggregated) = found.expect("a compatible worker");
        assert_eq!(chosen.worker_id, "worker-1");
        assert!(
            aggregated
                .missing_capabilities
                .contains(&capability("http"))
        );
    }

    #[test]
    fn first_compatible_returns_none_when_nothing_matches() {
        // Arrange
        let selector = WorkerSelector {
            required_capabilities: BTreeSet::from([capability("sql")]),
            ..WorkerSelector::default()
        };
        let workers = [worker()];

        // Act
        let found = WorkerSelector::first_compatible(&selector, workers.iter());

        // Assert
        assert!(found.is_none());
    }

    #[test]
    fn a_rejection_records_the_field_that_caused_it() {
        // Arrange
        let protocol = MatchResult::reject(RejectField::Protocol);
        let scope = MatchResult::reject(RejectField::Scope);

        // Act
        let protocol_flag = protocol.incompatible_protocol;
        let scope_flag = scope.out_of_scope;

        // Assert
        assert!(protocol_flag);
        assert!(!protocol.out_of_scope);
        assert!(scope_flag);
        assert!(!scope.incompatible_protocol);
        assert_ne!(RejectField::Protocol, RejectField::Scope);
    }

    #[test]
    fn no_matching_worker_round_trips_through_json() {
        // Arrange
        let report = NoMatchingWorker {
            selector_fingerprint: WorkerSelector::default().fingerprint(),
            missing_labels: BTreeSet::from(["zone".to_string()]),
            missing_capabilities: BTreeSet::from([capability("sql")]),
            observed_at: at(10),
        };

        // Act
        let encoded = serde_json::to_value(&report).expect("serialize");
        let decoded: NoMatchingWorker = serde_json::from_value(encoded).expect("deserialize");

        // Assert
        assert_eq!(decoded, report);
    }

    #[test]
    fn a_selector_round_trips_through_json_and_rejects_unknown_fields() {
        // Arrange
        let selector = WorkerSelector {
            required_labels: BTreeMap::from([("zone".to_string(), "eu".to_string())]),
            locality: Locality::Remote,
            ..WorkerSelector::default()
        };

        // Act
        let encoded = serde_json::to_value(&selector).expect("serialize");
        let decoded: WorkerSelector = serde_json::from_value(encoded).expect("deserialize");
        let unknown = serde_json::from_value::<WorkerSelector>(json!({"nope": 1}));

        // Assert
        assert_eq!(decoded, selector);
        assert!(unknown.is_err());
    }
}
