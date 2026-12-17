//! Durable worker deployment identities and deterministic start selection.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

use crate::domain::context::{Capability, ProductScope};
use crate::domain::error::CoreError;
use crate::domain::utils::{Component, VersionRange};

pub const DEFAULT_MAX_ACTIVE_BUILDS_PER_DEPLOYMENT: usize = 16;
pub const DEFAULT_MAX_OBSERVABLE_WORKERS_PER_HOST: usize = 10_000;
pub const MAX_DEPLOYMENT_NAME_BYTES: usize = 128;
pub const MAX_DEPLOYMENT_WORKFLOWS: usize = 1_024;
pub const MAX_ROLLOUT_BUILDS: usize = DEFAULT_MAX_ACTIVE_BUILDS_PER_DEPLOYMENT;
pub const ROLLOUT_BUCKETS: u16 = 10_000;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeploymentId {
    pub scope: ProductScope,
    pub name: String,
}

impl DeploymentId {
    pub fn new(scope: ProductScope, name: impl Into<String>) -> Result<Self, CoreError> {
        let deployment = Self {
            scope,
            name: name.into(),
        };
        deployment.validate()?;
        Ok(deployment)
    }

    pub fn validate(&self) -> Result<(), CoreError> {
        self.scope.validate()?;
        Component::validate_bounded(&self.name, "deployment name", MAX_DEPLOYMENT_NAME_BYTES)
    }

    pub fn canonical_key(&self) -> String {
        format!("{}:{}", self.scope.canonical_key(), self.name)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BuildState {
    Registered,
    Ready,
    Draining,
    Retired,
}

impl BuildState {
    pub fn can_transition_to(self, next: Self) -> bool {
        matches!(
            (self, next),
            (Self::Registered, Self::Ready)
                | (Self::Ready, Self::Draining)
                | (Self::Draining, Self::Ready | Self::Retired)
        )
    }

    pub const fn is_mutable_target(self) -> bool {
        matches!(self, Self::Ready | Self::Draining | Self::Retired)
    }

    pub const fn accepts_new_starts(self) -> bool {
        matches!(self, Self::Ready)
    }

    pub const fn counts_as_active(self) -> bool {
        matches!(self, Self::Registered | Self::Ready | Self::Draining)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SupportedWorkflow {
    pub workflow_id: String,
    pub version: String,
    pub manifest_digest: String,
}

impl SupportedWorkflow {
    pub fn validate(&self) -> Result<(), CoreError> {
        Component::validate_bounded(&self.workflow_id, "workflow id", 256)?;
        Component::validate_bounded(&self.version, "workflow version", 128)?;
        Component::validate_bounded(&self.manifest_digest, "workflow manifest digest", 128)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeploymentBuild {
    pub deployment: DeploymentId,
    pub build_id: String,
    pub contract_digest: String,
    pub capabilities: BTreeSet<Capability>,
    pub workflows: Vec<SupportedWorkflow>,
    pub protocol_range: VersionRange,
    pub state: BuildState,
    pub revision: u64,
    pub connected_workers: u32,
    pub created_at: chrono::DateTime<chrono::Utc>,
    pub updated_at: chrono::DateTime<chrono::Utc>,
}

impl DeploymentBuild {
    pub fn validate(&self) -> Result<(), CoreError> {
        self.deployment.validate()?;
        Component::validate_bounded(&self.build_id, "build id", 128)?;
        Component::validate_bounded(&self.contract_digest, "contract digest", 128)?;
        if self.capabilities.len() > 64 || self.workflows.len() > MAX_DEPLOYMENT_WORKFLOWS {
            return Err(CoreError::InvalidCommand {
                reason: "deployment build exceeds limits".into(),
            });
        }
        let mut workflow_ids = BTreeSet::new();
        for workflow in &self.workflows {
            workflow.validate()?;
            if !workflow_ids.insert(&workflow.workflow_id) {
                return Err(CoreError::InvalidCommand {
                    reason: "deployment build contains duplicate workflows".into(),
                });
            }
        }
        if self.revision == 0 {
            return Err(CoreError::InvalidCommand {
                reason: "deployment build revision is invalid".into(),
            });
        }
        Ok(())
    }

    pub fn immutable_matches(&self, other: &Self) -> bool {
        self.deployment == other.deployment
            && self.build_id == other.build_id
            && self.contract_digest == other.contract_digest
            && self.capabilities == other.capabilities
            && self.workflows == other.workflows
            && self.protocol_range == other.protocol_range
    }

    pub fn transition(
        &mut self,
        next: BuildState,
        updated_at: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), CoreError> {
        if !self.state.can_transition_to(next) {
            return Err(CoreError::BuildStateInvalid);
        }
        self.state = next;
        self.revision = self.revision.saturating_add(1);
        self.updated_at = updated_at;
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RolloutBuildWeight {
    pub build_id: String,
    pub basis_points: u16,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub enum RolloutPolicy {
    Pinned { build_id: String },
    Percent { builds: Vec<RolloutBuildWeight> },
}

impl RolloutPolicy {
    pub fn validate(&self) -> Result<(), CoreError> {
        match self {
            Self::Pinned { build_id } => Component::validate_bounded(build_id, "build id", 128),
            Self::Percent { builds } => {
                if builds.is_empty() || builds.len() > MAX_ROLLOUT_BUILDS {
                    return Err(CoreError::InvalidCommand {
                        reason: "rollout policy exceeds build limits".into(),
                    });
                }
                let mut ids = BTreeSet::new();
                let mut total = 0_u32;
                for build in builds {
                    Component::validate_bounded(&build.build_id, "build id", 128)?;
                    if !ids.insert(&build.build_id) {
                        return Err(CoreError::InvalidCommand {
                            reason: "rollout policy contains duplicate builds".into(),
                        });
                    }
                    total = total.saturating_add(u32::from(build.basis_points));
                }
                if total != u32::from(ROLLOUT_BUCKETS) {
                    return Err(CoreError::InvalidCommand {
                        reason: "rollout percentages must total 10000 basis points".into(),
                    });
                }
                Ok(())
            }
        }
    }

    pub fn select(&self, bucket: u16) -> Result<&str, CoreError> {
        self.validate()
            .map_err(|_| CoreError::RolloutPolicyInvalid)?;
        if bucket >= ROLLOUT_BUCKETS {
            return Err(CoreError::RolloutPolicyInvalid);
        }
        match self {
            Self::Pinned { build_id } => Ok(build_id),
            Self::Percent { builds } => {
                let mut boundary = 0_u32;
                for build in builds {
                    boundary += u32::from(build.basis_points);
                    if u32::from(bucket) < boundary {
                        return Ok(&build.build_id);
                    }
                }
                Err(CoreError::RolloutPolicyInvalid)
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RolloutPolicyRecord {
    pub scope: ProductScope,
    pub workflow_id: String,
    pub revision: u64,
    pub policy: RolloutPolicy,
    pub updated_at: chrono::DateTime<chrono::Utc>,
}

impl RolloutPolicyRecord {
    pub fn validate(&self) -> Result<(), CoreError> {
        self.scope.validate()?;
        Component::validate_bounded(&self.workflow_id, "workflow id", 256)?;
        self.policy.validate()?;
        if self.revision == 0 {
            return Err(CoreError::InvalidCommand {
                reason: "rollout policy revision is invalid".into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RolloutDecision {
    pub deployment: DeploymentId,
    pub build_id: String,
    pub policy_revision: u64,
    pub bucket: u16,
}

impl RolloutDecision {
    pub fn stable_bucket(policy_id: &str, key: &str) -> u16 {
        let mut hasher = Sha256::new();
        hasher.update(policy_id.as_bytes());
        hasher.update(key.as_bytes());
        let digest = hasher.finalize();
        let remainder = digest.iter().fold(0_u32, |remainder, byte| {
            (remainder * 256 + u32::from(*byte)) % u32::from(ROLLOUT_BUCKETS)
        });
        remainder as u16
    }

    pub fn policy_id(scope: &ProductScope, workflow_id: &str) -> String {
        format!("{}:{workflow_id}", scope.canonical_key())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SetRolloutPolicyRequest {
    pub scope: ProductScope,
    pub workflow_id: String,
    pub expected_revision: u64,
    pub command_id: String,
    pub policy: RolloutPolicy,
}

impl SetRolloutPolicyRequest {
    pub fn validate(&self) -> Result<(), CoreError> {
        self.scope.validate()?;
        Component::validate_bounded(&self.workflow_id, "workflow id", 256)?;
        Component::validate_bounded(&self.command_id, "command id", 128)?;
        self.policy.validate()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SetBuildStateRequest {
    pub deployment: DeploymentId,
    pub build_id: String,
    pub state: BuildState,
    pub expected_revision: u64,
    pub command_id: String,
}

impl SetBuildStateRequest {
    pub fn validate(&self) -> Result<(), CoreError> {
        self.deployment.validate()?;
        Component::validate_bounded(&self.build_id, "build id", 128)?;
        Component::validate_bounded(&self.command_id, "command id", 128)?;
        if !self.state.is_mutable_target() {
            return Err(CoreError::BuildStateInvalid);
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeploymentRegistryLimits {
    pub max_active_builds_per_deployment: usize,
    pub max_observable_workers_per_host: usize,
}

impl Default for DeploymentRegistryLimits {
    fn default() -> Self {
        Self {
            max_active_builds_per_deployment: DEFAULT_MAX_ACTIVE_BUILDS_PER_DEPLOYMENT,
            max_observable_workers_per_host: DEFAULT_MAX_OBSERVABLE_WORKERS_PER_HOST,
        }
    }
}

impl DeploymentRegistryLimits {
    pub fn validate(self) -> Result<(), CoreError> {
        if self.max_active_builds_per_deployment == 0
            || self.max_active_builds_per_deployment > DEFAULT_MAX_ACTIVE_BUILDS_PER_DEPLOYMENT
            || self.max_observable_workers_per_host == 0
            || self.max_observable_workers_per_host > DEFAULT_MAX_OBSERVABLE_WORKERS_PER_HOST
        {
            return Err(CoreError::InvalidCommand {
                reason: "deployment registry limits are invalid".into(),
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{
        BuildState, DeploymentBuild, DeploymentId, DeploymentRegistryLimits, RolloutBuildWeight,
        RolloutDecision, RolloutPolicy, SetBuildStateRequest, SetRolloutPolicyRequest,
    };
    use crate::domain::context::ProductScope;
    use crate::domain::error::CoreError;

    #[test]
    fn deployment_build_follows_the_registered_ready_draining_retired_lifecycle() {
        // Arrange
        let transitions = [
            (BuildState::Registered, BuildState::Ready, true),
            (BuildState::Ready, BuildState::Draining, true),
            (BuildState::Draining, BuildState::Ready, true),
            (BuildState::Draining, BuildState::Retired, true),
            (BuildState::Ready, BuildState::Retired, false),
            (BuildState::Registered, BuildState::Retired, false),
            (BuildState::Retired, BuildState::Ready, false),
            (BuildState::Registered, BuildState::Draining, false),
        ];

        // Act
        let results = transitions.map(|(current, next, _)| current.can_transition_to(next));

        // Assert
        assert_eq!(results, transitions.map(|(_, _, expected)| expected));
        assert!(!BuildState::Registered.accepts_new_starts());
        assert!(BuildState::Ready.accepts_new_starts());
        assert!(!BuildState::Draining.accepts_new_starts());
        assert!(!BuildState::Retired.accepts_new_starts());
    }

    #[test]
    fn build_state_request_rejects_registered_as_an_operator_target() {
        // Arrange
        let request = SetBuildStateRequest {
            deployment: DeploymentId::new(ProductScope::default(), "default").expect("deployment"),
            build_id: "build-a".into(),
            state: BuildState::Registered,
            expected_revision: 1,
            command_id: "command-1".into(),
        };

        // Act
        let result = request.validate();

        // Assert
        assert!(matches!(result, Err(CoreError::BuildStateInvalid)));
    }

    #[test]
    fn deployment_build_transition_uses_the_authority_timestamp() {
        // Arrange
        let mut build = DeploymentBuild {
            state: BuildState::Registered,
            revision: 1,
            connected_workers: 0,
            ..serde_json::from_value(serde_json::json!({
                "deployment": {
                    "scope": {"organizationId": "org", "projectId": "project", "environment": "prod"},
                    "name": "default"
                },
                "buildId": "build-a",
                "contractDigest": "sha256:contract",
                "capabilities": [],
                "workflows": [],
                "protocolRange": {"min": "1.0.0", "max_exclusive": "2.0.0"},
                "state": "registered",
                "revision": 1,
                "connectedWorkers": 0,
                "createdAt": "2026-01-01T00:00:00Z",
                "updatedAt": "2026-01-01T00:00:00Z"
            }))
            .expect("build")
        };
        let authority_time = "2026-01-02T03:04:05Z"
            .parse::<chrono::DateTime<chrono::Utc>>()
            .expect("authority time");

        // Act
        build
            .transition(BuildState::Ready, authority_time)
            .expect("valid transition");

        // Assert
        assert_eq!(build.state, BuildState::Ready);
        assert_eq!(build.revision, 2);
        assert_eq!(build.updated_at, authority_time);
    }

    #[test]
    fn rollout_policy_requires_expected_revision_and_valid_percentages() {
        // Arrange
        let request = SetRolloutPolicyRequest {
            scope: ProductScope::default(),
            workflow_id: "orders".into(),
            expected_revision: 3,
            command_id: "rollout-1".into(),
            policy: RolloutPolicy::Percent {
                builds: vec![
                    RolloutBuildWeight {
                        build_id: "a".into(),
                        basis_points: 6_000,
                    },
                    RolloutBuildWeight {
                        build_id: "b".into(),
                        basis_points: 4_000,
                    },
                ],
            },
        };

        // Act
        let valid = request.validate();
        let invalid_policy = RolloutPolicy::Percent {
            builds: vec![RolloutBuildWeight {
                build_id: "a".into(),
                basis_points: 9_999,
            }],
        };

        // Assert
        assert!(valid.is_ok());
        assert!(invalid_policy.validate().is_err());
    }

    #[test]
    fn percentage_selection_is_stable_for_the_same_key_and_converges() {
        // Arrange
        let policy = RolloutPolicy::Percent {
            builds: vec![
                RolloutBuildWeight {
                    build_id: "a".into(),
                    basis_points: 7_500,
                },
                RolloutBuildWeight {
                    build_id: "b".into(),
                    basis_points: 2_500,
                },
            ],
        };
        let policy_id = "scope:workflow";

        // Act
        let stable = (0..500).all(|index| {
            let key = format!("execution-{index}");
            let first = RolloutDecision::stable_bucket(policy_id, &key);
            let second = RolloutDecision::stable_bucket(policy_id, &key);
            first == second
        });
        let exact_full_digest_bucket =
            RolloutDecision::stable_bucket("scope:workflow", "execution-1");
        let selected_buckets = (0..10_000)
            .filter(|bucket| policy.select(*bucket).expect("selected build") == "b")
            .count();
        let sampled_builds = (0..10_000)
            .filter(|index| {
                let key = format!("execution-{index}");
                let bucket = RolloutDecision::stable_bucket(policy_id, &key);
                policy.select(bucket).expect("selected build") == "b"
            })
            .count();

        // Assert
        assert!(stable);
        assert_eq!(exact_full_digest_bucket, 1_655);
        assert_eq!(selected_buckets, 2_500);
        assert!((2_300..=2_700).contains(&sampled_builds));
    }

    #[test]
    fn deployment_registry_limits_have_bounded_defaults() {
        // Arrange
        let limits = DeploymentRegistryLimits::default();

        // Act
        let valid = limits.validate();

        // Assert
        assert!(valid.is_ok());
        assert_eq!(limits.max_active_builds_per_deployment, 16);
        assert_eq!(limits.max_observable_workers_per_host, 10_000);
    }
}
