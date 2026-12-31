use super::runtime::ConnectorKey;
use crate::domain::context::NodeContext;
use async_trait::async_trait;
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use thiserror::Error;

/// Capability advertised by engines that support active-active membership.
pub const ACTIVE_ACTIVE_ENGINE_CAPABILITY: &str = "active-active-engine-v1";
/// Contract digest used to reject engines with incompatible membership contracts.
pub const ENGINE_CONTRACT_DIGEST: &str =
    "sha256:5b1f7852b6a393af2c1cc3c56f1cb2d1649cec1829c4ed082af0eda98a897e42";
/// Default interval between engine membership heartbeats, in milliseconds.
pub const DEFAULT_ENGINE_HEARTBEAT_MS: u64 = 1_000;
/// Default lease duration for an active engine, in milliseconds.
pub const DEFAULT_ENGINE_LEASE_MS: u64 = 4_000;
/// Default deadline for draining an engine, in milliseconds.
pub const DEFAULT_ENGINE_DRAIN_MS: u64 = 30_000;
/// Registration conflict of a Host whose flow-control store differs from a live member's.
pub const FLOW_CONTROL_BACKEND_MISMATCH: &str =
    "a live engine member uses a different flow-control backend; drain and restart every Host";
/// Maximum number of engine registrations returned by a list operation.
pub const MAX_ENGINE_LIST_LIMIT: usize = 1_000;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
/// Lifecycle state reported for a registered engine.
pub enum EngineMembershipState {
    /// The engine process has registered but has not started serving work.
    Starting,
    /// The engine is healthy and eligible to receive work.
    Active,
    /// The engine is draining and should not receive new work.
    Draining,
    /// The engine has terminated cleanly.
    Terminated,
    /// The engine lease expired without a current heartbeat.
    Stale,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Heartbeat, lease, and drain timing for engine membership.
pub struct EngineMembershipConfig {
    /// Interval between engine heartbeats, in milliseconds.
    pub heartbeat_ms: u64,
    /// Duration before an engine without a heartbeat becomes stale, in milliseconds.
    pub lease_ms: u64,
    /// Maximum time allowed for a graceful engine drain, in milliseconds.
    pub drain_ms: u64,
    #[serde(default)]
    /// Enables production timing constraints for engine leases.
    pub production: bool,
}

impl Default for EngineMembershipConfig {
    fn default() -> Self {
        Self {
            heartbeat_ms: DEFAULT_ENGINE_HEARTBEAT_MS,
            lease_ms: DEFAULT_ENGINE_LEASE_MS,
            drain_ms: DEFAULT_ENGINE_DRAIN_MS,
            production: false,
        }
    }
}

impl EngineMembershipConfig {
    /// Validates heartbeat, lease, and drain intervals for this environment.
    pub fn validate(&self) -> Result<(), EngineMembershipError> {
        if self.heartbeat_ms == 0 {
            return Err(EngineMembershipError::Validation(
                "engine heartbeat must be positive".into(),
            ));
        }
        if self.lease_ms < self.heartbeat_ms.saturating_mul(3) {
            return Err(EngineMembershipError::Validation(
                "engine lease must be at least three heartbeats".into(),
            ));
        }
        if self.production && self.lease_ms > DEFAULT_ENGINE_LEASE_MS {
            return Err(EngineMembershipError::Validation(
                "production engine lease must not exceed four seconds".into(),
            ));
        }
        if self.drain_ms == 0 {
            return Err(EngineMembershipError::Validation(
                "engine drain deadline must be positive".into(),
            ));
        }
        Ok(())
    }

    /// Returns the heartbeat interval as a chrono duration.
    pub fn heartbeat(&self) -> Duration {
        Duration::milliseconds(self.heartbeat_ms.min(i64::MAX as u64) as i64)
    }

    /// Returns the lease duration as a chrono duration.
    pub fn lease(&self) -> Duration {
        Duration::milliseconds(self.lease_ms.min(i64::MAX as u64) as i64)
    }

    /// Returns the drain deadline as a chrono duration.
    pub fn drain(&self) -> Duration {
        Duration::milliseconds(self.drain_ms.min(i64::MAX as u64) as i64)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EngineRegistration {
    pub cluster_id: String,
    pub instance_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pod_uid: Option<String>,
    pub process_boot_id: String,
    pub engine_version: String,
    pub contract_digest: String,
    pub capabilities: BTreeSet<String>,
    pub claim_capacity: u32,
    pub registration_nonce: String,
}

impl EngineRegistration {
    pub fn validate(&self) -> Result<(), EngineMembershipError> {
        for (name, value) in [
            ("cluster_id", self.cluster_id.as_str()),
            ("instance_id", self.instance_id.as_str()),
            ("process_boot_id", self.process_boot_id.as_str()),
            ("engine_version", self.engine_version.as_str()),
            ("contract_digest", self.contract_digest.as_str()),
            ("registration_nonce", self.registration_nonce.as_str()),
        ] {
            if value.trim().is_empty() {
                return Err(EngineMembershipError::Validation(format!(
                    "engine registration requires {name}"
                )));
            }
        }
        let mut instance_parts = self.instance_id.split('/');
        let identity = instance_parts.next().unwrap_or_default();
        let boot_id = instance_parts.next().unwrap_or_default();
        if identity.is_empty() || boot_id.is_empty() || instance_parts.next().is_some() {
            return Err(EngineMembershipError::Validation(
                "engine instance_id must contain one non-empty identity and process boot id".into(),
            ));
        }
        if boot_id != self.process_boot_id || self.process_boot_id.contains('/') {
            return Err(EngineMembershipError::Validation(
                "engine instance_id must end with process_boot_id".into(),
            ));
        }
        if self.claim_capacity == 0 {
            return Err(EngineMembershipError::Validation(
                "engine claim capacity must be positive".into(),
            ));
        }
        if self.contract_digest != ENGINE_CONTRACT_DIGEST {
            return Err(EngineMembershipError::Validation(
                "engine contract digest does not match the supported contract bundle".into(),
            ));
        }
        if !self.capabilities.contains(ACTIVE_ACTIVE_ENGINE_CAPABILITY) {
            return Err(EngineMembershipError::Validation(format!(
                "engine registration must advertise {ACTIVE_ACTIVE_ENGINE_CAPABILITY}"
            )));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EngineLease {
    pub cluster_id: String,
    pub instance_id: String,
    pub epoch: u64,
    pub revision: u64,
    pub state: EngineMembershipState,
    pub authority_now: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drain_deadline: Option<DateTime<Utc>>,
}

impl EngineLease {
    pub fn is_ready(&self) -> bool {
        self.state == EngineMembershipState::Active
    }

    pub fn is_current(&self, expected_epoch: u64, now: DateTime<Utc>) -> bool {
        self.is_ready() && self.epoch == expected_epoch && self.expires_at > now
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EngineHeartbeat {
    pub instance_id: String,
    pub epoch: u64,
    pub available_capacity: u32,
    pub in_flight: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EngineDrainRequest {
    pub instance_id: String,
    pub epoch: u64,
    pub expected_revision: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_at: Option<DateTime<Utc>>,
    pub idempotency_key: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EngineTermination {
    pub instance_id: String,
    pub epoch: u64,
    pub expected_revision: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EngineActivation {
    pub instance_id: String,
    pub epoch: u64,
    pub expected_revision: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EngineMembershipQuery {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cluster_id: Option<String>,
    #[serde(default)]
    pub states: BTreeSet<EngineMembershipState>,
    pub limit: usize,
}

impl Default for EngineMembershipQuery {
    fn default() -> Self {
        Self {
            cluster_id: None,
            states: BTreeSet::new(),
            limit: MAX_ENGINE_LIST_LIMIT,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EngineDescriptor {
    pub registration: EngineRegistration,
    pub epoch: u64,
    pub revision: u64,
    pub state: EngineMembershipState,
    pub authority_now: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drain_deadline: Option<DateTime<Utc>>,
    pub available_capacity: u32,
    pub in_flight: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExpiredEngineLease {
    pub instance_id: String,
    pub epoch: u64,
    pub expired_at: DateTime<Utc>,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum EngineMembershipError {
    #[error("engine membership authority is unavailable")]
    Unavailable,
    #[error("engine membership conflict: <redacted>")]
    Conflict(String),
    #[error("engine membership epoch is stale")]
    StaleEpoch,
    #[error("invalid engine membership request: <redacted>")]
    Validation(String),
}

#[async_trait]
/// Registry contract for active engine identities, leases, and graceful drains.
pub trait EngineMembershipPort: Send + Sync {
    /// Registers a new engine identity and its initial capabilities.
    async fn register(
        &self,
        context: &NodeContext,
        registration: EngineRegistration,
    ) -> Result<EngineLease, EngineMembershipError>;

    /// Marks a registered engine as active and eligible for work.
    async fn activate(
        &self,
        context: &NodeContext,
        activation: EngineActivation,
    ) -> Result<EngineLease, EngineMembershipError>;

    /// Renews an active engine lease and its liveness metadata.
    async fn heartbeat(
        &self,
        context: &NodeContext,
        heartbeat: EngineHeartbeat,
    ) -> Result<EngineLease, EngineMembershipError>;

    /// Begins a graceful drain and stops new work from being assigned.
    async fn begin_drain(
        &self,
        context: &NodeContext,
        request: EngineDrainRequest,
    ) -> Result<EngineLease, EngineMembershipError>;

    /// Marks an engine identity as terminated.
    async fn terminate(
        &self,
        context: &NodeContext,
        termination: EngineTermination,
    ) -> Result<EngineLease, EngineMembershipError>;

    /// Lists registered engines for the requested scope and filters.
    async fn list(
        &self,
        context: &NodeContext,
        query: EngineMembershipQuery,
    ) -> Result<Vec<EngineDescriptor>, EngineMembershipError>;

    /// Recovers engines whose membership lease has expired.
    async fn recover_stale(
        &self,
        context: &NodeContext,
        limit: usize,
    ) -> Result<Vec<ExpiredEngineLease>, EngineMembershipError>;
}

pub struct EngineMembershipConnectorKey;

impl ConnectorKey for EngineMembershipConnectorKey {
    type Port = dyn EngineMembershipPort;

    const NAME: &'static str = "engine_membership";
}

#[cfg(test)]
mod tests {
    use crate::ports::membership::{
        ACTIVE_ACTIVE_ENGINE_CAPABILITY, ENGINE_CONTRACT_DIGEST, EngineLease,
        EngineMembershipConfig, EngineMembershipError, EngineMembershipState, EngineRegistration,
    };

    use chrono::{DateTime, Duration};

    fn registration() -> EngineRegistration {
        EngineRegistration {
            cluster_id: "cluster".into(),
            instance_id: "host/boot".into(),
            pod_uid: None,
            process_boot_id: "boot".into(),
            engine_version: "1.0.0".into(),
            contract_digest: ENGINE_CONTRACT_DIGEST.into(),
            capabilities: [ACTIVE_ACTIVE_ENGINE_CAPABILITY.into()]
                .into_iter()
                .collect(),
            claim_capacity: 1,
            registration_nonce: "nonce".into(),
        }
    }

    #[test]
    fn membership_config_enforces_the_heartbeat_and_production_lease_bounds() {
        let short = EngineMembershipConfig {
            heartbeat_ms: 1_000,
            lease_ms: 2_999,
            ..EngineMembershipConfig::default()
        };
        let long_production = EngineMembershipConfig {
            heartbeat_ms: 1_000,
            lease_ms: 4_001,
            production: true,
            ..EngineMembershipConfig::default()
        };

        assert!(matches!(
            short.validate(),
            Err(EngineMembershipError::Validation(_))
        ));
        assert!(matches!(
            long_production.validate(),
            Err(EngineMembershipError::Validation(_))
        ));
    }

    #[test]
    fn registration_requires_a_complete_incarnation_and_active_active_capability() {
        let valid = registration();
        let mut malformed = valid.clone();
        malformed.instance_id = "host".into();
        let mut missing_capability = valid;
        missing_capability.capabilities.clear();
        let mut mismatched_digest = registration();
        mismatched_digest.contract_digest = "sha256:other".into();

        assert!(malformed.validate().is_err());
        assert!(missing_capability.validate().is_err());
        assert!(matches!(
            mismatched_digest.validate(),
            Err(EngineMembershipError::Validation(message))
                if message.contains("contract digest")
        ));
    }

    #[test]
    fn membership_records_round_trip_with_the_neutral_camel_case_wire() {
        let lease = EngineLease {
            cluster_id: "cluster".into(),
            instance_id: "host/boot".into(),
            epoch: 3,
            revision: 4,
            state: EngineMembershipState::Active,
            authority_now: DateTime::UNIX_EPOCH,
            expires_at: DateTime::UNIX_EPOCH + Duration::seconds(4),
            drain_deadline: None,
        };

        let encoded = serde_json::to_value(&lease).expect("lease wire");
        let decoded: EngineLease = serde_json::from_value(encoded).expect("lease");

        assert_eq!(decoded, lease);
        assert!(decoded.is_ready());
    }

    #[test]
    fn membership_lease_requires_active_state_matching_epoch_and_unexpired_time() {
        // Arrange
        let lease = EngineLease {
            cluster_id: "cluster".into(),
            instance_id: "host/boot".into(),
            epoch: 3,
            revision: 4,
            state: EngineMembershipState::Active,
            authority_now: DateTime::UNIX_EPOCH,
            expires_at: DateTime::UNIX_EPOCH + Duration::seconds(4),
            drain_deadline: None,
        };

        // Act
        let current = lease.is_current(3, DateTime::UNIX_EPOCH + Duration::seconds(3));
        let expired = lease.is_current(3, DateTime::UNIX_EPOCH + Duration::seconds(4));
        let checked_at = DateTime::UNIX_EPOCH + Duration::seconds(3);
        let fenced = lease.is_current(2, checked_at);

        // Assert
        assert!(current);
        assert!(!expired);
        assert!(!fenced);
    }
}
