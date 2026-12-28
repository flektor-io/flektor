use serde::de::Error as DeError;
use std::collections::BTreeMap;

use serde::{Deserialize, Deserializer, Serialize};

use flektor_contracts::domain::runtime::RuntimeConfigRejection;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Snapshot of a Host's lifecycle, configuration, worker, registry, and readiness.
pub struct HostStatus {
    #[serde(default)]
    /// UTC timestamp when this snapshot was generated.
    pub generated_at: String,
    /// Current lifecycle state of the Host process.
    pub lifecycle: HostLifecycle,
    #[serde(default)]
    /// Observation metadata for the lifecycle value, when available.
    pub lifecycle_observation: Option<HostStatusObservation>,
    /// Whether new work is currently admitted.
    pub admission: HostAdmission,
    #[serde(default)]
    /// Observation metadata for the admission value, when available.
    pub admission_observation: Option<HostStatusObservation>,
    /// Most recent applied and desired configuration revisions.
    pub config: HostConfigStatus,
    /// Workflow registry contents and execution usage.
    pub registry: HostRegistryStatus,
    /// Worker lifecycle, capacity, and stream credit status.
    pub worker: HostWorkerStatus,
    /// Cluster membership state for this Host.
    pub membership: HostMembershipStatus,
    /// Current readiness result and its reasons.
    pub readiness: HostReadinessStatus,
    /// Packages currently composed by this Host.
    pub packages: Vec<HostPackageStatus>,
    #[serde(default)]
    /// Observation metadata for the package list, when available.
    pub packages_observation: Option<HostStatusObservation>,
    #[serde(default)]
    /// Plugin packages currently known to the Host.
    pub plugin_packages: Vec<HostPluginPackageStatus>,
    #[serde(default)]
    /// Observation metadata for the plugin package list, when available.
    pub plugin_packages_observation: Option<HostStatusObservation>,
    /// Keys scoped to the current process.
    pub process_scoped_keys: Vec<String>,
    #[serde(default)]
    /// Observation metadata for process-scoped keys, when available.
    pub process_scoped_keys_observation: Option<HostStatusObservation>,
    /// Whether the package list was truncated to its response limit.
    pub packages_truncated: bool,
    #[serde(default)]
    /// Whether the plugin package list was truncated to its response limit.
    pub plugin_packages_truncated: bool,
    #[serde(default)]
    /// Profile identity used to compose this Host, if one was selected.
    pub profile: Option<HostProfileIdentity>,
    #[serde(default)]
    /// Observation metadata for the profile identity, when available.
    pub profile_observation: Option<HostStatusObservation>,
    #[serde(default)]
    /// Schedule counts and next occurrence, when scheduling is available.
    pub schedules: Option<HostScheduleStatus>,
    #[serde(default)]
    /// Outcome of the most recent Host drain, when available.
    pub last_drain: Option<HostDrainOutcomeStatus>,
}

impl HostStatus {
    /// Returns whether the readiness report considers the Host ready.
    pub fn is_ready(&self) -> bool {
        self.readiness.ready
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
/// Lifecycle state of a Host process.
pub enum HostLifecycle {
    /// The Host has been composed but not started.
    Built,
    /// The Host has started serving.
    Started,
    /// The Host is draining admitted work.
    Draining,
    /// The Host has shut down.
    Shutdown,
    #[default]
    #[serde(other)]
    /// The server returned a lifecycle value unknown to this SDK version.
    Unknown,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
/// Admission state controlling whether a Host accepts new work.
pub enum HostAdmission {
    /// New work may be admitted.
    Open,
    /// New work is paused.
    Paused,
    #[default]
    #[serde(other)]
    /// The server returned an admission value unknown to this SDK version.
    Unknown,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Applied and desired configuration revisions and the latest reload result.
pub struct HostConfigStatus {
    #[serde(default)]
    /// Observation metadata for the configuration status, when available.
    pub observation: Option<HostStatusObservation>,
    /// Fingerprint of the currently applied configuration revision.
    pub revision: String,
    /// Stable fingerprint of the currently applied configuration.
    pub fingerprint: String,
    /// UTC timestamp when the current configuration was loaded.
    pub loaded_at: String,
    /// Revision requested by the latest configuration update.
    pub desired_revision: String,
    /// Paths whose updates require a Host restart.
    pub pending_restart_paths: Vec<String>,
    #[serde(deserialize_with = "deserialize_u64")]
    /// Number of configuration reloads applied successfully.
    pub reloads_applied: u64,
    #[serde(deserialize_with = "deserialize_u64")]
    /// Number of configuration reloads rejected.
    pub reloads_rejected: u64,
    /// Stable code for the most recent reload error.
    pub last_error_code: String,
    /// Configuration path associated with the most recent reload error.
    pub last_error_field: String,
    #[serde(default)]
    #[serde(deserialize_with = "deserialize_u64")]
    /// Number of reloads rejected while applying a configuration revision.
    pub apply_failed_reloads: u64,
    #[serde(default)]
    #[serde(deserialize_with = "deserialize_u64")]
    /// Monotonic configuration revision currently applied by the Host.
    pub configuration_revision: u64,
    #[serde(default)]
    /// Structured details for the latest rejected runtime configuration.
    pub last_rejection: Option<RuntimeConfigRejection>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Registry fingerprint, workflow tags, and approximate active usage.
pub struct HostRegistryStatus {
    #[serde(default)]
    /// Observation metadata for the registry status, when available.
    pub observation: Option<HostStatusObservation>,
    #[serde(default)]
    /// Observation metadata for the workflow tag list, when available.
    pub workflow_tags_observation: Option<HostStatusObservation>,
    #[serde(default)]
    /// Observation metadata for usage values, when available.
    pub usage_observation: Option<HostStatusObservation>,
    /// Fingerprint of the Host's workflow catalog.
    pub catalog_fingerprint: String,
    /// Workflow tags currently registered with the Host.
    pub workflow_tags: Vec<HostWorkflowTag>,
    /// Whether the workflow tag list was truncated.
    pub workflow_tags_truncated: bool,
    /// Approximate active execution counts grouped by workflow.
    pub workflow_usage: Vec<HostWorkflowUsage>,
    /// Approximate active execution counts grouped by package.
    pub package_usage: Vec<HostPackageUsage>,
    /// Whether the reported usage values are estimates.
    pub usage_approximate: bool,
    /// Whether one or more usage lists were truncated.
    pub usage_truncated: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Registry tag identifying a workflow version.
pub struct HostWorkflowTag {
    /// Stable key of the workflow in the registry.
    pub registry_key: String,
    /// Tag name assigned to the workflow version.
    pub tag: String,
    /// Workflow version associated with the tag.
    pub version: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Approximate active execution count for one workflow version.
pub struct HostWorkflowUsage {
    /// Stable workflow identifier.
    pub workflow_id: String,
    /// Workflow version represented by this count.
    pub version: String,
    #[serde(deserialize_with = "deserialize_u64")]
    /// Number of active executions observed for this workflow version.
    pub active_executions: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Approximate active execution count for one package version.
pub struct HostPackageUsage {
    /// Stable package identifier.
    pub package_id: String,
    /// Package version represented by this count.
    pub version: String,
    #[serde(deserialize_with = "deserialize_u64")]
    /// Number of active executions observed for this package version.
    pub active_executions: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Worker lifecycle, activation capacity, and stream credit information.
pub struct HostWorkerStatus {
    #[serde(default)]
    /// Observation metadata for the worker status, when available.
    pub observation: Option<HostStatusObservation>,
    #[serde(default)]
    /// Observation metadata for worker placement, when available.
    pub placement_observation: Option<HostStatusObservation>,
    #[serde(default)]
    /// Observation metadata for stream credit stalls, when available.
    pub credit_stalls_observation: Option<HostStatusObservation>,
    /// Current worker lifecycle state.
    pub lifecycle: WorkerLifecycle,
    #[serde(deserialize_with = "deserialize_u64")]
    /// Activations currently in flight.
    pub in_flight: u64,
    #[serde(deserialize_with = "deserialize_u64")]
    /// Effective maximum number of concurrent activations.
    pub concurrency_effective: u64,
    /// Whether the effective concurrency value is available.
    pub concurrency_available: bool,
    #[serde(default)]
    #[serde(deserialize_with = "deserialize_u64")]
    /// Worker streams currently stalled because of exhausted credits.
    pub credit_stalled_streams: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
/// Lifecycle state of the Host's workflow worker.
pub enum WorkerLifecycle {
    /// The worker is starting.
    Starting,
    /// The worker is accepting activations.
    Running,
    /// The worker is draining in-flight activations.
    Draining,
    /// The worker has stopped.
    Stopped,
    /// The worker failed to start or run.
    Failed,
    #[default]
    #[serde(other)]
    /// The worker has not started or its state is not recognized.
    NotStarted,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Cluster membership state and fencing epoch for this Host.
pub struct HostMembershipStatus {
    #[serde(default)]
    /// Observation metadata for membership, when available.
    pub observation: Option<HostStatusObservation>,
    /// Whether cluster membership is configured.
    pub configured: bool,
    /// Current membership state.
    pub state: MembershipState,
    #[serde(deserialize_with = "deserialize_u64")]
    /// Fencing epoch assigned to this Host.
    pub epoch: u64,
    /// Whether the membership epoch is available.
    pub epoch_available: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
#[non_exhaustive]
/// Aggregate counts and current ownership data for the Host cluster.
pub struct HostClusterStatus {
    #[serde(default)]
    /// Observation metadata for cluster status, when available.
    pub observation: Option<HostStatusObservation>,
    /// Whether membership inventory is available.
    pub membership_available: bool,
    /// Number of active Hosts in the cluster.
    pub active_hosts: u32,
    /// Number of Hosts starting in the cluster.
    pub starting_hosts: u32,
    /// Number of Hosts draining in the cluster.
    pub draining_hosts: u32,
    /// Number of terminated Hosts in the cluster.
    pub terminated_hosts: u32,
    /// Number of stale Hosts in the cluster.
    pub stale_hosts: u32,
    /// Fingerprint of the owner currently serving this status request.
    pub self_owner_fingerprint: String,
    /// Membership state of the owner currently serving this request.
    pub self_membership_state: String,
    #[serde(deserialize_with = "deserialize_u64")]
    /// Current fencing epoch of the owner serving this request.
    pub self_epoch: u64,
    /// Whether the serving owner's epoch is available.
    pub self_epoch_available: bool,
    /// Whether the cluster host list was truncated.
    pub hosts_truncated: bool,
    /// Recent stale ownership claims observed by the cluster.
    pub stale_claims_recent: u32,
    /// Whether the recent stale claim count is available.
    pub stale_claims_recent_available: bool,
}

/// Host-local status together with the optional cluster inventory returned by the server.
///
/// This separate response type keeps the existing constructible [`HostStatus`] API stable.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct HostStatusWithCluster {
    #[serde(flatten)]
    /// Host-local status fields.
    pub status: HostStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Cluster inventory, when the server exposes it.
    pub cluster: Option<HostClusterStatus>,
}

/// Host-local status together with the stateless execution audit mode.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct HostStatusWithExecutionAudit {
    #[serde(flatten)]
    /// Host-local status fields.
    pub status: HostStatus,
    #[serde(default)]
    /// Configured execution audit mode.
    pub audit_mode: String,
}

/// Host-local status with retained payload accounting and panic strategy.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct HostStatusWithRuntimeSafety {
    #[serde(flatten)]
    /// Host-local status fields.
    pub status: HostStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Retained payload accounting, when the Host exposes it.
    pub retained_payloads: Option<HostRetainedPayloadStatus>,
    #[serde(default)]
    /// Panic strategy used by the Host process.
    pub panic_strategy: HostPanicStrategy,
}

/// Panic strategy used by the process hosting a managed Host.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum HostPanicStrategy {
    /// Panics unwind through the Rust stack.
    Unwind,
    /// Panics abort the process.
    Abort,
    #[default]
    #[serde(other)]
    /// The server returned a panic strategy unknown to this SDK version.
    Unknown,
}

/// Bounded status for serialized payload bytes retained by an in-process Host.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct HostRetainedPayloadStatus {
    #[serde(deserialize_with = "deserialize_u64")]
    /// Serialized payload bytes currently retained in memory.
    pub current_bytes: u64,
    #[serde(default, deserialize_with = "deserialize_optional_u64")]
    /// Configured upper bound for retained payload bytes, if one is set.
    pub limit_bytes: Option<u64>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
/// Membership lifecycle state reported by a Host.
pub enum MembershipState {
    /// The Host is joining the cluster.
    Starting,
    /// The Host is an active cluster member.
    Active,
    /// The Host is leaving after draining work.
    Draining,
    /// The Host has left the cluster.
    Terminated,
    /// The Host's membership lease is stale.
    Stale,
    /// Cluster membership is not configured for the Host.
    Unconfigured,
    #[default]
    #[serde(other)]
    /// The server returned a membership value unknown to this SDK version.
    Unknown,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Readiness result, reported reasons, and listener connection counts.
pub struct HostReadinessStatus {
    #[serde(default)]
    /// Observation metadata for readiness, when available.
    pub observation: Option<HostStatusObservation>,
    /// Whether all configured readiness conditions passed.
    pub ready: bool,
    /// Reasons explaining why the Host is not ready.
    pub reasons: Vec<String>,
    #[serde(default, deserialize_with = "deserialize_u64_map")]
    /// Active connections grouped by listener name.
    pub listener_connections: BTreeMap<String, u64>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Freshness metadata attached to one observed status section.
pub struct HostStatusObservation {
    /// UTC timestamp when the section was observed.
    pub observed_at: String,
    /// Component or subsystem that produced the observation.
    pub source: String,
    #[serde(
        default,
        deserialize_with = "deserialize_optional_u64",
        skip_serializing_if = "Option::is_none"
    )]
    /// Maximum age in milliseconds at which the observation is considered fresh.
    pub max_age_ms: Option<u64>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Stable identity and version of the Host profile.
pub struct HostProfileIdentity {
    /// Profile identifier.
    pub id: String,
    /// Profile version selected for this Host.
    pub version: u32,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Schedule counts and next pending occurrence reported by the Host.
pub struct HostScheduleStatus {
    /// Whether schedule state is durably persisted.
    pub durable: bool,
    /// Number of active schedules.
    pub active: u32,
    /// Number of paused schedules.
    pub paused: u32,
    /// UTC timestamp for the next scheduled occurrence.
    pub next_occurrence_at: String,
    /// Whether schedule details were truncated.
    pub truncated: bool,
    #[serde(default)]
    /// Observation metadata for schedule status, when available.
    pub observation: Option<HostStatusObservation>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Counts and completion time from the most recent Host drain.
pub struct HostDrainOutcomeStatus {
    /// Outcome label returned by the Host.
    pub outcome: String,
    #[serde(deserialize_with = "deserialize_u64")]
    /// Drain deadline expressed as milliseconds from the drain start.
    pub deadline_ms: u64,
    #[serde(deserialize_with = "deserialize_u64")]
    /// Work still pending when the drain completed.
    pub pending: u64,
    #[serde(deserialize_with = "deserialize_u64")]
    /// Work aborted when the drain completed.
    pub aborted: u64,
    /// UTC timestamp when the drain finished.
    pub finished_at: String,
    #[serde(default)]
    /// Observation metadata for the drain result, when available.
    pub observation: Option<HostStatusObservation>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Package identity and composition state reported by the Host.
pub struct HostPackageStatus {
    /// Stable package identifier.
    pub package_id: String,
    /// Composed package version.
    pub version: String,
    /// Current package composition state.
    pub state: PackageState,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Immutable identity of a plugin package artifact.
pub struct HostPluginPackageIdentity {
    /// Stable package identifier.
    pub package_id: String,
    /// Package release version.
    pub version: String,
    /// Target platform triple for the artifact.
    pub target_triple: String,
    /// SHA-256 digest of the artifact bytes.
    pub artifact_sha256: String,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
/// Runtime lifecycle state of a plugin package.
pub enum HostPluginState {
    /// The package is starting.
    Starting,
    /// The package is active and available.
    Active,
    /// The package is draining in-flight calls.
    Draining,
    /// The package has stopped.
    Stopped,
    /// The package failed to start or run.
    Failed,
    #[default]
    #[serde(other)]
    /// The server returned a state unknown to this SDK version.
    Unknown,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Desired and applied plugin package identities and runtime state.
pub struct HostPluginPackageStatus {
    /// Package artifact requested by the current configuration.
    pub desired_identity: Option<HostPluginPackageIdentity>,
    /// Package artifact currently applied by the Host.
    pub applied_identity: Option<HostPluginPackageIdentity>,
    /// Current package runtime state.
    pub state: HostPluginState,
    /// Whether the artifact is present on disk.
    pub installed: bool,
    /// Whether signature and digest checks succeeded.
    pub verified: bool,
    /// Whether the package currently serves invocations.
    pub active: bool,
    /// Whether the package has a recorded failure.
    pub failed: bool,
    #[serde(deserialize_with = "deserialize_u64")]
    /// Number of active workflow references pinning this package.
    pub pin_count: u64,
    #[serde(default)]
    /// Whether the Host can report the pin count.
    pub pins_available: bool,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
/// Composition state for a workflow package.
pub enum PackageState {
    /// The package is composed inside the Host process.
    ComposedInProcess,
    #[default]
    #[serde(other)]
    /// The server returned a package state unknown to this SDK version.
    Unknown,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum ProtoJsonU64 {
    Number(u64),
    String(String),
}

pub(super) fn deserialize_u64<'de, D>(deserializer: D) -> Result<u64, D::Error>
where
    D: Deserializer<'de>,
{
    match ProtoJsonU64::deserialize(deserializer)? {
        ProtoJsonU64::Number(value) => Ok(value),
        ProtoJsonU64::String(value) => value.parse().map_err(DeError::custom),
    }
}

fn deserialize_optional_u64<'de, D>(deserializer: D) -> Result<Option<u64>, D::Error>
where
    D: Deserializer<'de>,
{
    Option::<ProtoJsonU64>::deserialize(deserializer)?
        .map(|value| match value {
            ProtoJsonU64::Number(value) => Ok(value),
            ProtoJsonU64::String(value) => value.parse().map_err(DeError::custom),
        })
        .transpose()
}

fn deserialize_u64_map<'de, D>(deserializer: D) -> Result<BTreeMap<String, u64>, D::Error>
where
    D: Deserializer<'de>,
{
    BTreeMap::<String, ProtoJsonU64>::deserialize(deserializer)?
        .into_iter()
        .map(|(key, value)| {
            let value = match value {
                ProtoJsonU64::Number(value) => Ok(value),
                ProtoJsonU64::String(value) => value.parse().map_err(DeError::custom),
            }?;
            Ok((key, value))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::{
        HostClusterStatus, HostPanicStrategy, HostPluginPackageIdentity, HostPluginState,
        HostStatus, HostStatusWithCluster, HostStatusWithExecutionAudit,
        HostStatusWithRuntimeSafety,
    };

    #[test]
    fn cluster_response_preserves_the_host_status_shape() {
        // Arrange
        let mut response = serde_json::to_value(HostStatus::default())
            .expect("serialize the existing HostStatus DTO");
        response.as_object_mut().expect("status object").insert(
            "cluster".to_owned(),
            serde_json::json!({
                "membershipAvailable": true,
                "activeHosts": 2,
                "startingHosts": 1,
                "selfOwnerFingerprint": "sha256:example",
                "staleClaimsRecentAvailable": false
            }),
        );
        response.as_object_mut().expect("status object").insert(
            "pluginPackages".to_owned(),
            serde_json::json!([{
                "desiredIdentity": {
                    "packageId": "flektor.connector.http",
                    "version": "1.2.3",
                    "targetTriple": "aarch64-apple-darwin",
                    "artifactSha256": "sha256:artifact"
                },
                "appliedIdentity": {
                    "packageId": "flektor.connector.http",
                    "version": "1.2.3",
                    "targetTriple": "aarch64-apple-darwin",
                    "artifactSha256": "sha256:artifact"
                },
                "state": "active",
                "installed": true,
                "verified": true,
                "active": true,
                "failed": false,
                "pinCount": 2,
                "pinsAvailable": true
            }]),
        );

        // Act
        let with_cluster: HostStatusWithCluster =
            serde_json::from_value(response.clone()).expect("decode status plus cluster");
        let host_only: HostStatus = serde_json::from_value(response).expect("decode legacy DTO");

        // Assert
        assert_eq!(with_cluster.status.plugin_packages.len(), 1);
        let plugin = &with_cluster.status.plugin_packages[0];
        assert_eq!(plugin.state, HostPluginState::Active);
        assert!(plugin.installed);
        assert!(plugin.verified);
        assert!(plugin.active);
        assert!(!plugin.failed);
        assert_eq!(plugin.pin_count, 2);
        assert!(plugin.pins_available);
        assert_eq!(
            plugin.desired_identity,
            Some(HostPluginPackageIdentity {
                package_id: "flektor.connector.http".into(),
                version: "1.2.3".into(),
                target_triple: "aarch64-apple-darwin".into(),
                artifact_sha256: "sha256:artifact".into(),
            })
        );
        assert_eq!(
            with_cluster
                .cluster
                .as_ref()
                .map(|cluster| cluster.active_hosts),
            Some(2)
        );
        assert_eq!(
            with_cluster
                .cluster
                .as_ref()
                .map(|cluster| cluster.starting_hosts),
            Some(1)
        );
        assert_eq!(
            with_cluster.cluster,
            Some(HostClusterStatus {
                membership_available: true,
                active_hosts: 2,
                starting_hosts: 1,
                self_owner_fingerprint: "sha256:example".to_owned(),
                stale_claims_recent_available: false,
                ..HostClusterStatus::default()
            })
        );
        assert_eq!(
            host_only.plugin_packages,
            with_cluster.status.plugin_packages
        );
        let legacy = serde_json::from_value::<HostStatus>(
            serde_json::to_value(HostStatus::default()).expect("legacy status JSON"),
        )
        .expect("legacy status remains readable");
        assert!(legacy.plugin_packages.is_empty());
    }

    #[test]
    fn execution_audit_status_preserves_the_existing_host_status_dto() {
        let mut response = serde_json::to_value(HostStatus::default())
            .expect("serialize the existing HostStatus DTO");
        response.as_object_mut().expect("status object").insert(
            "auditMode".to_owned(),
            serde_json::Value::String("completion_only".into()),
        );

        let with_audit: HostStatusWithExecutionAudit =
            serde_json::from_value(response.clone()).expect("decode execution audit status");
        let legacy: HostStatus = serde_json::from_value(response).expect("decode legacy status");

        assert_eq!(with_audit.audit_mode, "completion_only");
        assert_eq!(with_audit.status, legacy);
    }

    #[test]
    fn runtime_safety_status_preserves_the_existing_host_status_dto() {
        let mut response = serde_json::to_value(HostStatus::default())
            .expect("serialize the existing HostStatus DTO");
        response.as_object_mut().expect("status object").insert(
            "retainedPayloads".to_owned(),
            serde_json::json!({"currentBytes": "4096", "limitBytes": "262144"}),
        );
        response["config"]["reloadsApplied"] = serde_json::Value::String("0".into());
        response["worker"]["inFlight"] = serde_json::Value::String("0".into());
        response["readiness"]["listenerConnections"] = serde_json::json!({"engine": "0"});
        response.as_object_mut().expect("status object").insert(
            "panicStrategy".to_owned(),
            serde_json::Value::String("unwind".into()),
        );

        let with_safety: HostStatusWithRuntimeSafety =
            serde_json::from_value(response.clone()).expect("decode runtime safety status");
        let host_only: HostStatus = serde_json::from_value(response).expect("decode legacy DTO");

        assert_eq!(
            with_safety
                .retained_payloads
                .map(|status| status.current_bytes),
            Some(4_096)
        );
        assert_eq!(with_safety.panic_strategy, HostPanicStrategy::Unwind);
        assert_eq!(host_only, with_safety.status);
    }
}
