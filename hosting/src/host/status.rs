use chrono::{DateTime, Utc};
use std::collections::BTreeMap;
use std::time::Duration;

use crate::contracts::ports::EngineMembershipState;
use crate::core_runtime::internal::{RuntimeConfigRejection, WorkerLifecycle};
use crate::domain::context::WorkerState;
use crate::engine_core::host::host_state::HostLifecycleState;
use crate::engine_core::host::plugin_status::HostPluginPackageStatus;

pub(crate) const HOST_STATUS_ENTRY_LIMIT: usize = 256;
pub(crate) const HOST_STATUS_DEADLINE: Duration = Duration::from_millis(250);

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct StatusObservation {
    pub observed_at: DateTime<Utc>,
    pub source: &'static str,
    pub max_age_ms: Option<u64>,
}

impl StatusObservation {
    pub(crate) fn live() -> Self {
        Self {
            observed_at: Utc::now(),
            source: "live",
            max_age_ms: None,
        }
    }

    pub(crate) fn process_local() -> Self {
        Self {
            observed_at: Utc::now(),
            source: "process_local",
            max_age_ms: None,
        }
    }

    pub(crate) fn cached(observed_at: DateTime<Utc>) -> Self {
        Self {
            observed_at,
            source: "process_local",
            max_age_ms: None,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum HostStatusError {
    #[error("host status deadline exceeded")]
    DeadlineExceeded,
    #[error("workflow registry snapshot is unavailable")]
    RegistryUnavailable,
    #[error("active execution usage snapshot is unavailable")]
    UsageUnavailable,
    #[error("worker placement snapshot is unavailable")]
    WorkersUnavailable,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct HostStatus {
    pub lifecycle: HostLifecycleState,
    pub lifecycle_observation: StatusObservation,
    pub admission: AdmissionStatus,
    pub admission_observation: StatusObservation,
    pub config: ConfigStatus,
    pub registry: RegistryStatus,
    pub worker: WorkerStatus,
    pub membership: MembershipStatus,
    pub readiness: ReadinessStatus,
    pub packages: Vec<PackageStatus>,
    pub packages_truncated: bool,
    pub packages_observation: StatusObservation,
    pub plugin_packages: Vec<HostPluginPackageStatus>,
    pub plugin_packages_truncated: bool,
    pub plugin_packages_observation: StatusObservation,
    pub process_scoped_keys: Vec<String>,
    pub process_scoped_keys_observation: StatusObservation,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AdmissionStatus {
    Open,
    Paused,
    Unknown,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ConfigStatus {
    pub revision: String,
    pub fingerprint: String,
    pub loaded_at: Option<DateTime<Utc>>,
    pub desired_revision: Option<String>,
    pub pending_restart_paths: Vec<String>,
    pub dynamic_paths: Vec<String>,
    pub after_drain_paths: Vec<String>,
    pub restart_paths: Vec<String>,
    pub reloads_applied: u64,
    pub reloads_rejected: u64,
    pub apply_failed_reloads: u64,
    pub configuration_revision: u64,
    pub last_rejection: Option<RuntimeConfigRejection>,
    pub observation: StatusObservation,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RegistryStatus {
    pub catalog_fingerprint: String,
    pub workflow_tags: Vec<WorkflowTagStatus>,
    pub workflow_tags_truncated: bool,
    pub workflow_usage: Vec<WorkflowUsageStatus>,
    pub package_usage: Vec<PackageUsageStatus>,
    pub usage_approximate: bool,
    pub usage_truncated: bool,
    pub observation: StatusObservation,
    pub workflow_tags_observation: StatusObservation,
    pub usage_observation: StatusObservation,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct WorkflowTagStatus {
    pub registry_key: String,
    pub tag: String,
    pub version: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct WorkflowUsageStatus {
    pub workflow_id: String,
    pub version: String,
    pub active_executions: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PackageUsageStatus {
    pub package_id: String,
    pub version: String,
    pub active_executions: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct WorkerStatus {
    pub lifecycle: Option<WorkerLifecycle>,
    pub in_flight: usize,
    pub concurrency_effective: Option<usize>,
    pub active_workers: u64,
    pub draining_workers: u64,
    pub stale_workers: u64,
    pub observation: StatusObservation,
    pub placement_observation: StatusObservation,
}

impl WorkerStatus {
    pub(crate) fn count_worker(&mut self, state: WorkerState) {
        match state {
            WorkerState::Active => self.active_workers += 1,
            WorkerState::Draining => self.draining_workers += 1,
            WorkerState::Unavailable | WorkerState::Stale => self.stale_workers += 1,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct MembershipStatus {
    pub configured: bool,
    pub state: Option<EngineMembershipState>,
    pub epoch: Option<u64>,
    pub observation: StatusObservation,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ReadinessStatus {
    pub ready: bool,
    pub reasons: Vec<String>,
    pub listener_connections: BTreeMap<String, usize>,
    pub observation: StatusObservation,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PackageStatus {
    pub package_id: String,
    pub version: String,
    pub state: PackageCompositionState,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PackageCompositionState {
    ComposedInProcess,
}
