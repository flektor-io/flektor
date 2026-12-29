use crate::domain::utils::JsonMap;

use crate::contracts::ports::CacheProvider;
use crate::contracts::ports::ENGINE_CONTRACT_DIGEST;
use crate::contracts::ports::{ExecutionStore, IdGenerator, JobQueue, Registry, RuntimePorts};
use crate::domain::context::{
    Clock, ExecutionContext, ExecutionRef, InvocationTarget, ProfileSelector,
};
use crate::domain::runtime::{Idempotency, PinnedProtocol, RequestFingerprint};
use crate::domain::state::{FeatureDecisionCatalogDigest, FeatureDecisionSnapshot};
use crate::domain::workflow::{ExecutionBinding, WorkflowRegistration};
use crate::engine::membership::DEFAULT_MEMBERSHIP_SAFETY_MARGIN_PERCENT;
use crate::engine::planner;
use chrono::{DateTime, Utc};
use std::sync::Arc;
use std::time::Duration;

pub struct Options {
    pub store: Arc<dyn ExecutionStore>,
    pub queue: Arc<dyn JobQueue>,
    pub registry: Arc<dyn Registry>,
    pub cache: Option<Arc<dyn CacheProvider>>,
    pub clock: Option<Arc<dyn Clock>>,
    pub id_gen: Option<Arc<dyn IdGenerator>>,
    pub ports: RuntimePorts,
    pub claim_lease: Duration,
    pub owner_id: String,
    pub planner: planner::Options,
}

/// Engine identity and membership lease settings supplied by a composition root.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct EngineIdentityOptions {
    cluster_id: String,
    pod_uid: Option<String>,
    contract_digest: String,
    membership_safety_margin_percent: u8,
}

impl EngineIdentityOptions {
    /// Creates engine identity options from the configured identity values.
    pub fn new(
        cluster_id: impl Into<String>,
        pod_uid: Option<String>,
        contract_digest: impl Into<String>,
        membership_safety_margin_percent: u8,
    ) -> Self {
        Self {
            cluster_id: cluster_id.into(),
            pod_uid,
            contract_digest: contract_digest.into(),
            membership_safety_margin_percent,
        }
    }

    /// Returns the cluster identifier sent with engine membership registration.
    pub fn cluster_id(&self) -> &str {
        &self.cluster_id
    }

    /// Returns the optional pod identifier sent with engine membership registration.
    pub fn pod_uid(&self) -> Option<&str> {
        self.pod_uid.as_deref()
    }

    /// Returns the engine contract digest sent with membership registration.
    pub fn contract_digest(&self) -> &str {
        &self.contract_digest
    }

    /// Returns the membership lease safety margin percentage.
    pub fn membership_safety_margin_percent(&self) -> u8 {
        self.membership_safety_margin_percent
    }
}

impl Default for EngineIdentityOptions {
    fn default() -> Self {
        Self {
            cluster_id: "flektor".into(),
            pod_uid: None,
            contract_digest: ENGINE_CONTRACT_DIGEST.into(),
            membership_safety_margin_percent: DEFAULT_MEMBERSHIP_SAFETY_MARGIN_PERCENT,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct StartOptions {
    pub include_node_outputs: bool,
    /// May shorten the workflow's declared timeout, but cannot extend or add one.
    pub timeout_ms: Option<u64>,
    pub execution: Option<ExecutionRef>,
    pub target: Option<InvocationTarget>,
    pub metadata: ExecutionContext,
    pub variables: JsonMap,
    pub idempotency: Idempotency,
    pub keyless_bucket_count: Option<u16>,
    pub keyless_bucket: Option<u16>,
    pub fingerprint: Option<RequestFingerprint>,
    pub idempotency_expires_at: Option<DateTime<Utc>>,
    pub pinned_protocol: Option<PinnedProtocol>,
    pub profile: Option<ProfileSelector>,
    pub runtime_config_revision: Option<String>,
    pub runtime_config_fingerprint: Option<String>,
    pub feature_decision_catalog_digest: FeatureDecisionCatalogDigest,
    pub feature_decision_snapshot: FeatureDecisionSnapshot,
    /// Selected extension registration used by the common durable start path.
    ///
    /// Graph starts leave this unset. Core retains only the common owner/digest pin in the
    /// execution view; the registered module remains the owner of the opaque artifact.
    pub(crate) workflow_registration: Option<WorkflowRegistration>,
    /// Selected Graph registration binding. The document remains the runtime definition, while
    /// the binding records its independently versioned registry release.
    pub(crate) graph_registration_binding: Option<ExecutionBinding>,
}
