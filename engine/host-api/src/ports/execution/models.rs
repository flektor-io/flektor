//! Execution requests, receipts, claims, and journal read models.

use crate::domain::context::{ExecutionRef, ProductScope};
use crate::domain::error::CoreError;
use crate::domain::runtime::{Idempotency, RequestFingerprint};
use crate::domain::state::{
    ErrorEvent, ExecutionView, FencingToken, Job, NodeState, TIMELINE_BOUNDARY_VERSION,
    TimelineBoundary,
};
use crate::domain::utils::{CanonicalJson, Component, JsonMap};
use crate::domain::workflow::{MigrationEvent, MigrationReceipt, SuspensionCause};
use crate::ports::BlobRef;
use crate::ports::execution::effects::TransitionCommit;
use crate::ports::execution::transition::{JsonMapDelta, NodeMapDelta};
use crate::telemetry::metrics::Metrics;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Arc;

pub const MAX_EXECUTION_SCAN_PAGE_SIZE: usize = 256;
pub const DEFAULT_EXECUTION_SCAN_PAGE_SIZE: usize = MAX_EXECUTION_SCAN_PAGE_SIZE;

/// Counts registrations removed while offboarding one organization.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OrganizationRegistrationRemoval {
    pub workflows: usize,
    pub entities: usize,
    pub source_bindings: usize,
}

/// Opaque position for scanning durable execution snapshots in deterministic order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExecutionScanCursor {
    /// Immutable identity fields used by the backend's stable ordering.
    pub execution_id: String,
    pub run_id: String,
}

/// One page from a complete, keyset-paginated execution scan.
#[derive(Clone, Debug, Default)]
pub struct ExecutionScanPage {
    pub executions: Vec<ExecutionView>,
    pub next_cursor: Option<ExecutionScanCursor>,
}
use std::time::Duration;

pub const MAX_EXTERNAL_EXECUTION_RECEIPT_BYTES: usize = 128 * 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExternalExecutionJournalRequest {
    pub connector: String,
    pub invocation_id: String,
    pub fingerprint: String,
}

impl ExternalExecutionJournalRequest {
    pub fn validate(&self) -> Result<(), CoreError> {
        if !matches!(
            self.connector.as_str(),
            "python" | "shell" | "docker" | "kubernetes" | "ssh"
        ) {
            return Err(CoreError::InvalidCommand {
                reason: "external execution journal connector is invalid".into(),
            });
        }
        Component::validate(&self.invocation_id, "external invocation_id")?;
        let Some(digest) = self.fingerprint.strip_prefix("sha256:") else {
            return Err(CoreError::InvalidCommand {
                reason: "external execution fingerprint must be a SHA-256 digest".into(),
            });
        };
        if digest.len() != 64 || !digest.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(CoreError::InvalidCommand {
                reason: "external execution fingerprint must be a SHA-256 digest".into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExternalExecutionJournalClaim {
    pub claim_id: i64,
    pub request: ExternalExecutionJournalRequest,
}

impl ExternalExecutionJournalClaim {
    pub fn validate(&self) -> Result<(), CoreError> {
        self.request.validate()?;
        if self.claim_id <= 0 {
            return Err(CoreError::InvalidFencing);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum ExternalExecutionJournalClaimOutcome {
    Claimed {
        claim: ExternalExecutionJournalClaim,
    },
    InProgress {
        claim: ExternalExecutionJournalClaim,
    },
    Completed {
        receipt: Vec<u8>,
    },
    Conflict,
}

#[derive(Clone, Debug)]
pub struct StartRequest {
    pub view: ExecutionView,
    pub jobs: Vec<Job>,
    pub idempotency: Idempotency,
    pub fingerprint: Option<RequestFingerprint>,
    pub idempotency_expires_at: Option<DateTime<Utc>>,
    pub restart: Option<RestartLink>,
}

impl StartRequest {
    pub fn new(view: ExecutionView, jobs: Vec<Job>) -> Self {
        Self {
            view,
            jobs,
            idempotency: Idempotency::None,
            fingerprint: None,
            idempotency_expires_at: None,
            restart: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InvocationOutcome {
    Created,
    Deduplicated,
    Conflict { existing: RequestFingerprint },
}

#[derive(Clone, Debug)]
pub struct InvocationReceipt {
    pub execution: ExecutionRef,
    pub outcome: InvocationOutcome,
    pub view: ExecutionView,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SuccessfulExecutionRef {
    pub execution: ExecutionRef,
    pub finished_at: DateTime<Utc>,
    pub fully_skipped: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ExecutionEvent {
    pub event_schema_version: i32,
    pub sequence: u64,
    pub transition_id: String,
    pub execution: ExecutionRef,
    pub generation: i64,
    pub revision: i64,
    pub kind: String,
    pub at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub before: Option<Arc<ExecutionView>>,
    pub after: Arc<ExecutionView>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cause: Option<SuspensionCause>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<ErrorEvent>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub migration: Option<MigrationEvent>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecutionEventPage {
    pub events: Vec<ExecutionEvent>,
    /// Exclusive cursor for the next read, equal to the last returned event sequence.
    pub next_sequence: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub available_from: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RestartLink {
    pub restarted_from: ExecutionRef,
    pub restarted_execution: ExecutionRef,
    pub up_to_sequence: u64,
    pub restarted_at: DateTime<Utc>,
    pub reason: String,
}

pub const DEFAULT_REPLAY_PAGE_SIZE: usize = 64;
pub const MAX_REPLAY_PAGE_SIZE: usize = 256;

pub struct BatchCommitResult {
    pub transition_id: String,
    pub outcome: Result<TransitionCommit, CoreError>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PersistenceCapabilities {
    pub atomic_commit: bool,
    pub idempotent_commit: bool,
    pub replay: bool,
    pub leases: bool,
    pub outbox: bool,
    #[serde(default)]
    pub migration_apply: bool,
}

impl PersistenceCapabilities {
    pub const fn durable() -> Self {
        Self {
            atomic_commit: true,
            idempotent_commit: true,
            replay: true,
            leases: true,
            outbox: true,
            migration_apply: false,
        }
    }

    pub fn missing(self) -> Vec<&'static str> {
        [
            (self.atomic_commit, "atomic_commit"),
            (self.idempotent_commit, "idempotent_commit"),
            (self.replay, "replay"),
            (self.leases, "leases"),
            (self.outbox, "outbox"),
        ]
        .into_iter()
        .filter_map(|(available, name)| (!available).then_some(name))
        .collect()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MigrationReceiptRecord {
    pub fingerprint: String,
    pub receipt: MigrationReceipt,
}

impl MigrationReceiptRecord {
    pub fn validate(&self) -> Result<(), CoreError> {
        Component::validate(&self.fingerprint, "migration fingerprint")?;
        self.receipt
            .validate()
            .map_err(|_| CoreError::InvalidCommand {
                reason: "migration receipt is invalid".into(),
            })
    }
}

impl Default for PersistenceCapabilities {
    fn default() -> Self {
        Self::durable()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ControlReceiptIdentity {
    pub scope: ProductScope,
    pub execution: ExecutionRef,
    pub command_id: String,
}

impl ControlReceiptIdentity {
    pub fn validate(&self) -> Result<(), CoreError> {
        self.scope.validate()?;
        self.execution.validate()?;
        Component::validate(&self.command_id, "control command_id")
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ControlReceiptClaimRequest {
    pub identity: ControlReceiptIdentity,
    pub fingerprint: String,
    pub owner_id: String,
    pub lease_ms: u64,
}

impl ControlReceiptClaimRequest {
    pub fn validate(&self) -> Result<(), CoreError> {
        self.identity.validate()?;
        Component::validate(&self.fingerprint, "control fingerprint")?;
        Component::validate(&self.owner_id, "control claim owner")?;
        if self.lease_ms == 0 {
            return Err(CoreError::InvalidCommand {
                reason: "control receipt claim lease must be positive".into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ControlReceiptClaim {
    pub identity: ControlReceiptIdentity,
    pub fingerprint: String,
    pub owner_id: String,
    pub fence: u64,
    pub expires_at: DateTime<Utc>,
}

impl ControlReceiptClaim {
    pub fn validate(&self) -> Result<(), CoreError> {
        self.identity.validate()?;
        Component::validate(&self.fingerprint, "control fingerprint")?;
        Component::validate(&self.owner_id, "control claim owner")?;
        if self.fence == 0 {
            return Err(CoreError::InvalidCommand {
                reason: "control receipt claim fence must be positive".into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ControlReceiptRecord {
    pub fingerprint: String,
    pub receipt: Vec<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub applied_revision: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub applied_at: Option<DateTime<Utc>>,
}

impl ControlReceiptRecord {
    pub fn validate(&self) -> Result<(), CoreError> {
        Component::validate(&self.fingerprint, "control fingerprint")?;
        if self.receipt.is_empty() {
            return Err(CoreError::InvalidCommand {
                reason: "control receipt payload must not be empty".into(),
            });
        }
        if self.applied_revision.is_some_and(|revision| revision < 0)
            || self.applied_revision.is_some() != self.applied_at.is_some()
        {
            return Err(CoreError::InvalidCommand {
                reason: "control receipt commit metadata is invalid".into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum ControlReceiptClaimOutcome {
    Claimed {
        claim: ControlReceiptClaim,
    },
    Existing {
        record: ControlReceiptRecord,
    },
    Conflict {
        fingerprint: String,
    },
    InProgress {
        fingerprint: String,
        expires_at: DateTime<Utc>,
    },
}

#[derive(Clone, Debug)]
pub struct NodeClaimRequest {
    pub execution: ExecutionRef,
    pub node: String,
    pub invocation_id: String,
    pub generation: i64,
    pub owner_id: String,
    pub engine_instance_id: Option<String>,
    pub engine_epoch: Option<u64>,
    pub fencing_token: Option<FencingToken>,
    pub now: chrono::DateTime<chrono::Utc>,
    pub lease_duration: Duration,
}

#[derive(Clone, Debug)]
pub struct NodeClaimRenewal {
    pub execution: ExecutionRef,
    pub invocation_id: String,
    pub owner_id: String,
    pub engine_instance_id: Option<String>,
    pub engine_epoch: Option<u64>,
    pub fencing_token: FencingToken,
    pub now: chrono::DateTime<chrono::Utc>,
    pub lease_duration: Duration,
}

#[derive(Clone, Debug)]
pub struct NodeClaimRelease {
    pub execution: ExecutionRef,
    pub invocation_id: String,
    pub owner_id: String,
    pub engine_instance_id: Option<String>,
    pub engine_epoch: Option<u64>,
    pub fencing_token: FencingToken,
}

/// Generates identifiers for durable execution records.
pub trait IdGenerator: Send + Sync {
    /// Returns a newly generated identifier.
    fn new_id(&self) -> String;
}

pub struct ExecutionDelta;

impl ExecutionDelta {
    pub(super) fn json_map_delta(before: &JsonMap, after: &JsonMap) -> JsonMapDelta {
        let mut delta = JsonMapDelta::default();
        for (key, value) in after {
            if before.get(key) != Some(value) {
                delta.set.push((key.clone(), value.clone()));
            }
        }
        for key in before.keys() {
            if !after.contains_key(key) {
                delta.remove.push(key.clone());
            }
        }
        Metrics::dirty_entries_observed(delta.set.len().saturating_add(delta.remove.len()));
        delta
    }

    pub(super) fn node_map_delta(
        before: &BTreeMap<String, NodeState>,
        after: &BTreeMap<String, NodeState>,
    ) -> NodeMapDelta {
        let mut delta = NodeMapDelta::default();
        for (key, value) in after {
            if before.get(key).is_none_or(|previous| previous != value) {
                delta.set.push((key.clone(), value.clone()));
            }
        }
        for key in before.keys() {
            if !after.contains_key(key) {
                delta.remove.push(key.clone());
            }
        }
        delta
    }

    pub fn correlation_digest(scope: Option<&ProductScope>, name: &str, key: &str) -> String {
        let canonical = CanonicalJson::canonicalize(&serde_json::json!({
            "scope": scope.map(|scope| serde_json::to_value(scope).unwrap_or(Value::Null)),
            "name": name,
            "key": key,
        }));
        let bytes = serde_json::to_vec(&canonical).unwrap_or_default();
        BlobRef::content_hash(&bytes)
    }

    pub(super) fn timeline_boundary_for(view: &ExecutionView) -> TimelineBoundary {
        view.timeline_boundary
            .as_ref()
            .filter(|boundary| {
                boundary.version == TIMELINE_BOUNDARY_VERSION
                    && boundary.length == view.timeline.len()
            })
            .cloned()
            .unwrap_or_else(|| {
                Metrics::timeline_scanned(view.timeline.len());
                TimelineBoundary::from_timeline(&view.timeline)
            })
    }
}
