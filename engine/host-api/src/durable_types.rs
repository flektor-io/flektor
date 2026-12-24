use crate::domain::context::{
    Baggage, ExecutionContext, ExecutionRef, InvocationTarget, Principal,
};
use crate::domain::error::{CoreError, ErrorCode, ErrorPhase};
use crate::domain::node::PromiseRef;
use crate::domain::runtime::Idempotency;
use crate::domain::state::{
    ErrorEvent, ExecutionView, FeatureDecisionCatalogDigest, FeatureDecisionSnapshot, FencingToken,
    RetentionPolicy,
};
use crate::domain::utils::JsonMap;
use crate::domain::workflow::{LimitMode, LimitSet, WorkflowStatus};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::durable_record::DurableExecution;
use crate::ports::BlobRef;
use crate::ports::InvocationOutcome;
pub const REDACTED_VALUE: &str = "••••";

pub const DURABLE_CONTROL_SCHEMA_VERSION: u16 = 1;
pub const MIN_DURABLE_CONTROL_SCHEMA_VERSION: u16 = 1;
pub const DURABLE_CONTROL_MIGRATION_BARRIER: u16 = 1;
pub const DEFAULT_MAX_SIGNAL_INBOX: usize = 256;
pub const DEFAULT_CHECKPOINT_INLINE_BYTES: usize = 100 * 1024;
pub const DEFAULT_MAX_SCHEDULE_BACKFILL: u32 = 100;

pub const MAX_CONTINUE_AS_NEW_LINEAGE: usize = 64;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "sink", rename_all = "camelCase")]
#[non_exhaustive]
pub enum ResponseSink {
    #[default]
    Reply,
    None,
    Promise {
        promise: PromiseRef,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum UnavailableReason {
    NoStableIdentity,
    NotFound,
    UnsupportedTarget,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "camelCase")]
pub enum InvocationOutput {
    Succeeded {
        value: Value,
        finished_at: DateTime<Utc>,
    },
    Failed {
        error: ErrorEvent,
        finished_at: DateTime<Utc>,
    },
    Expired {
        finished_at: DateTime<Utc>,
    },
    Unavailable {
        reason: UnavailableReason,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "camelCase")]
pub enum OutputState {
    Pending {
        status: WorkflowStatus,
        since: DateTime<Utc>,
    },
    Succeeded {
        value: Value,
        finished_at: DateTime<Utc>,
    },
    Failed {
        error: ErrorEvent,
        finished_at: DateTime<Utc>,
    },
    Expired {
        finished_at: DateTime<Utc>,
    },
    Unavailable {
        reason: UnavailableReason,
    },
}

impl OutputState {
    pub fn from_view(view: &ExecutionView, now: DateTime<Utc>) -> Self {
        let finished_at = view.finished_at.unwrap_or(now);
        if !view.status.is_terminal() {
            return Self::Pending {
                status: view.status,
                since: view.started_at.unwrap_or(now),
            };
        }
        if view
            .retention
            .as_ref()
            .and_then(|marks| marks.result_expires_at)
            .is_some_and(|expires_at| expires_at <= now)
        {
            return Self::Expired { finished_at };
        }
        if view.status == WorkflowStatus::Failed || view.status == WorkflowStatus::Cancelled {
            return Self::Failed {
                error: ErrorEvent {
                    code: if view.status == WorkflowStatus::Cancelled {
                        ErrorCode::Cancelled
                    } else {
                        ErrorCode::NodeFailed
                    },
                    phase: ErrorPhase::Persistence,
                    message: view
                        .termination_error
                        .clone()
                        .unwrap_or_else(|| view.status.to_string()),
                    attempt: 0,
                    behavior: None,
                    next_attempt_at: None,
                    details: JsonMap::new(),
                },
                finished_at,
            };
        }
        let value = view
            .definition
            .resolve_terminal_with_variables(&view.nodes, &view.variables)
            .ok()
            .flatten()
            .map_or_else(
                || Value::Object((*view.variables).clone()),
                |terminal| Value::Object(terminal.payload),
            );
        Self::Succeeded { value, finished_at }
    }

    pub fn into_attach(self) -> Result<InvocationOutput, CoreError> {
        match self {
            Self::Succeeded { value, finished_at } => {
                Ok(InvocationOutput::Succeeded { value, finished_at })
            }
            Self::Failed { error, finished_at } => {
                Ok(InvocationOutput::Failed { error, finished_at })
            }
            Self::Expired { finished_at } => Ok(InvocationOutput::Expired { finished_at }),
            Self::Pending { .. } => Err(CoreError::Message {
                message: "invocation output is still pending".into(),
            }),
            Self::Unavailable { reason } => Ok(InvocationOutput::Unavailable { reason }),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InvocationRequest {
    pub target: InvocationTarget,
    pub input: Value,
    pub idempotency: Idempotency,
    #[serde(default)]
    pub retention: Option<RetentionPolicy>,
    pub context: ExecutionContext,
    #[serde(default)]
    pub response_sink: ResponseSink,
}

impl InvocationRequest {
    pub fn validate(&self) -> Result<(), CoreError> {
        self.target.ensure_invokable()?;
        LimitSet::measure(
            &self.input,
            &LimitSet::default().with_mode(LimitMode::Enforce),
        )?;
        if let ResponseSink::Promise { promise } = &self.response_sink {
            promise.validate()?;
        }
        if let Some(retention) = &self.retention {
            retention
                .clone()
                .normalize()
                .map_err(|error| CoreError::InvalidCommand {
                    reason: error.to_string(),
                })?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ParentClosePolicy {
    #[default]
    Cancel,
    Terminate,
    Abandon,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DurableCheckpoint {
    pub invocation_id: String,
    pub attempt: i32,
    pub fencing_token: FencingToken,
    pub recorded_at: DateTime<Utc>,
    #[serde(default)]
    pub inline: Option<Value>,
    #[serde(default)]
    pub blob: Option<BlobRef>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "type")]
pub enum DurableControlMessage {
    Signal {
        request_id: String,
        name: String,
        sequence: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        handler_node: Option<String>,
    },
    Update {
        update_id: String,
        operation: String,
    },
    WakeWait {
        request_id: String,
        name: String,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DurableControlEvent {
    pub sequence: u64,
    pub execution: ExecutionRef,
    pub kind: String,
    pub before_revision: u64,
    pub after_revision: u64,
    pub occurred_at: DateTime<Utc>,
    #[serde(default)]
    pub payload: Value,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HeartbeatRequest {
    pub execution: ExecutionRef,
    pub invocation_id: String,
    pub owner_id: String,
    pub fencing_token: FencingToken,
    pub attempt: i32,
    #[serde(default)]
    pub checkpoint: Option<Value>,
    pub recorded_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HeartbeatReceipt {
    pub accepted: bool,
    pub checkpoint: Option<DurableCheckpoint>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChildWorkflowRequest {
    pub parent: ExecutionRef,
    pub child: ExecutionRef,
    pub workflow_id: String,
    pub version: String,
    pub event: Value,
    pub context: Value,
    pub variables: Value,
    pub feature_decision_catalog_digest: FeatureDecisionCatalogDigest,
    pub feature_decision_snapshot: FeatureDecisionSnapshot,
    #[serde(default)]
    pub metadata: Value,
    #[serde(default)]
    pub principal: Principal,
    #[serde(default)]
    pub baggage: Baggage,
    #[serde(default)]
    pub close_policy: ParentClosePolicy,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContinueAsNewRequest {
    pub current: ExecutionRef,
    pub next_run_id: String,
    pub event: Value,
    pub context: Value,
    pub variables: Value,
    pub feature_decision_catalog_digest: FeatureDecisionCatalogDigest,
    pub feature_decision_snapshot: FeatureDecisionSnapshot,
    #[serde(default)]
    pub metadata: Value,
}

#[derive(Clone, Debug)]
pub struct DurableInvocationReceipt {
    pub execution: ExecutionRef,
    pub outcome: InvocationOutcome,
    pub view: DurableExecution,
}

pub struct DurableJson;

impl DurableJson {
    pub fn redact_json(value: &Value) -> Value {
        match value {
            Value::Object(object) => Value::Object(
                object
                    .iter()
                    .map(|(key, value)| {
                        let normalized = key.to_ascii_lowercase();
                        let value = if [
                            "authorization",
                            "access_token",
                            "refresh_token",
                            "token",
                            "id_token",
                            "client_secret",
                            "secret",
                            "password",
                            "api_key",
                            "x-api-key",
                        ]
                        .contains(&normalized.as_str())
                        {
                            Value::String(REDACTED_VALUE.into())
                        } else {
                            DurableJson::redact_json(value)
                        };
                        (key.clone(), value)
                    })
                    .collect(),
            ),
            Value::Array(items) => {
                Value::Array(items.iter().map(DurableJson::redact_json).collect())
            }
            other => other.clone(),
        }
    }

    pub fn derive_run_id(execution_id: &str, revision: u64, seed: &str) -> String {
        let mut digest = Sha256::new();
        digest.update(execution_id.as_bytes());
        digest.update([0]);
        digest.update(revision.to_string().as_bytes());
        digest.update([0]);
        digest.update(seed.as_bytes());
        format!("run_{}", hex::encode(digest.finalize()))
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::context::{DefinitionHash, ExecutionRef, InvocationTarget};
    use crate::domain::state::{ExecutionView, NORMALIZED_SCHEMA_VERSION, RetentionMarks};
    use crate::domain::utils::ENGINE_SEMANTICS_VERSION;
    use crate::domain::workflow::{WorkflowDocument, WorkflowStatus};
    use std::sync::Arc;

    use crate::durable_types::{DurableJson, OutputState, REDACTED_VALUE, Utc};

    #[test]
    fn every_workflow_status_maps_to_its_own_output_state() {
        // Arrange
        let mut view = ExecutionView {
            schema_version: NORMALIZED_SCHEMA_VERSION,
            engine_semantics: ENGINE_SEMANTICS_VERSION,
            pinned_protocol: None,
            program: None,
            random_seed: None,
            generation: 0,
            execution: ExecutionRef::new("output-state", "run-0").unwrap(),
            target: InvocationTarget::default(),
            definition: Arc::new(WorkflowDocument::default()),
            definition_hash: DefinitionHash::legacy_empty(),
            event: Default::default(),
            context: Default::default(),
            config: Default::default(),
            runtime_config_revision: None,
            runtime_config_fingerprint: None,
            feature_decision_catalog_digest: Default::default(),
            feature_decision_snapshot: Default::default(),
            workflow_circuit_admission: None,
            extensions_state: Default::default(),
            workflow_extension_state: Default::default(),
            workflow_extension_journal_changes: Default::default(),
            extension_versions: Default::default(),
            variables: Default::default(),
            state: Default::default(),
            kv_state: Default::default(),
            status: WorkflowStatus::Running,
            revision: 1,
            pending_invocations: Default::default(),
            metadata: Default::default(),
            started_at: Some(Utc::now()),
            finished_at: None,
            termination_error: None,
            retention: None,
            timeline: Default::default(),
            timeline_boundary: None,
            incidents: Vec::new(),
            nodes: Default::default(),
            hook_results: Vec::new(),
            control: Default::default(),
            pins: Default::default(),
        };
        let now = Utc::now();

        // Act
        let pending = OutputState::from_view(&view, now);
        view.status = WorkflowStatus::Succeeded;
        view.finished_at = Some(now);
        let succeeded = OutputState::from_view(&view, now);
        view.status = WorkflowStatus::Failed;
        view.termination_error = Some("failed".into());
        let failed = OutputState::from_view(&view, now);
        view.status = WorkflowStatus::Succeeded;
        view.retention = Some(RetentionMarks {
            result_expires_at: Some(now),
            ..Default::default()
        });
        let expired = OutputState::from_view(&view, now);

        // Assert
        assert!(matches!(pending, OutputState::Pending { .. }));
        assert!(matches!(succeeded, OutputState::Succeeded { .. }));
        assert!(matches!(failed, OutputState::Failed { .. }));
        assert!(matches!(expired, OutputState::Expired { .. }));
    }

    #[test]
    fn redaction_reaches_nested_keys_and_leaves_the_input_untouched() {
        // Arrange
        let input = serde_json::json!({"nested": {"token": "secret", "ok": 1}});

        // Act
        let redacted = DurableJson::redact_json(&input);

        // Assert
        assert_eq!(input["nested"]["token"], "secret");
        assert_eq!(redacted["nested"]["token"], REDACTED_VALUE);
        assert_eq!(redacted["nested"]["ok"], 1);
    }
}
