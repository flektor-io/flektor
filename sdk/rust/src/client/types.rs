use super::*;
#[cfg(feature = "protocol")]
use base64::engine::general_purpose::STANDARD;

#[cfg(feature = "protocol")]
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
/// Acknowledgment returned after registering a workflow definition.
#[allow(missing_docs)]
pub struct WorkflowRegistration {
    pub workflow_id: String,
    pub workflow_version: String,
    pub reference: WorkflowRef,
    pub digest: String,
    pub status: String,
    pub duplicate: bool,
    pub outcome: String,
}

#[cfg(feature = "protocol")]
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
/// Protocol request data prepared for workflow registration.
#[allow(missing_docs)]
pub struct WorkflowRegistrationRequest {
    pub method_path: &'static str,
    pub workflow_id: String,
    pub workflow_version: String,
    pub request: Value,
}

#[cfg(feature = "protocol")]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
/// Builds a protocol registration request from a workflow source.
#[allow(missing_docs)]
pub trait WorkflowRegistrationSource {
    /// Builds a registration request for `scope` and `worker_id`.
    fn registration_request(
        &self,
        scope: &Scope,
        worker_id: &str,
    ) -> Result<WorkflowRegistrationRequest, FlektorError>;
}

#[cfg(feature = "protocol")]
impl WorkflowRegistrationSource for Workflow {
    fn registration_request(
        &self,
        scope: &Scope,
        worker_id: &str,
    ) -> Result<WorkflowRegistrationRequest, FlektorError> {
        self.json().registration_request(scope, worker_id)
    }
}

#[cfg(feature = "protocol")]
impl WorkflowRegistrationSource for Value {
    fn registration_request(
        &self,
        scope: &Scope,
        _worker_id: &str,
    ) -> Result<WorkflowRegistrationRequest, FlektorError> {
        let workflow_id = self
            .pointer("/workflow/id")
            .and_then(Value::as_str)
            .ok_or(FlektorError::MissingResponse("workflow.id"))?
            .to_owned();
        let workflow_version = self
            .pointer("/workflow/version")
            .and_then(Value::as_str)
            .unwrap_or("1.0.0")
            .to_owned();
        let request_id = format!("flektor-rust-sdk-register-{}", uuid::Uuid::new_v4());
        let idempotency_key = format!("flektor-rust-sdk-register-{workflow_id}-{workflow_version}");
        Ok(WorkflowRegistrationRequest {
            method_path: "/flektor.control.v1.ControlService/RegisterGraphWorkflow",
            workflow_id: workflow_id.clone(),
            workflow_version: workflow_version.clone(),
            request: json!({
                "scope": scope,
                "requestId": request_id,
                "idempotencyKey": idempotency_key,
                "workflowId": workflow_id,
                "workflowVersion": workflow_version,
                "documentJson": STANDARD.encode(serde_json::to_vec(self)?),
            }),
        })
    }
}

#[cfg(feature = "protocol")]
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Organization, project, and environment that scope Host operations.
#[allow(missing_docs)]
pub struct Scope {
    pub organization: String,
    pub project: String,
    pub environment: String,
}

#[cfg(feature = "protocol")]
impl Scope {
    /// Creates a scope from its organization, project, and environment identifiers.
    pub fn new(
        organization: impl Into<String>,
        project: impl Into<String>,
        environment: impl Into<String>,
    ) -> Self {
        Self {
            organization: organization.into(),
            project: project.into(),
            environment: environment.into(),
        }
    }

    /// Returns a scope for another project in the same organization and environment.
    pub fn with_project(&self, project: impl Into<String>) -> Self {
        Self::new(&self.organization, project, &self.environment)
    }

    /// Returns a scope for another environment in the same organization and project.
    pub fn with_environment(&self, environment: impl Into<String>) -> Self {
        Self::new(&self.organization, &self.project, environment)
    }

    pub(crate) fn is_valid(&self) -> bool {
        [
            self.organization.as_str(),
            self.project.as_str(),
            self.environment.as_str(),
        ]
        .into_iter()
        .all(|component| !component.trim().is_empty() && component.trim() == component)
    }
}

#[cfg(feature = "protocol")]
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// One resolved Host configuration value and its source metadata.
#[allow(missing_docs)]
pub struct EffectiveConfigEntry {
    pub path: String,
    pub value_json: String,
    pub origin: String,
    pub mutability: String,
    #[serde(default)]
    #[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
    pub pending_restart: bool,
    #[serde(default)]
    pub desired_value_json: String,
}

#[cfg(feature = "protocol")]
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Resolved Host configuration, revision, and reload diagnostics.
#[allow(missing_docs)]
pub struct EffectiveConfig {
    pub revision: String,
    pub fingerprint: String,
    pub entries: Vec<EffectiveConfigEntry>,
    #[serde(default)]
    #[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
    pub pending_restart_paths: Vec<String>,
    #[serde(default)]
    pub desired_revision: String,
    #[serde(default)]
    pub reloads_applied: u64,
    #[serde(default)]
    pub reloads_rejected: u64,
    #[serde(default)]
    pub last_error: String,
    #[serde(default)]
    pub apply_failed_reloads: u64,
    #[serde(default)]
    pub configuration_revision: u64,
    #[serde(default)]
    pub last_rejection: Option<RuntimeConfigRejection>,
}

#[cfg(feature = "protocol")]
#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Stable execution and run identifiers used by Control API calls.
#[allow(missing_docs)]
pub struct ExecutionRef {
    pub execution_id: String,
    pub run_id: String,
}

#[cfg(feature = "protocol")]
impl ExecutionRef {
    /// Creates a reference from an execution id and run id.
    pub fn new(execution_id: impl Into<String>, run_id: impl Into<String>) -> Self {
        Self {
            execution_id: execution_id.into(),
            run_id: run_id.into(),
        }
    }
}

#[cfg(feature = "protocol")]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
/// SDK-facing alias for an execution and run reference.
#[allow(missing_docs)]
pub type SdkExecutionRef = ExecutionRef;

#[cfg(feature = "protocol")]
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Summary of execution identity, status, and timestamps.
#[allow(missing_docs)]
pub struct ExecutionSummary {
    pub execution: Option<ExecutionRef>,
    pub workflow_id: String,
    pub workflow_version: String,
    pub status: ExecutionStatus,
    pub revision: i64,
    pub generation: i64,
    pub started_at: String,
    pub finished_at: String,
    pub updated_at: String,
    #[serde(default)]
    #[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
    pub history_limit_warning: bool,
}

#[cfg(feature = "protocol")]
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Execution state, pinned definition, runtime profile, and raw payload.
#[allow(missing_docs)]
pub struct ExecutionSnapshot {
    pub execution: ExecutionRef,
    pub workflow_id: String,
    pub workflow_version: String,
    pub status: ExecutionStatus,
    pub revision: i64,
    pub output: Option<Value>,
    pub definition: Option<ExecutionDefinitionPin>,
    pub runtime_profile: Option<ExecutionProfilePin>,
    pub raw: Value,
}

#[cfg(feature = "protocol")]
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Definition identity and digest pinned by an execution.
#[allow(missing_docs)]
pub struct ExecutionDefinitionPin {
    pub scope: String,
    pub definition_id: String,
    pub version: String,
    pub digest: String,
    pub version_tag: String,
}

#[cfg(feature = "protocol")]
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Runtime profile version and fingerprints pinned by an execution.
#[allow(missing_docs)]
pub struct ExecutionProfilePin {
    pub profile_id: String,
    pub version: u64,
    pub scope: String,
    pub fingerprint: String,
    pub config_fingerprint: String,
    pub secret_targets: Vec<String>,
    pub resolved_at: String,
}

#[cfg(feature = "protocol")]
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// One page of execution summaries and its next-page token.
#[allow(missing_docs)]
pub struct ExecutionPage {
    pub executions: Vec<ExecutionSummary>,
    pub next_page_token: String,
    pub read_at: String,
}

#[cfg(feature = "protocol")]
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// One page of execution history and its retained range.
#[allow(missing_docs)]
pub struct TimelinePage {
    pub entries: Vec<Value>,
    pub next_page_token: String,
    #[serde(deserialize_with = "protobuf_integer::deserialize_u64")]
    #[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
    pub available_from: u64,
}

#[cfg(feature = "protocol")]
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Acknowledgment and revision returned for an execution control command.
#[allow(missing_docs)]
pub struct ControlReceipt {
    #[serde(default)]
    #[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
    pub command_id: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub execution: Option<ExecutionRef>,
    #[serde(default, deserialize_with = "protobuf_integer::deserialize_i64")]
    pub applied_revision: i64,
    #[serde(default)]
    pub actor: String,
    #[serde(default)]
    pub reason: String,
    #[serde(default)]
    pub received_at: String,
    #[serde(default)]
    pub applied_at: String,
    #[serde(default)]
    pub message: String,
}

#[cfg(feature = "protocol")]
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Revision-checked control command scoped to a Host environment.
#[allow(missing_docs)]
pub struct ControlRequest {
    pub action: String,
    pub reason: String,
    pub command_id: String,
    pub expected_revision: i64,
    pub scope: Scope,
}

#[cfg(feature = "protocol")]
impl Default for ControlRequest {
    fn default() -> Self {
        Self {
            action: String::new(),
            reason: String::new(),
            command_id: String::new(),
            expected_revision: 0,
            scope: Scope::new(String::new(), String::new(), String::new()),
        }
    }
}

#[cfg(feature = "protocol")]
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Redacted identity metadata for a human workflow action.
#[allow(missing_docs)]
pub struct HumanPrincipal {
    pub subject_digest: String,
    pub label: String,
    pub audience: String,
}

#[cfg(feature = "protocol")]
#[derive(Clone, Debug)]
#[non_exhaustive]
/// Control command applied to an execution or workflow wait.
#[allow(missing_docs)]
pub enum ControlAction {
    Pause,
    Resume,
    Cancel,
    Terminate,
    RerunFrom {
        node: String,
    },
    ResumeSaga,
    WakeWait {
        node: String,
        payload: Value,
    },
    ResumeFromBreakpoint {
        execution_id: String,
        node_id: String,
        mode: String,
    },
    CompleteHumanTask {
        task_id: String,
        input: Value,
        principal: HumanPrincipal,
        form_fingerprint: String,
    },
    RejectHumanTask {
        task_id: String,
        input: Value,
        reason: String,
        principal: HumanPrincipal,
    },
    CancelHumanTask {
        task_id: String,
        reason: String,
    },
    RestartFromPrefix {
        up_to_sequence: u64,
        target_definition: Value,
        target_version: String,
        preview_digest: String,
        preview_expires_at: String,
    },
    RestartAsNew {
        target_definition: Value,
        target_version: String,
    },
    ResetToPoint {
        up_to_sequence: u64,
        preview_digest: String,
        preview_expires_at: String,
    },
    Reschedule {
        item_id: String,
        expected_revision: i64,
        run_at: String,
        reason: String,
        actor: String,
        idempotency_key: String,
    },
    Dequeue {
        item_id: String,
        expected_revision: i64,
        reason: String,
        actor: String,
        idempotency_key: String,
    },
    Custom {
        action: String,
        fields: serde_json::Map<String, Value>,
    },
}

#[cfg(feature = "protocol")]
impl ControlAction {
    /// Encodes a JSON document for a protobuf `bytes` field.
    fn bytes_value(document: &Value) -> Value {
        Value::String(STANDARD.encode(document.to_string()))
    }

    pub(super) fn as_value(&self) -> Value {
        let (name, fields) = match self {
            Self::Pause => ("pause", serde_json::Map::new()),
            Self::Resume => ("resume", serde_json::Map::new()),
            Self::Cancel => ("cancel", serde_json::Map::new()),
            Self::Terminate => ("terminate", serde_json::Map::new()),
            Self::RerunFrom { node } => (
                "rerunFrom",
                serde_json::Map::from_iter([(String::from("node"), json!(node))]),
            ),
            Self::ResumeSaga => ("resumeSaga", serde_json::Map::new()),
            Self::WakeWait { node, payload } => (
                "wakeWait",
                serde_json::Map::from_iter([
                    (String::from("node"), json!(node)),
                    (String::from("payloadJson"), Self::bytes_value(payload)),
                ]),
            ),
            Self::ResumeFromBreakpoint {
                execution_id,
                node_id,
                mode,
            } => (
                "resumeFromBreakpoint",
                serde_json::Map::from_iter([
                    (String::from("executionId"), json!(execution_id)),
                    (String::from("nodeId"), json!(node_id)),
                    (String::from("mode"), json!(mode)),
                ]),
            ),
            Self::RestartAsNew {
                target_definition,
                target_version,
            } => (
                "restartAsNew",
                serde_json::Map::from_iter([
                    (
                        String::from("targetDefinitionJson"),
                        Self::bytes_value(target_definition),
                    ),
                    (String::from("targetVersion"), json!(target_version)),
                ]),
            ),
            Self::CompleteHumanTask {
                task_id,
                input,
                principal,
                form_fingerprint,
            } => (
                "completeHumanTask",
                serde_json::Map::from_iter([
                    (String::from("taskId"), json!(task_id)),
                    (String::from("inputJson"), Self::bytes_value(input)),
                    (String::from("principal"), json!(principal)),
                    (String::from("formFingerprint"), json!(form_fingerprint)),
                ]),
            ),
            Self::RejectHumanTask {
                task_id,
                input,
                reason,
                principal,
            } => (
                "rejectHumanTask",
                serde_json::Map::from_iter([
                    (String::from("taskId"), json!(task_id)),
                    (String::from("inputJson"), Self::bytes_value(input)),
                    (String::from("reason"), json!(reason)),
                    (String::from("principal"), json!(principal)),
                ]),
            ),
            Self::CancelHumanTask { task_id, reason } => (
                "cancelHumanTask",
                serde_json::Map::from_iter([
                    (String::from("taskId"), json!(task_id)),
                    (String::from("reason"), json!(reason)),
                ]),
            ),
            Self::RestartFromPrefix {
                up_to_sequence,
                target_definition,
                target_version,
                preview_digest,
                preview_expires_at,
            } => (
                "restartFromPrefix",
                serde_json::Map::from_iter([
                    (String::from("upToSequence"), json!(up_to_sequence)),
                    (
                        String::from("targetDefinitionJson"),
                        Self::bytes_value(target_definition),
                    ),
                    (String::from("targetVersion"), json!(target_version)),
                    (String::from("previewDigest"), json!(preview_digest)),
                    (String::from("previewExpiresAt"), json!(preview_expires_at)),
                ]),
            ),
            Self::ResetToPoint {
                up_to_sequence,
                preview_digest,
                preview_expires_at,
            } => (
                "resetToPoint",
                serde_json::Map::from_iter([
                    (String::from("upToSequence"), json!(up_to_sequence)),
                    (String::from("previewDigest"), json!(preview_digest)),
                    (String::from("previewExpiresAt"), json!(preview_expires_at)),
                ]),
            ),
            Self::Reschedule {
                item_id,
                expected_revision,
                run_at,
                reason,
                actor,
                idempotency_key,
            } => (
                "reschedule",
                serde_json::Map::from_iter([
                    (String::from("itemId"), json!(item_id)),
                    (String::from("expectedRevision"), json!(expected_revision)),
                    (String::from("runAt"), json!(run_at)),
                    (String::from("reason"), json!(reason)),
                    (String::from("actor"), json!(actor)),
                    (String::from("idempotencyKey"), json!(idempotency_key)),
                ]),
            ),
            Self::Dequeue {
                item_id,
                expected_revision,
                reason,
                actor,
                idempotency_key,
            } => (
                "dequeue",
                serde_json::Map::from_iter([
                    (String::from("itemId"), json!(item_id)),
                    (String::from("expectedRevision"), json!(expected_revision)),
                    (String::from("reason"), json!(reason)),
                    (String::from("actor"), json!(actor)),
                    (String::from("idempotencyKey"), json!(idempotency_key)),
                ]),
            ),
            Self::Custom { action, fields } => (action.as_str(), fields.clone()),
        };
        // The Host reads the protobuf JSON form of the `action` oneof.
        let mut object = serde_json::Map::new();
        object.insert(name.to_owned(), Value::Object(fields));
        Value::Object(object)
    }
}

#[cfg(feature = "protocol")]
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Status and timing information for a pending execution operation.
#[allow(missing_docs)]
pub struct PendingStatus {
    pub execution: Option<ExecutionRef>,
    pub revision: i64,
    pub gate: Option<Value>,
    pub admission: String,
    pub blocked_reason: String,
    pub queue: String,
}

#[cfg(feature = "protocol")]
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Receipt for an operator gate applied to a pending execution.
#[allow(missing_docs)]
pub struct PendingGateReceipt {
    pub gate: Option<Value>,
    pub duplicate: bool,
}

#[cfg(feature = "protocol")]
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Trace and input capture options for an execution.
#[allow(missing_docs)]
pub struct CaptureSettings {
    pub revision: i64,
    pub outputs_enabled: bool,
}

#[cfg(feature = "protocol")]
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Portable execution history and inputs for offline replay.
#[allow(missing_docs)]
pub struct ReplayExport {
    pub replay_json: Option<String>,
    pub history_complete: bool,
    pub exported_at: String,
}

/// Selects the runtime profile applied when an execution is admitted.
///
/// A missing version selects the latest profile at admission; a supplied version pins the
/// execution to that profile revision.
#[cfg(feature = "protocol")]
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[non_exhaustive]
/// Selector for the latest or a pinned runtime profile version.
#[allow(missing_docs)]
pub struct RuntimeProfileSelector {
    pub profile_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
    pub version: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
}

#[cfg(feature = "protocol")]
impl RuntimeProfileSelector {
    /// Selects the latest available version of a profile.
    pub fn latest(profile_id: impl Into<String>) -> Self {
        Self {
            profile_id: profile_id.into(),
            version: None,
            namespace: None,
        }
    }

    /// Selects one exact version of a profile.
    pub fn pinned(profile_id: impl Into<String>, version: u64) -> Self {
        Self {
            profile_id: profile_id.into(),
            version: Some(version),
            namespace: None,
        }
    }

    /// Restricts profile lookup to a namespace.
    pub fn with_namespace(mut self, namespace: impl Into<String>) -> Self {
        self.namespace = Some(namespace.into());
        self
    }
}
