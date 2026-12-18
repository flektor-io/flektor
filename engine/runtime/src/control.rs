use crate::domain::utils::JsonMap;
use crate::domain::utils::Version;
use crate::domain::workflow::WorkflowDocument;

use serde::{Deserialize, Serialize};
use serde_json::{self, Value};

use crate::domain::state::{HumanTaskCompletion, PendingGate, PrincipalRef};
use crate::kernel::ControlCommand;
use crate::restart::{PreviewToken, RestartAsNewSelector};
use crate::{durable::ExecutionRef, error::CoreError};

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ControlScope {
    pub organization: String,
    pub namespace: String,
    pub environment: String,
}

impl ControlScope {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.organization.trim().is_empty()
            || self.namespace.trim().is_empty()
            || self.environment.trim().is_empty()
        {
            return Err(CoreError::InvalidCommand {
                reason: "control organization, project, and environment are required".into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PendingAdmissionState {
    Held,
    #[default]
    Pending,
    Running,
    Terminal,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingExecutionStatus {
    pub execution: ExecutionRef,
    pub revision: i64,
    pub gate: Option<PendingGate>,
    pub admission: PendingAdmissionState,
    pub blocked_reason: Option<String>,
    pub queue: Option<String>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BreakpointResumeMode {
    #[default]
    Node,
    Prefix,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum RemoteControlAction {
    Pause,
    Resume,
    Cancel,
    Terminate,
    RerunFrom {
        node: String,
    },
    ResumeFromBreakpoint {
        node: String,
        #[serde(default)]
        mode: BreakpointResumeMode,
    },
    ResumeSaga,
    RepinExecution {
        expected_revision: i64,
    },
    WakeWait {
        node: String,
        payload: JsonMap,
    },

    CompleteHumanTask {
        task_id: String,
        input: JsonMap,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        principal: Option<PrincipalRef>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        form_fingerprint: Option<String>,
    },
    RejectHumanTask {
        task_id: String,
        #[serde(default)]
        input: JsonMap,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        principal: Option<PrincipalRef>,
    },
    CancelHumanTask {
        task_id: String,
        reason: String,
    },

    RestartFromPrefix {
        up_to_sequence: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        target_definition: Option<Box<WorkflowDocument>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        target_version: Option<Version>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        preview_token: Option<PreviewToken>,
    },
    RestartAsNew {
        derive: RestartAsNewSelector,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        target_definition: Option<Box<WorkflowDocument>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        target_version: Option<Version>,
    },
    ResetToPoint {
        up_to_sequence: u64,
        preview_token: PreviewToken,
    },

    Reschedule {
        item_id: String,
        expected_revision: i64,
        run_at: chrono::DateTime<chrono::Utc>,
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
}

impl RemoteControlAction {
    pub fn validate(&self) -> Result<(), CoreError> {
        match self {
            Self::RerunFrom { node }
            | Self::ResumeFromBreakpoint { node, .. }
            | Self::WakeWait { node, .. }
                if node.trim().is_empty() =>
            {
                Err(CoreError::InvalidCommand { reason: "control node is required for rerun_from, resume_from_breakpoint and wake_wait"
                        .into(), })
            }
            Self::CompleteHumanTask { task_id, .. }
            | Self::RejectHumanTask { task_id, .. }
            | Self::CancelHumanTask { task_id, .. }
                if task_id.trim().is_empty() =>
            {
                Err(CoreError::InvalidCommand { reason: "control task_id is required for human task commands".into(), })
            }
            Self::CancelHumanTask { reason, .. } if reason.trim().is_empty() => Err(
                CoreError::InvalidCommand { reason: "cancelling a human task requires a reason".into() },
            ),
            Self::RepinExecution { expected_revision } if *expected_revision < 0 => Err(
                CoreError::InvalidCommand { reason: "repin expected_revision cannot be negative".into() },
            ),
            Self::RestartAsNew { derive, .. } => derive.validate(),
            Self::ResetToPoint { preview_token, .. } if preview_token.digest.trim().is_empty() => {
                Err(CoreError::InvalidCommand { reason: "reset_to_point preview digest is required".into(), })
            }
            Self::Reschedule {
                item_id,
                reason,
                actor,
                idempotency_key,
                ..
            }
            | Self::Dequeue {
                item_id,
                reason,
                actor,
                idempotency_key,
                ..
            } if item_id.trim().is_empty()
                || reason.trim().is_empty()
                || actor.trim().is_empty()
                || idempotency_key.trim().is_empty() =>
            {
                Err(CoreError::InvalidCommand { reason: "queue control requires item_id, reason, actor and idempotency_key".into(), })
            }
            _ => Ok(()),
        }
    }

    pub fn into_kernel(self, reason: String) -> ControlCommand {
        match self {
            Self::Pause => ControlCommand::Pause { reason },
            Self::Resume => ControlCommand::Resume,
            Self::Cancel => ControlCommand::Cancel { reason },
            Self::Terminate => ControlCommand::Terminate { reason },
            Self::RerunFrom { node } => ControlCommand::Rerun {
                from_node: Some(node),
            },
            Self::ResumeFromBreakpoint { node, mode } => {
                ControlCommand::ResumeFromBreakpoint { node, mode, reason }
            }
            Self::ResumeSaga => ControlCommand::ResumeSaga,
            Self::RepinExecution { expected_revision } => {
                ControlCommand::RepinExecution { expected_revision }
            }
            Self::WakeWait { node, payload } => ControlCommand::WakeWait { node, payload },
            Self::CompleteHumanTask {
                task_id,
                input,
                principal,
                form_fingerprint,
            } => ControlCommand::CompleteHumanTask {
                task_id,
                completion: HumanTaskCompletion {
                    input: Value::Object(input),
                    principal,
                    form_fingerprint,
                    request_correlation: Some(reason),
                    reason: None,
                },
            },
            Self::RejectHumanTask {
                task_id,
                input,
                reason: rejection,
                principal,
            } => ControlCommand::RejectHumanTask {
                task_id,
                completion: HumanTaskCompletion {
                    input: if input.is_empty() {
                        Value::Null
                    } else {
                        Value::Object(input)
                    },
                    principal,
                    request_correlation: Some(reason),
                    reason: rejection,
                    form_fingerprint: None,
                },
            },
            Self::CancelHumanTask { task_id, reason } => {
                ControlCommand::CancelHumanTask { task_id, reason }
            }
            Self::RestartFromPrefix {
                up_to_sequence,
                target_definition,
                target_version,
                preview_token,
            } => ControlCommand::RestartFromPrefix {
                up_to_sequence,
                target_definition: target_definition.map(|document| *document),
                target_version,
                preview_token,
                profile_override: None,
                reason,
            },
            Self::RestartAsNew {
                derive,
                target_definition,
                target_version,
            } => ControlCommand::RestartAsNew {
                derive,
                target_definition: target_definition.map(|document| *document),
                target_version,
                reason,
            },
            Self::ResetToPoint {
                up_to_sequence,
                preview_token,
            } => ControlCommand::ResetToPoint {
                up_to_sequence,
                preview_token,
                reason,
            },
            Self::Reschedule {
                item_id,
                expected_revision,
                run_at,
                reason,
                actor,
                idempotency_key,
            } => ControlCommand::Reschedule {
                item_id,
                expected_revision,
                run_at,
                reason,
                actor,
                idempotency_key,
            },
            Self::Dequeue {
                item_id,
                expected_revision,
                reason,
                actor,
                idempotency_key,
            } => ControlCommand::Dequeue {
                item_id,
                expected_revision,
                reason,
                actor,
                idempotency_key,
            },
        }
    }

    pub fn redacted_audit_payload(&self) -> Value {
        match self {
            Self::RerunFrom { node } => serde_json::json!({"node": node}),
            Self::ResumeFromBreakpoint { node, mode } => serde_json::json!({
                "node": node,
                "mode": mode,
            }),
            Self::WakeWait { node, .. } => serde_json::json!({
                "node": node,
                "payload": "[REDACTED]",
            }),

            Self::CompleteHumanTask { task_id, .. } => serde_json::json!({
                "taskId": task_id,
                "input": "[REDACTED]",
            }),
            Self::RejectHumanTask { task_id, .. } => serde_json::json!({
                "taskId": task_id,
                "input": "[REDACTED]",
            }),
            Self::CancelHumanTask { task_id, reason } => serde_json::json!({
                "taskId": task_id,
                "reason": reason,
            }),

            Self::RestartFromPrefix {
                up_to_sequence,
                target_version,
                ..
            } => serde_json::json!({
                "upToSequence": up_to_sequence,
                "targetVersion": target_version,
                "targetDefinition": "[REDACTED]",
                "previewToken": "[REDACTED]",
            }),
            Self::RestartAsNew { derive, .. } => serde_json::json!({
                "derive": derive.canonical(),
                "targetDefinition": "[REDACTED]",
            }),
            Self::ResetToPoint { up_to_sequence, .. } => serde_json::json!({
                "upToSequence": up_to_sequence,
                "previewToken": "[REDACTED]",
            }),
            _ => Value::Null,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecutionControlRequest {
    pub scope: ControlScope,
    pub execution: ExecutionRef,
    pub command_id: String,
    pub expected_revision: i64,
    pub reason: String,
    pub action: RemoteControlAction,
}

impl ExecutionControlRequest {
    pub fn validate(&self) -> Result<(), CoreError> {
        self.scope.validate()?;
        self.execution.validate()?;
        if self.command_id.trim().is_empty() {
            return Err(CoreError::InvalidCommand {
                reason: "control command_id is required".into(),
            });
        }
        if self.expected_revision < 0 {
            return Err(CoreError::InvalidCommand {
                reason: "control expected_revision cannot be negative".into(),
            });
        }
        if let RemoteControlAction::RepinExecution { expected_revision } = &self.action
            && *expected_revision != self.expected_revision
        {
            return Err(CoreError::InvalidCommand {
                reason: "repin expected_revision must match the control request".into(),
            });
        }
        if self.reason.trim().is_empty() {
            return Err(CoreError::InvalidCommand {
                reason: "control reason is required".into(),
            });
        }
        self.action.validate()
    }

    pub fn into_kernel(self) -> Result<ControlCommand, CoreError> {
        self.validate()?;
        Ok(self.action.into_kernel(self.reason))
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::utils::Version;
    use crate::domain::workflow::WorkflowDocument;

    use crate::control::{
        BreakpointResumeMode, ControlScope, ExecutionControlRequest, ExecutionRef, JsonMap,
        PrincipalRef, RemoteControlAction, Value,
    };

    fn request(action: RemoteControlAction) -> ExecutionControlRequest {
        ExecutionControlRequest {
            scope: ControlScope {
                organization: "test-org".into(),
                namespace: "acme".into(),
                environment: "prod".into(),
            },
            execution: ExecutionRef::new("execution", "run").unwrap(),
            command_id: "command".into(),
            expected_revision: 7,
            reason: "operator request".into(),
            action,
        }
    }

    #[test]
    fn remote_control_requires_scope_identity_and_audit_reason() {
        assert!(request(RemoteControlAction::Resume).validate().is_ok());
        let mut invalid = request(RemoteControlAction::Resume);
        invalid.reason.clear();
        assert!(invalid.validate().is_err());
        invalid.reason = "ok".into();
        invalid.execution = serde_json::from_value(serde_json::json!({
            "executionId": "execution",
            "runId": "",
        }))
        .expect("legacy empty run id");
        assert!(invalid.validate().is_err());
    }

    #[test]
    fn wake_payload_is_never_projected_to_audit() {
        let action = RemoteControlAction::WakeWait {
            node: "wait".into(),
            payload: JsonMap::from_iter([("secret".into(), Value::String("value".into()))]),
        };
        assert_eq!(action.redacted_audit_payload()["payload"], "[REDACTED]");
        assert!(
            !action
                .redacted_audit_payload()
                .to_string()
                .contains("value")
        );
    }

    #[test]
    fn a_human_task_completion_never_projects_its_form_values_to_audit() {
        let action = RemoteControlAction::CompleteHumanTask {
            task_id: "approve-refund".into(),
            input: JsonMap::from_iter([(
                "iban".into(),
                Value::String("ES9121000418450200051332".into()),
            )]),
            principal: Some(PrincipalRef::from_subject("operator@example.com")),
            form_fingerprint: None,
        };
        let audit = action.redacted_audit_payload();
        assert_eq!(audit["taskId"], "approve-refund");
        assert_eq!(audit["input"], "[REDACTED]");
        let encoded = audit.to_string();
        assert!(!encoded.contains("ES9121000418450200051332"));
        assert!(!encoded.contains("operator@example.com"));
    }

    #[test]
    fn human_task_commands_require_an_identifier_and_a_cancellation_reason() {
        assert!(
            RemoteControlAction::CompleteHumanTask {
                task_id: "  ".into(),
                input: JsonMap::new(),
                principal: None,
                form_fingerprint: None,
            }
            .validate()
            .is_err()
        );
        assert!(
            RemoteControlAction::CancelHumanTask {
                task_id: "approve".into(),
                reason: String::new(),
            }
            .validate()
            .is_err()
        );
        assert!(
            RemoteControlAction::CancelHumanTask {
                task_id: "approve".into(),
                reason: "superseded".into(),
            }
            .validate()
            .is_ok()
        );
    }

    #[test]
    fn remote_control_maps_every_action_and_rejects_incomplete_queue_commands() {
        let definition = WorkflowDocument::default();
        let actions = vec![
            RemoteControlAction::Pause,
            RemoteControlAction::Resume,
            RemoteControlAction::Cancel,
            RemoteControlAction::Terminate,
            RemoteControlAction::RerunFrom {
                node: "node".into(),
            },
            RemoteControlAction::ResumeFromBreakpoint {
                node: "node".into(),
                mode: BreakpointResumeMode::Node,
            },
            RemoteControlAction::ResumeSaga,
            RemoteControlAction::RepinExecution {
                expected_revision: 0,
            },
            RemoteControlAction::WakeWait {
                node: "wait".into(),
                payload: JsonMap::new(),
            },
            RemoteControlAction::CompleteHumanTask {
                task_id: "task".into(),
                input: JsonMap::new(),
                principal: None,
                form_fingerprint: Some("fingerprint".into()),
            },
            RemoteControlAction::RejectHumanTask {
                task_id: "task".into(),
                input: JsonMap::new(),
                reason: Some("invalid".into()),
                principal: None,
            },
            RemoteControlAction::CancelHumanTask {
                task_id: "task".into(),
                reason: "cancelled".into(),
            },
            RemoteControlAction::RestartFromPrefix {
                up_to_sequence: 3,
                target_definition: Some(Box::new(definition)),
                target_version: Some(Version::init()),
                preview_token: None,
            },
            RemoteControlAction::Reschedule {
                item_id: "item".into(),
                expected_revision: 4,
                run_at: chrono::Utc::now(),
                reason: "retry".into(),
                actor: "operator".into(),
                idempotency_key: "key".into(),
            },
            RemoteControlAction::Dequeue {
                item_id: "item".into(),
                expected_revision: 4,
                reason: "drop".into(),
                actor: "operator".into(),
                idempotency_key: "key".into(),
            },
        ];
        for action in actions {
            assert!(action.validate().is_ok());
            let _ = action.clone().into_kernel("reason".into());
            let _ = action.redacted_audit_payload();
        }
        assert!(
            RemoteControlAction::RerunFrom { node: " ".into() }
                .validate()
                .is_err()
        );
        assert!(
            RemoteControlAction::WakeWait {
                node: " ".into(),
                payload: JsonMap::new()
            }
            .validate()
            .is_err()
        );
        assert!(
            RemoteControlAction::ResumeFromBreakpoint {
                node: " ".into(),
                mode: BreakpointResumeMode::Node,
            }
            .validate()
            .is_err()
        );
        assert!(
            RemoteControlAction::RejectHumanTask {
                task_id: " ".into(),
                input: JsonMap::new(),
                reason: None,
                principal: None,
            }
            .validate()
            .is_err()
        );
        assert!(
            RemoteControlAction::Reschedule {
                item_id: " ".into(),
                expected_revision: 0,
                run_at: chrono::Utc::now(),
                reason: "reason".into(),
                actor: "actor".into(),
                idempotency_key: "key".into(),
            }
            .validate()
            .is_err()
        );
        let mut scope = ControlScope::default();
        assert!(scope.validate().is_err());
        scope.namespace = "namespace".into();
        assert!(scope.validate().is_err());
    }
}
