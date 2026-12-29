use crate::code::code_contracts::{
    CodeCommandBatch, CodeExtensionState, CodeInvocationRequest, CodePayload, CodeProgressState,
    CodeWorkerErrorCategory,
};
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::ports::{Activation, ActivationCompletion, ActivationOutcome};
use flektor_core::engine_api::service::{
    Command, CommandMessage, Failure, NotificationMessage, ValueOrFailure,
};
use flektor_core::engine_api::{
    WorkflowCommandBatch, WorkflowExecutionFailure, WorkflowExecutionOutcome,
};

pub(crate) trait ActivationCodeExt {
    fn code_invocation(&self) -> Result<CodeInvocationRequest, CoreError>;
}

impl ActivationCodeExt for Activation {
    /// Decodes a Code task and validates its stable logical invocation identity.
    /// The outer activation has a separate durable delivery identity and lease.
    fn code_invocation(&self) -> Result<CodeInvocationRequest, CoreError> {
        self.validate()?;
        let request: CodeInvocationRequest =
            serde_json::from_slice(&self.task).map_err(|_error| CoreError::InvalidCommand {
                reason: format!(
                    "code invocation payload is invalid: {error}",
                    error = "<redacted>"
                ),
            })?;
        request.validate()?;
        Ok(request)
    }
}

pub(crate) trait ActivationCompletionCodeExt {
    #[cfg(test)]
    fn code_batch(&self) -> Result<CodeCommandBatch, CoreError>;
    fn into_workflow_batch(
        self,
        expected_base_command_index: u32,
        observed_cursor: u32,
        previous_extension_state: &[u8],
    ) -> Result<WorkflowCommandBatch, CoreError>;
    fn outcome_into_workflow_batch(
        outcome: ActivationOutcome,
        expected_base_command_index: u32,
        observed_cursor: u32,
        previous_extension_state: &[u8],
    ) -> Result<WorkflowCommandBatch, CoreError>;
}

impl ActivationCompletionCodeExt for ActivationCompletion {
    #[cfg(test)]
    fn code_batch(&self) -> Result<CodeCommandBatch, CoreError> {
        self.validate()?;
        let ActivationOutcome::Succeeded(result) = &self.outcome else {
            return Err(CoreError::InvalidCommand {
                reason: "failed activation completion does not contain a code command batch".into(),
            });
        };
        let batch: CodeCommandBatch =
            serde_json::from_slice(result).map_err(|_error| CoreError::InvalidCommand {
                reason: format!(
                    "code command batch is invalid: {error}",
                    error = "<redacted>"
                ),
            })?;
        batch.validate()?;
        Ok(batch)
    }

    /// Converts Code-owned activation data into the neutral batch consumed by the
    /// shared workflow scheduler. Boundary history remains opaque to Core.
    fn into_workflow_batch(
        self,
        expected_base_command_index: u32,
        observed_cursor: u32,
        previous_extension_state: &[u8],
    ) -> Result<WorkflowCommandBatch, CoreError> {
        self.validate()?;
        Self::outcome_into_workflow_batch(
            self.outcome,
            expected_base_command_index,
            observed_cursor,
            previous_extension_state,
        )
    }

    fn outcome_into_workflow_batch(
        outcome: ActivationOutcome,
        expected_base_command_index: u32,
        observed_cursor: u32,
        previous_extension_state: &[u8],
    ) -> Result<WorkflowCommandBatch, CoreError> {
        let result = match outcome {
            ActivationOutcome::Succeeded(result) => result,
            ActivationOutcome::Failed(error) => {
                let batch = WorkflowCommandBatch {
                    base_command_index: expected_base_command_index,
                    commands: Vec::new(),
                    command_results: Vec::new(),
                    extension_state: previous_extension_state.to_vec(),
                    observed_cursor,
                    outcome: WorkflowExecutionOutcome::Failed {
                        failure: WorkflowExecutionFailure {
                            code: error.code.to_string(),
                            message: error.message,
                            retryable: error.retryable,
                            terminal: error.terminal,
                            pausable: error.pausable,
                            details: error.details,
                        },
                    },
                };
                batch.validate()?;
                return Ok(batch);
            }
        };
        let batch: CodeCommandBatch =
            serde_json::from_slice(&result).map_err(|_error| CoreError::InvalidCommand {
                reason: format!(
                    "code command batch is invalid: {error}",
                    error = "<redacted>"
                ),
            })?;
        batch.validate()?;
        if batch.base_command_index != expected_base_command_index
            || batch.observed_cursor != observed_cursor
        {
            return Err(CoreError::InvalidCommand {
                reason: "code command batch does not match the activation replay cursor".into(),
            });
        }
        let mut code_state = CodeExtensionState::decode(previous_extension_state)?;
        let boundary_history = &mut code_state.boundaries;
        for boundary in boundary_history.iter() {
            boundary.validate()?;
        }
        let mut commands = Vec::with_capacity(batch.commands.len());
        let mut command_results = Vec::new();
        for entry in batch.commands {
            let command: Command = serde_json::from_value(entry.payload).map_err(|_error| {
                CoreError::InvalidCommand {
                    reason: format!(
                        "code command {} payload is invalid: {error}",
                        entry.index,
                        error = "<redacted>"
                    ),
                }
            })?;
            if command.name() != entry.name {
                return Err(CoreError::InvalidCommand {
                    reason: format!(
                        "code command {} name does not match its payload",
                        entry.index
                    ),
                });
            }
            if let Command::Run {
                name,
                completion_id,
                ..
            } = &command
            {
                let boundary = batch
                    .boundaries
                    .iter()
                    .find(|boundary| boundary.boundary_id == *name)
                    .or_else(|| {
                        boundary_history
                            .iter()
                            .find(|boundary| boundary.boundary_id == *name)
                    })
                    .ok_or_else(|| CoreError::InvalidCommand {
                        reason: format!(
                            "Code Run command {} is missing its committed boundary result",
                            entry.index
                        ),
                    })?;
                let result = match (&boundary.result, &boundary.error) {
                    (
                        Some(CodePayload::Inline {
                            bytes,
                            content_type,
                        }),
                        None,
                    ) => ValueOrFailure::Value {
                        bytes: bytes.clone(),
                        content_type: content_type.clone(),
                    },
                    (Some(CodePayload::Blob { .. }), None) => {
                        return Err(CoreError::InvalidCommand {
                            reason: "Code Run boundary result blob must be hydrated before commit"
                                .into(),
                        });
                    }
                    (None, Some(error)) => ValueOrFailure::Failure(Failure {
                        code: error.code.clone(),
                        message: error.message.clone(),
                        retryable: error.retryable,
                    }),
                    _ => {
                        return Err(CoreError::InvalidCommand {
                            reason: "Code Run boundary result has an invalid outcome".into(),
                        });
                    }
                };
                command_results.push(NotificationMessage {
                    completion_id: *completion_id,
                    result,
                });
            }
            let fingerprint = command.fingerprint();
            commands.push(CommandMessage {
                index: entry.index,
                command,
                fingerprint,
            });
        }
        for boundary in batch.boundaries {
            boundary.validate()?;
            if let Some(existing) = boundary_history
                .iter()
                .find(|existing| existing.boundary_id == boundary.boundary_id)
            {
                if *existing != boundary {
                    return Err(CoreError::InvalidCommand {
                        reason: "Code boundary history changed during activation replay".into(),
                    });
                }
            } else {
                boundary_history.push(boundary);
            }
        }
        for decision in batch.version_decisions {
            decision.validate()?;
            if let Some(existing) = code_state
                .version_decisions
                .iter()
                .find(|existing| existing.change_id == decision.change_id)
            {
                if *existing != decision {
                    return Err(CoreError::InvalidCommand {
                        reason: "Code version history changed during activation replay".into(),
                    });
                }
            } else {
                code_state.version_decisions.push(decision);
            }
        }
        let extension_state = code_state.encode()?;
        let outcome = match batch.progress.state {
            CodeProgressState::Running => WorkflowExecutionOutcome::Running,
            CodeProgressState::Suspended => WorkflowExecutionOutcome::Suspended {
                wait_key: batch.progress.wait_key,
            },
            CodeProgressState::Completed => {
                if let Some(output) = batch.progress.output {
                    WorkflowExecutionOutcome::Completed {
                        output: output.inline_value()?,
                    }
                } else if let Some(error) = batch.progress.error {
                    WorkflowExecutionOutcome::Failed {
                        failure: WorkflowExecutionFailure {
                            code: error.code,
                            message: error.message,
                            retryable: error.retryable,
                            terminal: error.terminal,
                            pausable: error.category == CodeWorkerErrorCategory::Pausable,
                            details: error.details,
                        },
                    }
                } else {
                    return Err(CoreError::InvalidCommand {
                        reason: "completed code progress is missing output or failure".into(),
                    });
                }
            }
        };
        let result = WorkflowCommandBatch {
            base_command_index: batch.base_command_index,
            commands,
            command_results,
            extension_state,
            observed_cursor: batch.observed_cursor,
            outcome,
        };
        result.validate()?;
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::code::code_contracts::{
        CodeBoundaryOutcome, CodeCommand, CodePayload, CodeProgress, CodeVersionDecision,
    };
    use flektor_contracts::domain::error::{ErrorCode, ErrorPhase, FlektorError};
    use flektor_core::engine_api::service::Command;
    use serde_json::json;

    fn completion(name: &str) -> ActivationCompletion {
        let command = Command::Sleep {
            duration_ms: 25,
            completion_id: 1,
            name: None,
        };
        let batch = CodeCommandBatch::new(
            0,
            vec![CodeCommand {
                index: 0,
                name: name.into(),
                boundary_id: None,
                payload: serde_json::to_value(command).expect("serialize command"),
                required_capabilities: Default::default(),
            }],
            Vec::new(),
            CodeProgress::completed(CodePayload::inline_json(&json!(null)).expect("output")),
            0,
        )
        .expect("batch");
        ActivationCompletion {
            activation_id: "activation-1".into(),
            session_id: "session-1".into(),
            lease_token: "lease-1".into(),
            fence: 1,
            outcome: ActivationOutcome::Succeeded(serde_json::to_vec(&batch).expect("encode")),
        }
    }

    fn completion_with_batch(batch: &CodeCommandBatch) -> ActivationCompletion {
        ActivationCompletion {
            activation_id: "activation-1".into(),
            session_id: "session-1".into(),
            lease_token: "lease-1".into(),
            fence: 1,
            outcome: ActivationOutcome::Succeeded(serde_json::to_vec(&batch).expect("encode")),
        }
    }

    #[test]
    fn code_completion_decodes_to_common_vm_commands() {
        let decoded = completion("Sleep")
            .into_workflow_batch(0, 0, &[])
            .expect("decode command batch");

        assert_eq!(decoded.base_command_index, 0);
        assert_eq!(decoded.observed_cursor, 0);
        assert_eq!(decoded.commands.len(), 1);
        assert!(matches!(
            decoded.commands[0].command,
            Command::Sleep {
                duration_ms: 25,
                completion_id: 1,
                ..
            }
        ));
        assert_eq!(
            decoded.commands[0].fingerprint,
            decoded.commands[0].command.fingerprint()
        );
        assert!(matches!(
            decoded.outcome,
            WorkflowExecutionOutcome::Completed { output } if output.is_null()
        ));
        assert_eq!(
            decoded.extension_state,
            br#"{"version":1,"boundaries":[],"versionDecisions":[]}"#
        );
    }

    #[test]
    fn run_effect_result_is_decoded_from_its_boundary_and_never_defaults_to_void() {
        let command = Command::Run {
            name: "charge-card".into(),
            completion_id: 7,
            effect_id: "effect:stable".into(),
        };
        let boundary = CodeBoundaryOutcome::success(
            "charge-card",
            "boundary:stable",
            CodePayload::inline_json(&json!({"receipt": "r-42"})).expect("result"),
        )
        .expect("boundary");
        let batch = CodeCommandBatch::new(
            0,
            vec![CodeCommand {
                index: 0,
                name: "Run".into(),
                boundary_id: None,
                payload: serde_json::to_value(command).expect("command"),
                required_capabilities: Default::default(),
            }],
            vec![boundary],
            CodeProgress::completed(CodePayload::inline_json(&json!({"ok": true})).expect("out")),
            0,
        )
        .expect("code batch");

        let decoded = completion_with_batch(&batch)
            .into_workflow_batch(0, 0, &[])
            .expect("neutral batch");

        assert_eq!(decoded.command_results.len(), 1);
        assert!(matches!(
            &decoded.command_results[0].result,
            ValueOrFailure::Value { bytes, content_type }
                if content_type == "application/json"
                    && serde_json::from_slice::<serde_json::Value>(bytes).expect("result JSON")
                        == json!({"receipt": "r-42"})
        ));
    }

    #[test]
    fn replayed_run_result_is_recovered_from_the_previous_boundary_history() {
        let command = Command::Run {
            name: "charge-card".into(),
            completion_id: 7,
            effect_id: "effect:stable".into(),
        };
        let history = CodeBoundaryOutcome::success(
            "charge-card",
            "boundary:stable",
            CodePayload::inline_json(&json!({"receipt": "r-42"})).expect("result"),
        )
        .expect("boundary");
        let history = serde_json::to_vec(&vec![history]).expect("history");
        let batch = CodeCommandBatch::new(
            0,
            vec![CodeCommand {
                index: 0,
                name: "Run".into(),
                boundary_id: None,
                payload: serde_json::to_value(command).expect("command"),
                required_capabilities: Default::default(),
            }],
            Vec::new(),
            CodeProgress::completed(CodePayload::inline_json(&json!({"ok": true})).expect("out")),
            0,
        )
        .expect("replayed Code batch");

        let decoded = completion_with_batch(&batch)
            .into_workflow_batch(0, 0, &history)
            .expect("neutral replay batch");

        assert!(matches!(
            &decoded.command_results[0].result,
            ValueOrFailure::Value { bytes, content_type }
                if content_type == "application/json"
                    && serde_json::from_slice::<serde_json::Value>(bytes).expect("result JSON")
                        == json!({"receipt": "r-42"})
        ));
    }

    #[test]
    fn run_effect_without_a_committed_boundary_result_is_rejected() {
        let command = Command::Run {
            name: "charge-card".into(),
            completion_id: 7,
            effect_id: "effect:stable".into(),
        };
        let batch = CodeCommandBatch::new(
            0,
            vec![CodeCommand {
                index: 0,
                name: "Run".into(),
                boundary_id: None,
                payload: serde_json::to_value(command).expect("command"),
                required_capabilities: Default::default(),
            }],
            Vec::new(),
            CodeProgress::completed(CodePayload::inline_json(&json!({"ok": true})).expect("out")),
            0,
        )
        .expect("code batch");

        let error = completion_with_batch(&batch)
            .into_workflow_batch(0, 0, &[])
            .expect_err("missing durable effect result");

        let CoreError::InvalidCommand { reason: message } = &error else {
            panic!("missing boundary results use the invalid command variant");
        };
        assert!(message.contains("missing its committed boundary result"));
        assert_eq!(error.to_string(), "invalid durable command: <redacted>");
    }

    #[test]
    fn code_completion_rejects_a_name_that_disagrees_with_the_command_payload() {
        let error = completion("Call")
            .into_workflow_batch(0, 0, &[])
            .expect_err("mismatched command name");

        let CoreError::InvalidCommand { reason: message } = &error else {
            panic!("mismatched command names use the invalid command variant");
        };
        assert!(message.contains("name does not match its payload"));
        assert!(!message.contains("Call"));
        assert_eq!(error.to_string(), "invalid durable command: <redacted>");
    }

    #[test]
    fn extension_boundary_history_survives_activations_with_no_new_boundaries() {
        let boundary = CodeBoundaryOutcome::success(
            "charge-card",
            "boundary:stable-1",
            CodePayload::inline_json(&json!({"charged": true})).expect("result"),
        )
        .expect("boundary outcome");
        let first_batch = CodeCommandBatch::new(
            0,
            Vec::new(),
            vec![boundary.clone()],
            CodeProgress::completed(CodePayload::inline_json(&json!({"ok": true})).expect("out")),
            0,
        )
        .expect("first batch");
        let first = completion_with_batch(&first_batch)
            .into_workflow_batch(0, 0, &[])
            .expect("first neutral batch");

        let resumed_batch = CodeCommandBatch::new(
            0,
            Vec::new(),
            Vec::new(),
            CodeProgress::completed(CodePayload::inline_json(&json!({"ok": true})).expect("out")),
            0,
        )
        .expect("resumed batch");
        let resumed = completion_with_batch(&resumed_batch)
            .into_workflow_batch(0, 0, &first.extension_state)
            .expect("resumed neutral batch");

        let history =
            CodeExtensionState::decode(&resumed.extension_state).expect("Code extension state");
        assert_eq!(history.boundaries, vec![boundary]);
    }

    #[test]
    fn version_decisions_are_persisted_and_replayed_with_boundary_history() {
        let decision = CodeVersionDecision {
            change_id: "fraud-check".into(),
            version: 2,
            command_index: 3,
        };
        let first_batch = CodeCommandBatch::new_with_version_decisions(
            3,
            Vec::new(),
            Vec::new(),
            vec![decision.clone()],
            CodeProgress::completed(CodePayload::inline_json(&json!({"ok": true})).expect("out")),
            3,
        )
        .expect("first batch");
        let first = completion_with_batch(&first_batch)
            .into_workflow_batch(3, 3, &[])
            .expect("first neutral batch");

        let replayed_batch = CodeCommandBatch::new(
            3,
            Vec::new(),
            Vec::new(),
            CodeProgress::completed(CodePayload::inline_json(&json!({"ok": true})).expect("out")),
            3,
        )
        .expect("replayed batch");
        let replayed = completion_with_batch(&replayed_batch)
            .into_workflow_batch(3, 3, &first.extension_state)
            .expect("replayed neutral batch");
        let state =
            CodeExtensionState::decode(&replayed.extension_state).expect("persisted Code state");

        assert_eq!(state.version_decisions, vec![decision]);
    }

    #[test]
    fn failed_activation_preserves_extension_state_and_maps_common_failure_flags() {
        // Arrange
        let state = br#"[{"boundaryId":"boundary:stable","invocationId":"invoke:stable"}]"#;
        let completion = ActivationCompletion {
            activation_id: "activation-1".into(),
            session_id: "session-1".into(),
            lease_token: "lease-1".into(),
            fence: 1,
            outcome: ActivationOutcome::Failed(Box::new(FlektorError::new(
                ErrorCode::NodeFailed,
                ErrorPhase::NodeRun,
                "entrypoint failed",
            ))),
        };

        // Act
        let batch = completion
            .into_workflow_batch(3, 2, state)
            .expect("common failed activation batch");

        // Assert
        assert_eq!(batch.base_command_index, 3);
        assert_eq!(batch.observed_cursor, 2);
        assert_eq!(batch.extension_state, state);
        assert!(matches!(
            batch.outcome,
            WorkflowExecutionOutcome::Failed { failure }
                if failure.code == "NODE_FAILED" && failure.retryable && !failure.terminal
        ));
    }
}
