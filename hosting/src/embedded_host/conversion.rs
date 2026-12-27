//! Projects domain and runtime results into the embedded host's wire contract.

use crate::domain::error::{CoreError, ErrorPhase};
use crate::domain::state::{ExecutionView, STATE_HISTORY_LIMIT_WARNING, TimelineEntry};
use crate::domain::workflow::{
    DefinitionProvenance, RemoteReference, RemoteResolveError, ResolvedRemote,
    WorkflowRegistryError,
};
use crate::engine_core::host::product;
use crate::engine_core::internal::{AuthoringWorkflow, ControlScope};
use crate::protocol_impl::control::{ControlError, ControlErrorCode};
use crate::protocol_impl::embedded_host::{CoreExecutionRef, pb};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::fmt::Display as FmtDisplay;

mod control;
pub(super) use control::{control_scope, execution_ref};

pub(super) fn registration_response(
    workflow_id: &str,
    version: &str,
    digest: &str,
    duplicate: bool,
) -> pb::WorkflowRegistrationResponse {
    pb::WorkflowRegistrationResponse {
        workflow_id: workflow_id.to_string(),
        workflow_version: version.to_string(),
        digest: digest.to_string(),
        status: "registered".into(),
        duplicate,
        outcome: if duplicate { "Deduplicated" } else { "Created" }.into(),
    }
}

pub(super) fn remote_provenance(
    reference: &RemoteReference,
    resolved: &ResolvedRemote,
) -> Result<DefinitionProvenance, ControlError> {
    let reference = reference.sanitized().map_err(remote_resolution_error)?;
    Ok(DefinitionProvenance {
        source: "remote".into(),
        source_ref: Some(reference.source_ref),
        immutable_reference: Some(resolved.immutable_reference.clone()),
        resolved_revision: Some(resolved.resolved_revision.clone()),
        entrypoint: resolved.entrypoint.clone(),
        resolver: resolved.resolver.clone(),
        imported_by: Some("embedded-control-host".into()),
    })
}

pub(super) fn core_error(error: impl FmtDisplay) -> ControlError {
    let message = error.to_string();
    let lower = message.to_ascii_lowercase();
    let (code, message) = if lower.contains("pending gate cannot") {
        (
            ControlErrorCode::Conflict,
            format!("PENDING_GATE_NOT_ADMISSIBLE: {message}"),
        )
    } else if lower.contains("not found") {
        (ControlErrorCode::NotFound, message)
    } else if lower.contains("revision") || lower.contains("conflict") {
        (ControlErrorCode::Conflict, message)
    } else if lower.contains("invalid")
        || lower.contains("required")
        || lower.contains("validation")
    {
        (ControlErrorCode::InvalidArgument, message)
    } else {
        (ControlErrorCode::Internal, message)
    };
    ControlError::new(code, message)
}

pub(super) fn runtime_core_error(error: CoreError) -> ControlError {
    match error {
        error @ CoreError::HistoryNotRetained { .. } => {
            ControlError::from_core(&error, ErrorPhase::Dispatch)
        }
        error => core_error(error),
    }
}

pub(super) fn runtime_core_error_for(error: CoreError, operation: &str) -> ControlError {
    match error {
        CoreError::HistoryNotRetained { .. } => ControlError::from_core(
            &CoreError::HistoryNotRetained {
                operation: operation.into(),
            },
            ErrorPhase::Dispatch,
        ),
        error => runtime_core_error(error),
    }
}

pub(super) fn registry_error(error: WorkflowRegistryError) -> ControlError {
    let error = error.into_core_error();
    ControlError::from_core(&error, ErrorPhase::Planning)
}

pub(super) fn remote_resolution_error(error: RemoteResolveError) -> ControlError {
    let code = match error {
        RemoteResolveError::NotFound => ControlErrorCode::NotFound,
        RemoteResolveError::Unauthorized => ControlErrorCode::PermissionDenied,
        RemoteResolveError::Network { retryable: true } | RemoteResolveError::Timeout => {
            ControlErrorCode::Unavailable
        }
        RemoteResolveError::Network { retryable: false }
        | RemoteResolveError::InvalidContent
        | RemoteResolveError::DigestMismatch
        | RemoteResolveError::Cancelled => ControlErrorCode::InvalidArgument,
    };
    ControlError::new(code, error.to_string())
}

pub(super) fn ensure_scope(view: &ExecutionView, scope: &ControlScope) -> Result<(), ControlError> {
    scope.validate().map_err(core_error)?;
    if view.metadata.scope.organization_id != scope.organization
        || view.metadata.namespace != scope.namespace
        || view.metadata.environment != scope.environment
    {
        return Err(ControlError::new(
            ControlErrorCode::NotFound,
            "execution is not visible in the requested scope",
        ));
    }
    Ok(())
}

pub(super) fn core_ref(reference: &CoreExecutionRef) -> pb::ExecutionRef {
    pb::ExecutionRef {
        execution_id: reference.execution_id.to_string(),
        run_id: reference.run_id.to_string(),
    }
}

pub(super) fn canonical_document_digest(
    document: &AuthoringWorkflow,
) -> Result<String, ControlError> {
    let bytes = canonical_document_bytes(document)?;
    Ok(format!("sha256:{}", hex::encode(Sha256::digest(bytes))))
}

pub(super) fn canonical_document_bytes(
    document: &AuthoringWorkflow,
) -> Result<Vec<u8>, ControlError> {
    let value = serde_json::to_value(document).map_err(|_error| {
        ControlError::invalid(format!(
            "workflow cannot be serialized: {error}",
            error = "<redacted>"
        ))
    })?;
    let canonical = canonical_json(value);
    serde_json::to_vec(&canonical).map_err(|_error| {
        ControlError::invalid(format!(
            "workflow cannot be canonicalized: {error}",
            error = "<redacted>"
        ))
    })
}

pub(super) fn canonical_json(value: Value) -> Value {
    match value {
        Value::Object(object) => {
            let mut entries = object.into_iter().collect::<Vec<_>>();
            entries.sort_by(|left, right| left.0.cmp(&right.0));
            Value::Object(
                entries
                    .into_iter()
                    .map(|(key, value)| (key, canonical_json(value)))
                    .collect(),
            )
        }
        Value::Array(values) => Value::Array(values.into_iter().map(canonical_json).collect()),
        primitive => primitive,
    }
}

pub(super) fn summary(view: &ExecutionView) -> pb::ExecutionSummary {
    let workflow_version = if view.metadata.version.is_empty() {
        "1.0.0".to_string()
    } else {
        view.metadata.version.clone()
    };
    let started_at = view
        .started_at
        .map(|value| value.to_rfc3339())
        .unwrap_or_default();
    let finished_at = view
        .finished_at
        .map(|value| value.to_rfc3339())
        .unwrap_or_default();
    pb::ExecutionSummary {
        execution: Some(core_ref(&view.execution)),
        workflow_id: view.metadata.workflow_id.clone(),
        workflow_version,
        status: view.status.as_str().into(),
        revision: view.revision,
        generation: view.generation,
        started_at: started_at.clone(),
        finished_at,
        updated_at: started_at,
        history_limit_warning: view
            .state
            .get(STATE_HISTORY_LIMIT_WARNING)
            .and_then(Value::as_bool)
            .unwrap_or(false),
    }
}

pub(super) fn timeline_entry(sequence: u64, entry: &TimelineEntry) -> pb::TimelineEntry {
    pb::TimelineEntry {
        sequence,
        kind: entry.kind.to_string(),
        node_id: entry.node_id.clone(),
        at: entry.at.to_rfc3339(),
        terminal_status: entry.terminal_status.clone(),
        error_message: entry.error_message.clone(),
        redacted_details_json: serde_json::to_vec(&entry.matched_trigger).unwrap_or_default(),
        error_id: entry
            .attribution
            .as_ref()
            .map_or_else(String::new, |value| value.id.clone()),
        activity: entry
            .attribution
            .as_ref()
            .map_or_else(String::new, |value| value.activity.clone()),
        error_code: entry
            .attribution
            .as_ref()
            .map_or_else(String::new, |value| value.code.as_str().to_string()),
        error_phase: entry
            .attribution
            .as_ref()
            .map_or_else(String::new, |value| value.phase.as_str().to_string()),
        error_retryable: entry
            .attribution
            .as_ref()
            .is_some_and(|value| value.retryable),
        parent_error_id: entry
            .attribution
            .as_ref()
            .and_then(|value| value.parent_error_id.clone())
            .unwrap_or_default(),
    }
}

pub(super) fn detail(view: &ExecutionView) -> pb::ExecutionDetail {
    let output_json = view
        .status
        .is_terminal()
        .then(|| {
            product::terminal_output(view)
                .ok()
                .and_then(|output| serde_json::to_vec(&output).ok())
        })
        .flatten();
    pb::ExecutionDetail {
        summary: Some(summary(view)),
        redacted_view_json: serde_json::to_vec(view).unwrap_or_else(|_| b"{}".to_vec()),
        runtime_profile: view.pins.runtime_profile.as_ref().map(|binding| {
            pb::RuntimeProfileBinding {
                profile_id: binding.effective.profile_id.clone(),
                version: binding.effective.version,
                scope: binding.effective.scope.canonical(),
                fingerprint: binding.effective.fingerprint.clone(),
                config_fingerprint: binding.config_fingerprint.clone(),
                secret_targets: binding
                    .secret_refs
                    .iter()
                    .map(|reference| reference.target_name.clone())
                    .collect(),
                resolved_at: binding.resolved_at.to_rfc3339(),
            }
        }),
        output_json,
        definition: view
            .pins
            .definition
            .as_ref()
            .map(|binding| pb::ExecutionDefinitionPin {
                scope: binding.scope.canonical_key(),
                definition_id: binding.definition_id.clone(),
                version: binding.version.to_string(),
                digest: binding.digest.to_string(),
                version_tag: binding.version_tag.clone().unwrap_or_default(),
            }),
    }
}

#[cfg(test)]
mod runtime_core_error_tests {
    use super::{runtime_core_error, runtime_core_error_for};
    use crate::domain::error::{CoreError, ErrorCode};
    use crate::protocol_impl::control::ControlErrorCode;

    #[test]
    fn stateless_history_errors_keep_the_stable_control_envelope() {
        let error = runtime_core_error(CoreError::HistoryNotRetained {
            operation: "ListTimeline".into(),
        });

        assert_eq!(error.code, ControlErrorCode::Unavailable);
        assert_eq!(error.envelope.scope, "engine");
        assert_eq!(error.envelope.code, ErrorCode::HistoryNotRetained);
        assert_eq!(error.envelope.category, "unavailable");
        assert!(!error.envelope.retryable);
        assert!(error.envelope.terminal);
        assert_eq!(
            error.envelope.details.get("operation"),
            Some(&serde_json::json!("ListTimeline"))
        );
        assert_eq!(
            error.envelope.details.get("profile"),
            Some(&serde_json::json!("stateless"))
        );
    }

    #[test]
    fn history_boundary_errors_report_the_requested_control_operation() {
        let error = runtime_core_error_for(
            CoreError::HistoryNotRetained {
                operation: "ListTimeline".into(),
            },
            "PreviewRestart",
        );

        assert_eq!(error.envelope.code, ErrorCode::HistoryNotRetained);
        assert_eq!(
            error.envelope.details.get("operation"),
            Some(&serde_json::json!("PreviewRestart"))
        );
    }
}
