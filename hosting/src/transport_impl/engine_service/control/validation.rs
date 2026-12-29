//! Validates and maps incoming control-service wire requests to host contracts.

use crate::domain::error::ErrorPhase;
use crate::domain::state::{
    FeatureDecisionCatalogDigest, FeatureDecisionSnapshot, SemanticDecisionCatalog,
};
use crate::domain::workflow::MAX_MIGRATION_MAP_BYTES;
use crate::engine_core::internal::{
    BreakpointResumeMode, ControlScope, DEFAULT_TRANSPORT_BYTES, ExecutionControlRequest, JsonMap,
    ObserveFilter, PreviewToken, PrincipalRef, RemoteControlAction, RemoteReference, Version,
    WorkflowDocument,
};
use crate::engine_core::internal::{ExecutionRef as CoreExecutionRef, RestartAsNewSelector};
use crate::transport_impl::control::{
    ControlError, ControlErrorCode, ControlRequestContext, MAX_START_EXECUTION_BYTES,
};
use crate::transport_impl::flektor_control_v1 as pb;
use serde_json::Value;
use std::mem::take as MemTake;
use tonic::{Request, Status};

pub(in crate::transport_impl::engine_service) fn grpc_context<T>(
    request: &Request<T>,
) -> ControlRequestContext {
    ControlRequestContext {
        authorization: request
            .metadata()
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            .map(ToOwned::to_owned),
    }
}

pub(super) fn scope_from(scope: Option<pb::Scope>) -> Result<ControlScope, Status> {
    let Some(scope) = scope else {
        return Err(Status::invalid_argument("scope is required"));
    };
    let scope = ControlScope {
        organization: scope.organization,
        namespace: scope.project,
        environment: scope.environment,
    };
    scope
        .validate()
        .map_err(|error| Status::invalid_argument(error.to_string()))?;
    Ok(scope)
}

pub(super) fn execution_from(
    execution: Option<pb::ExecutionRef>,
) -> Result<CoreExecutionRef, Status> {
    let Some(execution) = execution else {
        return Err(Status::invalid_argument("execution is required"));
    };
    CoreExecutionRef::new(execution.execution_id, execution.run_id)
        .map_err(|error| Status::invalid_argument(error.to_string()))
}

pub(super) fn validate_list_request(
    mut request: pb::ListExecutionsRequest,
    max_page_size: u32,
) -> Result<pb::ListExecutionsRequest, Status> {
    scope_from(request.scope.clone())?;
    validate_page_size(&mut request.page_size, max_page_size)?;
    Ok(request)
}

pub(super) fn validate_timeline_request(
    mut request: pb::ListTimelineRequest,
    max_page_size: u32,
) -> Result<pb::ListTimelineRequest, Status> {
    scope_from(request.scope.clone())?;
    execution_from(request.execution.clone())?;
    validate_page_size(&mut request.page_size, max_page_size)?;
    validate_observe_filter(&mut request.node_ids, &mut request.event_kinds)?;
    Ok(request)
}

pub(super) fn validate_watch_request(
    mut request: pb::WatchExecutionRequest,
) -> Result<pb::WatchExecutionRequest, Status> {
    scope_from(request.scope.clone())?;
    execution_from(request.execution.clone())?;
    validate_observe_filter(&mut request.node_ids, &mut request.event_kinds)?;
    Ok(request)
}

pub(super) fn validate_hold_pending_gate_request(
    request: pb::HoldPendingGateRequest,
) -> Result<pb::HoldPendingGateRequest, Status> {
    scope_from(request.scope.clone())?;
    execution_from(request.execution.clone())?;
    validate_pending_gate_identity(&request.gate_id, &request.idempotency_key)?;
    if request.reason.trim().is_empty() {
        return Err(Status::invalid_argument("reason is required"));
    }
    if request.reason.len() > 1024 {
        return Err(Status::invalid_argument("reason exceeds 1024 bytes"));
    }
    Ok(request)
}

pub(super) fn validate_release_pending_gate_request(
    request: pb::ReleasePendingGateRequest,
) -> Result<pb::ReleasePendingGateRequest, Status> {
    scope_from(request.scope.clone())?;
    execution_from(request.execution.clone())?;
    validate_pending_gate_identity(&request.gate_id, &request.idempotency_key)?;
    Ok(request)
}

pub(super) fn validate_pending_gate_identity(
    gate_id: &str,
    idempotency_key: &str,
) -> Result<(), Status> {
    if gate_id.trim().is_empty() || idempotency_key.trim().is_empty() {
        return Err(Status::invalid_argument(
            "gate_id and idempotency_key are required",
        ));
    }
    if gate_id.len() > 128 || idempotency_key.len() > 256 {
        return Err(Status::invalid_argument(
            "pending gate identity exceeds its limit",
        ));
    }
    if gate_id.contains(char::is_control) || idempotency_key.contains(char::is_control) {
        return Err(Status::invalid_argument(
            "pending gate identity contains control characters",
        ));
    }
    Ok(())
}

pub(super) fn validate_observe_filter(
    node_ids: &mut Vec<String>,
    event_kinds: &mut Vec<String>,
) -> Result<ObserveFilter, Status> {
    *node_ids = split_observe_values(MemTake(node_ids));
    *event_kinds = split_observe_values(MemTake(event_kinds));
    ObserveFilter::try_new(node_ids.clone(), event_kinds.clone())
        .map_err(|error| Status::invalid_argument(error.to_string()))
}

pub(super) fn split_observe_values(values: Vec<String>) -> Vec<String> {
    values
        .into_iter()
        .flat_map(|value| {
            value
                .split(',')
                .map(str::trim)
                .filter(|item| !item.is_empty())
                .map(ToOwned::to_owned)
                .collect::<Vec<_>>()
        })
        .collect()
}

pub(super) fn validate_start_execution_request(
    mut request: pb::StartExecutionRequest,
    max_bytes: usize,
) -> Result<pb::StartExecutionRequest, Status> {
    scope_from(request.scope.clone())?;
    if request.request_id.trim().is_empty() {
        return Err(Status::invalid_argument("request_id is required"));
    }
    if request.request_id.len() > 256 {
        return Err(Status::invalid_argument("request_id exceeds 256 bytes"));
    }
    let has_document = !request.workflow_json.is_empty();
    let has_reference = !request.registered_workflow_id.trim().is_empty()
        || !request.registered_workflow_version.trim().is_empty()
        || !request.registered_workflow_version_tag.trim().is_empty();
    if !has_document && !has_reference {
        return Err(Status::invalid_argument(
            "workflow_json or registered workflow reference is required",
        ));
    }
    if has_reference
        && (request.registered_workflow_id.trim().is_empty()
            || (!request.registered_workflow_version.trim().is_empty()
                && !request.registered_workflow_version_tag.trim().is_empty()))
    {
        return Err(Status::invalid_argument(
            "registered workflow id accepts at most one version selector",
        ));
    }
    if !request.workflow_json.is_empty()
        && !request.registered_workflow_version_tag.trim().is_empty()
    {
        return Err(Status::invalid_argument(
            "workflow_json cannot be combined with a registered workflow version tag",
        ));
    }
    if request.input_json.is_empty() {
        return Err(Status::invalid_argument("input_json is required"));
    }
    if request.feature_decision_snapshot_json.is_empty() {
        request.feature_decision_snapshot_json =
            serde_json::to_vec(&FeatureDecisionSnapshot::empty()).map_err(|error| {
                Status::internal(format!(
                    "empty feature decision snapshot is invalid: {error}"
                ))
            })?;
    }
    let feature_decision_snapshot: FeatureDecisionSnapshot =
        serde_json::from_slice(&request.feature_decision_snapshot_json).map_err(|error| {
            Status::invalid_argument(format!(
                "feature_decision_snapshot_json is invalid: {error}"
            ))
        })?;
    let feature_decision_catalog_digest =
        FeatureDecisionCatalogDigest::parse(request.feature_decision_catalog_digest.clone())
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
    SemanticDecisionCatalog::empty()
        .validate_negotiated(&feature_decision_catalog_digest, &feature_decision_snapshot)
        .map_err(|error| {
            Status::invalid_argument(format!(
                "feature decision catalog or snapshot is incompatible: {error}"
            ))
        })?;
    if request.workflow_json.len() > max_bytes {
        return Err(Status::resource_exhausted(
            "workflow_json exceeds the configured request limit",
        ));
    }
    if request.input_json.len() > max_bytes {
        return Err(Status::resource_exhausted(
            "input_json exceeds the configured request limit",
        ));
    }
    for (name, value, limit) in [
        ("idempotency_key", request.idempotency_key.as_str(), 256),
        ("execution_id", request.execution_id.as_str(), 256),
        ("run_id", request.run_id.as_str(), 128),
    ] {
        if value.len() > limit {
            return Err(Status::invalid_argument(format!(
                "{name} exceeds {limit} bytes"
            )));
        }
        if value.contains(char::is_control) {
            return Err(Status::invalid_argument(format!(
                "{name} contains control characters"
            )));
        }
    }
    if !request.run_id.is_empty() && request.execution_id.is_empty() {
        return Err(Status::invalid_argument(
            "execution_id is required when run_id is supplied",
        ));
    }

    if let Some(profile) = &request.profile {
        if profile.profile_id.trim().is_empty() {
            return Err(Status::invalid_argument(
                "profile.profile_id is required when a profile is supplied",
            ));
        }
        if profile.profile_id.len() > MAX_PROFILE_COMPONENT_BYTES
            || profile.namespace.len() > MAX_PROFILE_COMPONENT_BYTES
        {
            return Err(Status::invalid_argument(
                "profile components exceed 128 bytes",
            ));
        }
    }
    Ok(request)
}

pub(super) fn validate_register_graph_workflow_request(
    request: pb::RegisterGraphWorkflowRequest,
) -> Result<pb::RegisterGraphWorkflowRequest, Status> {
    scope_from(request.scope.clone())?;
    validate_registration_identity(
        &request.request_id,
        &request.idempotency_key,
        &request.workflow_id,
        &request.workflow_version,
    )?;
    validate_optional_digest(&request.event_catalog_digest)?;
    validate_optional_source_ref(&request.source_ref_json)?;
    if request.migration_map_json.len() > MAX_MIGRATION_MAP_BYTES {
        return Err(Status::resource_exhausted(
            "migration_map_json exceeds the 1 MiB limit",
        ));
    }
    if request.source_ref_json.is_empty() {
        validate_registration_document(&request.document_json)?;
        validate_optional_digest(&request.digest)?;
    }
    Ok(request)
}

pub(super) fn validate_unregister_workflow_request(
    request: pb::UnregisterWorkflowRequest,
) -> Result<pb::UnregisterWorkflowRequest, Status> {
    scope_from(request.scope.clone())?;
    if request.workflow_id.trim().is_empty() || request.workflow_id.len() > 128 {
        return Err(Status::invalid_argument(
            "workflow_id must contain 1 to 128 bytes",
        ));
    }
    if request.workflow_version.trim().is_empty() || request.workflow_version.len() > 128 {
        return Err(Status::invalid_argument(
            "workflow_version must contain 1 to 128 bytes",
        ));
    }
    Version::parse(&request.workflow_version)
        .map_err(|_| Status::invalid_argument("workflow_version must be a valid version"))?;
    Ok(request)
}

pub(super) fn validate_plan_migration_request(
    request: pb::PlanMigrationRequest,
) -> Result<pb::PlanMigrationRequest, Status> {
    scope_from(request.scope.clone())?;
    execution_from(request.execution.clone())?;
    if request.target_version.trim().is_empty() || request.target_version.len() > 128 {
        return Err(Status::invalid_argument(
            "target_version must contain 1 to 128 bytes",
        ));
    }
    validate_optional_digest(&request.transform_digest)?;
    Ok(request)
}

pub(super) fn validate_apply_migration_request(
    request: pb::ApplyMigrationRequest,
) -> Result<pb::ApplyMigrationRequest, Status> {
    scope_from(request.scope.clone())?;
    execution_from(request.execution.clone())?;
    if request.plan_digest.trim().is_empty() || request.plan_digest.len() > 128 {
        return Err(Status::invalid_argument(
            "plan_digest must contain 1 to 128 bytes",
        ));
    }
    if request.expected_revision < 0 {
        return Err(Status::invalid_argument(
            "expected_revision must be non-negative",
        ));
    }
    if request.command_id.trim().is_empty() || request.command_id.len() > 256 {
        return Err(Status::invalid_argument(
            "command_id must contain 1 to 256 bytes",
        ));
    }
    if request.plan_expires_at.trim().is_empty()
        || request.plan_expires_at.len() > 64
        || chrono::DateTime::parse_from_rfc3339(&request.plan_expires_at).is_err()
    {
        return Err(Status::invalid_argument(
            "plan_expires_at must be an RFC 3339 timestamp",
        ));
    }
    if request.target_version.trim().is_empty() || request.target_version.len() > 128 {
        return Err(Status::invalid_argument(
            "target_version must contain 1 to 128 bytes",
        ));
    }
    validate_optional_digest(&request.transform_digest)?;
    Ok(request)
}

pub(super) fn validate_get_migration_receipt_request(
    request: pb::GetMigrationReceiptRequest,
) -> Result<pb::GetMigrationReceiptRequest, Status> {
    scope_from(request.scope.clone())?;
    let by_migration_id = !request.migration_id.trim().is_empty();
    let by_command_id = request.execution.is_some() && !request.command_id.trim().is_empty();
    if by_migration_id == by_command_id
        || request.execution.is_some() != !request.command_id.trim().is_empty()
    {
        return Err(Status::invalid_argument(
            "provide either migration_id or execution and command_id",
        ));
    }
    if by_migration_id && request.migration_id.len() > 256 {
        return Err(Status::invalid_argument(
            "migration_id must contain at most 256 bytes",
        ));
    }
    if by_command_id {
        execution_from(request.execution.clone())?;
        if request.command_id.len() > 256 {
            return Err(Status::invalid_argument(
                "command_id must contain at most 256 bytes",
            ));
        }
    }
    Ok(request)
}

pub(super) fn validate_validate_graph_workflow_request(
    request: pb::ValidateGraphWorkflowRequest,
) -> Result<pb::ValidateGraphWorkflowRequest, Status> {
    scope_from(request.scope.clone())?;
    if request.request_id.trim().is_empty() {
        return Err(Status::invalid_argument("request_id is required"));
    }
    if request.request_id.len() > 256 {
        return Err(Status::invalid_argument("request_id exceeds 256 bytes"));
    }
    validate_registration_document(&request.document_json)?;
    Ok(request)
}

pub(super) fn validate_optional_source_ref(source_ref_json: &[u8]) -> Result<(), Status> {
    if source_ref_json.len() > MAX_START_EXECUTION_BYTES {
        return Err(Status::resource_exhausted(
            "source_ref_json exceeds the 16 MiB limit",
        ));
    }
    if !source_ref_json.is_empty() {
        let reference =
            serde_json::from_slice::<RemoteReference>(source_ref_json).map_err(|error| {
                Status::invalid_argument(format!("source_ref_json is invalid: {error}"))
            })?;
        reference.validate().map_err(|error| {
            Status::invalid_argument(format!("source_ref_json is invalid: {error}"))
        })?;
    }
    Ok(())
}

pub(super) fn validate_registration_identity(
    request_id: &str,
    idempotency_key: &str,
    workflow_id: &str,
    workflow_version: &str,
) -> Result<(), Status> {
    for (name, value, limit) in [
        ("request_id", request_id, 256),
        ("idempotency_key", idempotency_key, 256),
        ("workflow_id", workflow_id, 256),
        ("workflow_version", workflow_version, 128),
    ] {
        if value.trim().is_empty() {
            return Err(Status::invalid_argument(format!("{name} is required")));
        }
        if value.len() > limit {
            return Err(Status::invalid_argument(format!(
                "{name} exceeds {limit} bytes"
            )));
        }
    }
    Ok(())
}

pub(super) fn validate_registration_document(document: &[u8]) -> Result<(), Status> {
    if document.is_empty() {
        return Err(Status::invalid_argument("document_json is required"));
    }
    if document.len() > MAX_START_EXECUTION_BYTES {
        return Err(Status::resource_exhausted(
            "document_json exceeds the 16 MiB limit",
        ));
    }
    serde_json::from_slice::<Value>(document)
        .map_err(|error| Status::invalid_argument(format!("document_json is invalid: {error}")))?;
    Ok(())
}

pub(super) fn validate_optional_digest(digest: &str) -> Result<(), Status> {
    if digest.len() > 128 {
        return Err(Status::invalid_argument("digest exceeds 128 bytes"));
    }
    Ok(())
}

const MAX_PROFILE_COMPONENT_BYTES: usize = 128;

pub(super) fn validate_start_node_test_request(
    request: pb::StartNodeTestRequest,
    max_bytes: usize,
) -> Result<pb::StartNodeTestRequest, Status> {
    scope_from(request.scope.clone())?;
    if request.request_id.trim().is_empty()
        || request.draft_id.trim().is_empty()
        || request.node_id.trim().is_empty()
    {
        return Err(Status::invalid_argument(
            "request_id, draft_id and node_id are required",
        ));
    }
    if request.request_id.len() > 256 {
        return Err(Status::invalid_argument("request_id exceeds 256 bytes"));
    }
    if request.expected_revision < 0 {
        return Err(Status::invalid_argument(
            "expected_revision cannot be negative",
        ));
    }
    if request.timeout_ms > 120_000 {
        return Err(Status::invalid_argument(
            "node test timeout cannot exceed 120 seconds",
        ));
    }
    for (name, bytes) in [
        ("event_json", &request.event_json),
        ("context_json", &request.context_json),
        ("config_override_json", &request.config_override_json),
        ("variables_json", &request.variables_json),
        ("upstream_outputs_json", &request.upstream_outputs_json),
    ] {
        if bytes.len() > max_bytes {
            return Err(Status::resource_exhausted(format!(
                "{name} exceeds the configured request limit"
            )));
        }
    }
    Ok(request)
}

pub(super) fn validate_publish_event_request(
    request: pb::PublishEventRequest,
) -> Result<pb::PublishEventRequest, Status> {
    scope_from(request.scope.clone())?;
    if request.event_id.trim().is_empty()
        || request.event_name.trim().is_empty()
        || request.correlation_key.trim().is_empty()
    {
        return Err(Status::invalid_argument(
            "event_id, event_name and correlation_key are required",
        ));
    }
    if request.event_id.len() > 256
        || request.event_name.len() > 256
        || request.correlation_key.len() > 512
    {
        return Err(Status::invalid_argument("event identity exceeds its limit"));
    }
    if request.payload_json.len() > MAX_START_EXECUTION_BYTES {
        return Err(Status::resource_exhausted(
            "payload_json exceeds the 16 MiB limit",
        ));
    }
    if !request.payload_json.is_empty() {
        let payload = serde_json::from_slice::<Value>(&request.payload_json).map_err(|error| {
            Status::invalid_argument(format!("payload_json is invalid: {error}"))
        })?;
        if !payload.is_object() {
            return Err(Status::invalid_argument(
                "payload_json must contain a JSON object",
            ));
        }
    }
    if !request.occurred_at.is_empty() {
        chrono::DateTime::parse_from_rfc3339(&request.occurred_at).map_err(|error| {
            Status::invalid_argument(format!("occurred_at is invalid: {error}"))
        })?;
    }
    Ok(request)
}

pub(super) fn human_task_input(raw: &[u8]) -> Result<JsonMap, Status> {
    if raw.is_empty() {
        return Ok(JsonMap::new());
    }
    if raw.len() > DEFAULT_TRANSPORT_BYTES {
        return Err(Status::invalid_argument(
            "human task input exceeds transport byte limit",
        ));
    }
    let input: Value = serde_json::from_slice(raw).map_err(|error| {
        Status::invalid_argument(format!("human task input must be JSON: {error}"))
    })?;
    let Value::Object(input) = input else {
        return Err(Status::invalid_argument(
            "human task input must be a JSON object",
        ));
    };
    Ok(JsonMap::from_iter(input))
}

pub(super) fn human_principal(principal: Option<pb::HumanPrincipal>) -> Option<PrincipalRef> {
    let principal = principal?;
    if principal.subject_digest.trim().is_empty() {
        return None;
    }
    Some(PrincipalRef {
        subject_digest: principal.subject_digest,
        label: (!principal.label.is_empty()).then_some(principal.label),
        audience: (!principal.audience.is_empty()).then_some(principal.audience),
    })
}

pub(super) fn validate_page_size(page_size: &mut u32, max_page_size: u32) -> Result<(), Status> {
    if *page_size > max_page_size {
        return Err(Status::invalid_argument(
            "page_size exceeds the configured page size",
        ));
    }
    if *page_size == 0 {
        *page_size = 50;
    }
    Ok(())
}

pub(super) fn control_request_from(
    request: pb::SubmitControlRequest,
) -> Result<ExecutionControlRequest, Status> {
    let scope = scope_from(request.scope)?;
    let execution = execution_from(request.execution)?;
    let Some(action) = request.action.and_then(|value| value.action) else {
        return Err(Status::invalid_argument("control action is required"));
    };
    let action = match action {
        pb::control_action::Action::Pause(_) => RemoteControlAction::Pause,
        pb::control_action::Action::Resume(_) => RemoteControlAction::Resume,
        pb::control_action::Action::Cancel(_) => RemoteControlAction::Cancel,
        pb::control_action::Action::Terminate(_) => RemoteControlAction::Terminate,
        pb::control_action::Action::RerunFrom(value) => {
            RemoteControlAction::RerunFrom { node: value.node }
        }
        pb::control_action::Action::ResumeFromBreakpoint(value) => {
            if value.execution_id.trim().is_empty() {
                return Err(Status::invalid_argument(
                    "resume_from_breakpoint execution_id is required",
                ));
            }
            if value.execution_id != execution.execution_id.as_ref() {
                return Err(Status::invalid_argument(
                    "resume_from_breakpoint execution_id does not match the request",
                ));
            }
            let mode = match value.mode.as_str() {
                "" | "node" => BreakpointResumeMode::Node,
                "prefix" => BreakpointResumeMode::Prefix,
                other => {
                    return Err(Status::invalid_argument(format!(
                        "resume_from_breakpoint mode must be node or prefix, got {other}"
                    )));
                }
            };
            RemoteControlAction::ResumeFromBreakpoint {
                node: value.node_id,
                mode,
            }
        }
        pb::control_action::Action::ResumeSaga(_) => RemoteControlAction::ResumeSaga,
        pb::control_action::Action::WakeWait(value) => {
            if value.payload_json.len() > DEFAULT_TRANSPORT_BYTES {
                return Err(Status::invalid_argument(
                    "wake payload exceeds transport byte limit",
                ));
            }
            let payload: Value = serde_json::from_slice(&value.payload_json).map_err(|error| {
                Status::invalid_argument(format!("wake payload must be JSON: {error}"))
            })?;
            let Value::Object(payload) = payload else {
                return Err(Status::invalid_argument(
                    "wake payload must be a JSON object",
                ));
            };
            RemoteControlAction::WakeWait {
                node: value.node,
                payload: JsonMap::from_iter(payload),
            }
        }
        pb::control_action::Action::CompleteHumanTask(value) => {
            RemoteControlAction::CompleteHumanTask {
                task_id: value.task_id,
                input: human_task_input(&value.input_json)?,
                principal: human_principal(value.principal),
                form_fingerprint: (!value.form_fingerprint.is_empty())
                    .then_some(value.form_fingerprint),
            }
        }
        pb::control_action::Action::RejectHumanTask(value) => {
            RemoteControlAction::RejectHumanTask {
                task_id: value.task_id,
                input: human_task_input(&value.input_json)?,
                reason: (!value.reason.is_empty()).then_some(value.reason),
                principal: human_principal(value.principal),
            }
        }
        pb::control_action::Action::CancelHumanTask(value) => {
            RemoteControlAction::CancelHumanTask {
                task_id: value.task_id,
                reason: value.reason,
            }
        }
        pb::control_action::Action::RestartFromPrefix(value) => {
            RemoteControlAction::RestartFromPrefix {
                up_to_sequence: value.up_to_sequence,
                target_definition: target_definition(&value.target_definition_json)?,
                target_version: target_version(&value.target_version)?,
                preview_token: preview_token(&value.preview_digest, &value.preview_expires_at)?,
            }
        }
        pb::control_action::Action::RestartAsNew(value) => RemoteControlAction::RestartAsNew {
            derive: restart_selector(value.derive),
            target_definition: target_definition(&value.target_definition_json)?,
            target_version: target_version(&value.target_version)?,
        },
        pb::control_action::Action::ResetToPoint(value) => RemoteControlAction::ResetToPoint {
            up_to_sequence: value.up_to_sequence,
            preview_token: preview_token(&value.preview_digest, &value.preview_expires_at)?
                .ok_or_else(|| {
                    Status::invalid_argument("reset_to_point preview token is required")
                })?,
        },
        pb::control_action::Action::Reschedule(value) => {
            let run_at = chrono::DateTime::parse_from_rfc3339(&value.run_at)
                .map_err(|error| {
                    Status::invalid_argument(format!("run_at must be RFC3339: {error}"))
                })?
                .with_timezone(&chrono::Utc);
            RemoteControlAction::Reschedule {
                item_id: value.item_id,
                expected_revision: value.expected_revision,
                run_at,
                reason: value.reason,
                actor: value.actor,
                idempotency_key: value.idempotency_key,
            }
        }
        pb::control_action::Action::Dequeue(value) => RemoteControlAction::Dequeue {
            item_id: value.item_id,
            expected_revision: value.expected_revision,
            reason: value.reason,
            actor: value.actor,
            idempotency_key: value.idempotency_key,
        },
    };
    let request = ExecutionControlRequest {
        scope,
        execution,
        command_id: request.command_id,
        expected_revision: request.expected_revision,
        reason: request.reason,
        action,
    };
    request
        .validate()
        .map_err(|error| ControlError::from_core(&error, ErrorPhase::Validation))?;
    Ok(request)
}

pub(super) fn target_definition(encoded: &[u8]) -> Result<Option<Box<WorkflowDocument>>, Status> {
    if encoded.is_empty() {
        return Ok(None);
    }
    if encoded.len() > DEFAULT_TRANSPORT_BYTES {
        return Err(Status::invalid_argument(
            "target definition exceeds transport byte limit",
        ));
    }
    let document = serde_json::from_slice(encoded).map_err(|error| {
        Status::invalid_argument(format!(
            "target definition must be a valid document: {error}"
        ))
    })?;
    Ok(Some(Box::new(document)))
}

pub(super) fn restart_selector(derive: Option<pb::RestartDeriveSelector>) -> RestartAsNewSelector {
    let derive = derive.unwrap_or_default();
    RestartAsNewSelector {
        state_keys: derive.state_keys,
        invocation_outputs: derive.invocation_outputs,
        promise_views: derive.promise_views,
    }
}

pub(super) fn restart_as_new_control_request(
    request: &pb::RestartAsNewRequest,
) -> Result<ExecutionControlRequest, Status> {
    control_request_from(pb::SubmitControlRequest {
        scope: request.scope.clone(),
        execution: request.execution.clone(),
        command_id: request.command_id.clone(),
        expected_revision: request.expected_revision,
        reason: request.reason.clone(),
        action: Some(pb::ControlAction {
            action: Some(pb::control_action::Action::RestartAsNew(pb::RestartAsNew {
                derive: request.derive.clone(),
                target_definition_json: request.target_definition_json.clone(),
                target_version: request.target_version.clone(),
            })),
        }),
    })
}

pub(super) fn reset_to_point_control_request(
    request: &pb::ResetToPointRequest,
) -> Result<ExecutionControlRequest, Status> {
    control_request_from(pb::SubmitControlRequest {
        scope: request.scope.clone(),
        execution: request.execution.clone(),
        command_id: request.command_id.clone(),
        expected_revision: request.expected_revision,
        reason: request.reason.clone(),
        action: Some(pb::ControlAction {
            action: Some(pb::control_action::Action::ResetToPoint(pb::ResetToPoint {
                up_to_sequence: request.up_to_sequence,
                preview_digest: request.preview_digest.clone(),
                preview_expires_at: request.preview_expires_at.clone(),
            })),
        }),
    })
}

pub(super) fn validate_restart_as_new_request(
    request: pb::RestartAsNewRequest,
) -> Result<pb::RestartAsNewRequest, Status> {
    restart_as_new_control_request(&request)?;
    Ok(request)
}

pub(super) fn validate_preview_reset_request(
    request: pb::PreviewResetRequest,
) -> Result<pb::PreviewResetRequest, Status> {
    scope_from(request.scope.clone())?;
    execution_from(request.execution.clone())?;
    Ok(request)
}

pub(super) fn validate_reset_to_point_request(
    request: pb::ResetToPointRequest,
) -> Result<pb::ResetToPointRequest, Status> {
    reset_to_point_control_request(&request)?;
    Ok(request)
}

pub(super) fn restart_receipt_from_command(
    source_execution: pb::ExecutionRef,
    command_id: &str,
    receipt: &pb::CommandReceipt,
) -> Result<pb::RestartReceipt, ControlError> {
    let new_execution = receipt.execution.clone().ok_or_else(|| {
        ControlError::new(
            ControlErrorCode::Internal,
            "control receipt has no execution",
        )
    })?;
    let outcome = match receipt.status {
        status if status == pb::CommandStatus::Applied as i32 => "created",
        status if status == pb::CommandStatus::Duplicate as i32 => "deduplicated",
        status if status == pb::CommandStatus::Rejected as i32 => "conflict",
        _ => "accepted",
    };
    Ok(pb::RestartReceipt {
        source_execution: Some(source_execution),
        new_execution: Some(new_execution),
        outcome: outcome.into(),
        dedupe_key: format!("control:{command_id}"),
    })
}

pub(super) fn target_version(raw: &str) -> Result<Option<Version>, Status> {
    if raw.is_empty() {
        return Ok(None);
    }
    raw.parse()
        .map(Some)
        .map_err(|_| Status::invalid_argument("target version must be a semver string"))
}

pub(super) fn preview_token(
    digest: &str,
    expires_at: &str,
) -> Result<Option<PreviewToken>, Status> {
    if digest.is_empty() && expires_at.is_empty() {
        return Ok(None);
    }
    if digest.is_empty() || expires_at.is_empty() {
        return Err(Status::invalid_argument(
            "a preview token needs both its digest and its expiry",
        ));
    }
    let expires_at = chrono::DateTime::parse_from_rfc3339(expires_at)
        .map_err(|_| Status::invalid_argument("preview expiry must be an RFC 3339 timestamp"))?
        .with_timezone(&chrono::Utc);
    Ok(Some(PreviewToken {
        digest: digest.to_string(),
        expires_at,
    }))
}

#[cfg(test)]
mod tests {
    use super::validate_get_migration_receipt_request;
    use crate::transport_impl::flektor_control_v1 as pb;

    fn request(
        migration_id: &str,
        execution: Option<pb::ExecutionRef>,
        command_id: &str,
    ) -> pb::GetMigrationReceiptRequest {
        pb::GetMigrationReceiptRequest {
            scope: Some(pb::Scope {
                organization: "test-org".into(),
                project: "default".into(),
                environment: "default".into(),
            }),
            migration_id: migration_id.into(),
            execution,
            command_id: command_id.into(),
        }
    }

    fn execution() -> pb::ExecutionRef {
        pb::ExecutionRef {
            execution_id: "execution-1".into(),
            run_id: "run-0".into(),
        }
    }

    #[test]
    fn migration_receipt_validation_accepts_both_supported_selectors() {
        // Arrange
        let by_migration_id = request("migration-1", None, "");
        let by_command_id = request("", Some(execution()), "command-1");

        // Act
        let migration_result = validate_get_migration_receipt_request(by_migration_id);
        let command_result = validate_get_migration_receipt_request(by_command_id);

        // Assert
        assert!(migration_result.is_ok());
        assert!(command_result.is_ok());
    }

    #[test]
    fn migration_receipt_validation_rejects_missing_partial_and_ambiguous_selectors() {
        // Arrange
        let invalid_requests = [
            request("", None, ""),
            request("", Some(execution()), ""),
            request("", None, "command-1"),
            request("migration-1", Some(execution()), "command-1"),
        ];

        // Act
        let errors = invalid_requests.map(|request| {
            validate_get_migration_receipt_request(request).expect_err("invalid receipt selector")
        });

        // Assert
        assert!(
            errors
                .iter()
                .all(|error| error.code() == tonic::Code::InvalidArgument)
        );
    }
}
