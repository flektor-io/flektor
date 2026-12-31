use crate::transport_impl::control::{
    ArchiveControlPort, QueryArchiveResponse, RestoreArchiveRequest,
};
use crate::transport_impl::control::{
    ArchiveRestoreReceipt, ArchivedExecutionSummary, ControlError, ControlErrorCode,
    ExecutionRef as WireExecutionRef, GetArchivedExecutionResponse, QueryArchiveRequest,
    RestoreArchiveResponse,
};
use crate::transport_impl::flektor_control_v1 as pb;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use flektor_contracts::domain::context::{ExecutionRef, NodeContext, Principal, ProductScope};
use flektor_contracts::domain::error::{CoreError, ErrorCode};
use flektor_contracts::domain::workflow::WorkflowStatus;
use flektor_contracts::ports;
use flektor_contracts::ports::VerifiedIdentity;
use flektor_core::application::archive_reader::{
    ArchiveReadError, ArchiveReadQuery, ArchiveRestoreResult, ArchivedExecutionDetail,
};

use crate::admin::TenantArchiveControlPort;
#[cfg(all(flektor_host_s3, not(target_arch = "wasm32")))]
use operations::ArchiveCall;
#[cfg(all(flektor_host_s3, not(target_arch = "wasm32")))]
mod operations;
#[cfg(all(flektor_host_s3, not(target_arch = "wasm32")))]
use crate::s3_archive::S3ArchiveExporter;

#[cfg(all(flektor_host_s3, not(target_arch = "wasm32")))]
#[async_trait]
impl TenantArchiveControlPort for S3ArchiveExporter {
    async fn export_execution(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<(), CoreError> {
        self.export(context, execution)
            .await
            .map(|_| ())
            .map_err(|_| CoreError::Store {
                reason: "organization archive export failed".into(),
            })
    }

    async fn has_archive(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<bool, CoreError> {
        match self.get_archived_execution(context, execution).await {
            Ok(_) => Ok(true),
            Err(ArchiveReadError::NotFound) => Ok(false),
            Err(_) => Err(CoreError::Store {
                reason: "organization archive lookup failed".into(),
            }),
        }
    }

    async fn purge_archived_execution(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        command_id: &str,
    ) -> Result<(), CoreError> {
        self.purge(context, execution, command_id.to_owned())
            .await
            .map(|_| ())
            .map_err(|_| CoreError::ExecutionConflict)
    }
}

fn scope_from(request: Option<pb::ArchiveScope>) -> Result<ProductScope, ControlError> {
    let Some(scope) = request else {
        return Err(archive_error(&ArchiveReadError::InvalidRequest));
    };
    ProductScope::new(scope.organization_id, scope.project_id, scope.environment)
        .map_err(|_| archive_error(&ArchiveReadError::InvalidRequest))
}

fn execution_from(request: Option<WireExecutionRef>) -> Result<ExecutionRef, ControlError> {
    let Some(execution) = request else {
        return Err(archive_error(&ArchiveReadError::InvalidRequest));
    };
    ExecutionRef::new(execution.execution_id, execution.run_id)
        .map_err(|_| archive_error(&ArchiveReadError::InvalidRequest))
}

fn node_context(
    scope: ProductScope,
    execution: Option<ExecutionRef>,
    principal: Principal,
) -> NodeContext {
    let mut context = NodeContext::new();
    context.execution.scope = scope.clone();
    context.execution.namespace.clone_from(&scope.project_id);
    context.execution.environment = scope.environment;
    context.execution.principal = principal;
    if let Some(execution) = execution {
        context.execution.execution = execution;
    }
    context
}

fn read_query(
    request: QueryArchiveRequest,
) -> Result<(NodeContext, ArchiveReadQuery), ControlError> {
    let scope = scope_from(request.scope)?;
    let archived_after = parse_time(&request.archived_after)?;
    let archived_before = parse_time(&request.archived_before)?;
    let terminal_status = if request.terminal_status.is_empty() {
        None
    } else {
        Some(
            request
                .terminal_status
                .parse::<WorkflowStatus>()
                .map_err(|_| archive_error(&ArchiveReadError::InvalidRequest))?,
        )
    };
    let page_size = u16::try_from(request.page_size)
        .map_err(|_| archive_error(&ArchiveReadError::InvalidRequest))?;
    Ok((
        node_context(scope, None, Principal::anonymous()),
        ArchiveReadQuery {
            workflow_id: (!request.workflow_id.is_empty()).then_some(request.workflow_id),
            archived_after,
            archived_before,
            terminal_status,
            archive_id: (!request.archive_id.is_empty()).then_some(request.archive_id),
            page_size,
            cursor: (!request.cursor.is_empty()).then_some(request.cursor),
        },
    ))
}

fn parse_time(value: &str) -> Result<Option<DateTime<Utc>>, ControlError> {
    if value.is_empty() {
        return Ok(None);
    }
    DateTime::parse_from_rfc3339(value)
        .map(|time| Some(time.to_utc()))
        .map_err(|_| archive_error(&ArchiveReadError::InvalidRequest))
}

fn detail_response(
    detail: ArchivedExecutionDetail,
) -> Result<GetArchivedExecutionResponse, ControlError> {
    let manifest = detail.archived.manifest;
    let events_json = detail
        .events
        .into_iter()
        .map(|event| {
            serde_json::to_vec(&event).map_err(|_| archive_error(&ArchiveReadError::Corrupt))
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(GetArchivedExecutionResponse {
        archive_id: detail.archived.archive_id,
        execution: Some(WireExecutionRef {
            execution_id: manifest.execution.execution_id.into(),
            run_id: manifest.execution.run_id.into(),
        }),
        workflow_id: manifest.definition_id,
        terminal_status: manifest.terminal_status.to_string(),
        archived_at: detail.archived_at.to_rfc3339(),
        restored_at: detail
            .restored_at
            .map_or_else(String::new, |time| time.to_rfc3339()),
        manifest_digest: detail.archived.manifest_digest,
        read_point: detail.archived.read_point,
        source: detail.source,
        age_seconds: detail.age_seconds,
        events_json,
    })
}

fn restore_response(
    response: ArchiveRestoreResult,
) -> Result<RestoreArchiveResponse, ControlError> {
    let execution = detail_response(response.execution)?;
    Ok(RestoreArchiveResponse {
        receipt: Some(ArchiveRestoreReceipt {
            archive_id: response.receipt.archive_id,
            execution: Some(WireExecutionRef {
                execution_id: response.receipt.execution.execution_id.into(),
                run_id: response.receipt.execution.run_id.into(),
            }),
            command_id: response.receipt.command_id,
            fingerprint: response.receipt.fingerprint,
            restored_at: response.receipt.restored_at.to_rfc3339(),
            duplicate: response.receipt.duplicate,
        }),
        execution: Some(execution),
    })
}

fn summary(
    summary: ports::ArchivedExecutionSummary,
    source: String,
    age_seconds: u64,
) -> ArchivedExecutionSummary {
    ArchivedExecutionSummary {
        archive_id: summary.archive_id,
        execution: Some(WireExecutionRef {
            execution_id: summary.execution.execution_id.into(),
            run_id: summary.execution.run_id.into(),
        }),
        workflow_id: summary.workflow_id,
        terminal_status: summary.terminal_status.to_string(),
        archived_at: summary.archived_at.to_rfc3339(),
        restored_at: summary
            .restored_at
            .map_or_else(String::new, |time| time.to_rfc3339()),
        manifest_digest: summary.manifest_digest,
        source,
        age_seconds,
    }
}

fn archive_error(error: &ArchiveReadError) -> ControlError {
    let status = match &error {
        ArchiveReadError::InvalidRequest | ArchiveReadError::CursorInvalid => {
            ControlErrorCode::InvalidArgument
        }
        ArchiveReadError::NotFound => ControlErrorCode::NotFound,
        ArchiveReadError::Incompatible
        | ArchiveReadError::Corrupt
        | ArchiveReadError::CommandConflict => ControlErrorCode::Conflict,
        ArchiveReadError::QuotaExceeded => ControlErrorCode::ResourceExhausted,
        ArchiveReadError::AuthorizationDenied => ControlErrorCode::PermissionDenied,
        ArchiveReadError::AuthorizationUnavailable
        | ArchiveReadError::AuditUnavailable
        | ArchiveReadError::Dependency => ControlErrorCode::Unavailable,
    };
    ControlError::with_stable_error_code(
        status,
        ErrorCode::from_wire(error.code()),
        error.to_string(),
    )
}

fn principal_from(identity: VerifiedIdentity) -> Principal {
    identity.principal
}

#[cfg(all(flektor_host_s3, not(target_arch = "wasm32")))]
#[async_trait::async_trait]
impl ArchiveControlPort for S3ArchiveExporter {
    async fn query_archive(
        &self,
        identity: VerifiedIdentity,
        request: QueryArchiveRequest,
    ) -> Result<QueryArchiveResponse, ControlError> {
        let (mut context, query) = read_query(request)?;
        context.execution.principal = principal_from(identity);
        let result = self
            .query_archives(&context, query)
            .await
            .map_err(|error| archive_error(&error))?;
        let executions = result
            .executions
            .into_iter()
            .map(|entry| summary(entry.summary, entry.source, entry.age_seconds))
            .collect();
        Ok(QueryArchiveResponse {
            executions,
            next_cursor: result.next_cursor.unwrap_or_default(),
        })
    }

    async fn get_archived_execution(
        &self,
        identity: VerifiedIdentity,
        request: pb::GetArchivedExecutionRequest,
    ) -> Result<GetArchivedExecutionResponse, ControlError> {
        let scope = scope_from(request.scope)?;
        let execution = execution_from(request.execution)?;
        let context = node_context(scope, Some(execution.clone()), principal_from(identity));
        self.get_archived_execution(&context, &execution)
            .await
            .map_err(|error| archive_error(&error))
            .and_then(detail_response)
    }

    async fn restore_archive(
        &self,
        identity: VerifiedIdentity,
        request: RestoreArchiveRequest,
    ) -> Result<RestoreArchiveResponse, ControlError> {
        let scope = scope_from(request.scope)?;
        let execution = execution_from(request.execution)?;
        let context = node_context(scope, Some(execution.clone()), principal_from(identity));
        self.restore_archived_execution(&context, &execution, request.command_id)
            .await
            .map_err(|error| archive_error(&error))
            .and_then(restore_response)
    }

    async fn invoke_archive(
        &self,
        identity: VerifiedIdentity,
        request: pb::ArchiveOperationRequest,
    ) -> Result<pb::ArchiveOperationResponse, ControlError> {
        let scope = scope_from(request.scope)?;
        let call = ArchiveCall {
            exporter: self,
            scope,
            principal: principal_from(identity),
        };
        call.run(&request.operation, &request.input_json).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wire_scope() -> pb::ArchiveScope {
        pb::ArchiveScope {
            organization_id: "acme".into(),
            project_id: "orders".into(),
            environment: "development".into(),
        }
    }

    #[test]
    fn valid_scope_execution_and_query_are_mapped_to_domain_types() {
        // Arrange
        let archived_after = "2026-10-20T12:00:00Z";
        let archived_before = "2026-10-21T12:00:00+00:00";
        let request = QueryArchiveRequest {
            scope: Some(wire_scope()),
            workflow_id: "orders-flow".into(),
            archived_after: archived_after.into(),
            archived_before: archived_before.into(),
            terminal_status: "succeeded".into(),
            archive_id: "archive-123".into(),
            page_size: 12,
            cursor: "cursor-1".into(),
        };

        // Act
        let scope = scope_from(Some(wire_scope())).expect("valid product scope");
        let execution = execution_from(Some(WireExecutionRef {
            execution_id: "execution-1".into(),
            run_id: "run-1".into(),
        }))
        .expect("valid execution reference");
        let (context, query) = read_query(request).expect("valid archive query");

        // Assert
        assert_eq!(scope.organization_id, "acme");
        assert_eq!(execution.execution_id, "execution-1");
        assert_eq!(context.execution.scope, scope);
        assert_eq!(context.execution.namespace, "orders");
        assert_eq!(context.execution.environment, "development");
        assert_eq!(context.execution.principal, Principal::anonymous());
        assert_eq!(query.workflow_id.as_deref(), Some("orders-flow"));
        assert_eq!(query.terminal_status, Some(WorkflowStatus::Succeeded));
        assert_eq!(query.archive_id.as_deref(), Some("archive-123"));
        assert_eq!(query.page_size, 12);
        assert_eq!(query.cursor.as_deref(), Some("cursor-1"));
        assert_eq!(
            query.archived_after,
            Some(parse_time(archived_after).unwrap().unwrap())
        );
        assert_eq!(
            query.archived_before,
            Some(parse_time(archived_before).unwrap().unwrap())
        );
        assert!(parse_time("").expect("empty bound is omitted").is_none());
    }

    #[test]
    fn invalid_scope_execution_and_query_are_rejected() {
        // Arrange
        let invalid_scope = pb::ArchiveScope {
            organization_id: String::new(),
            ..wire_scope()
        };

        // Act
        let missing_scope = scope_from(None);
        let malformed_scope = scope_from(Some(invalid_scope));
        let missing_execution = execution_from(None);
        let malformed_execution = execution_from(Some(WireExecutionRef {
            execution_id: String::new(),
            run_id: "run-1".into(),
        }));
        let invalid_timestamp = read_query(QueryArchiveRequest {
            scope: Some(wire_scope()),
            archived_after: "yesterday".into(),
            ..QueryArchiveRequest::default()
        });
        let invalid_status = read_query(QueryArchiveRequest {
            scope: Some(wire_scope()),
            terminal_status: "complete".into(),
            ..QueryArchiveRequest::default()
        });
        let oversized_page = read_query(QueryArchiveRequest {
            scope: Some(wire_scope()),
            page_size: u32::from(u16::MAX) + 1,
            ..QueryArchiveRequest::default()
        });
        let invalid_query_scope = read_query(QueryArchiveRequest::default());

        // Assert
        for error in [
            missing_scope.unwrap_err(),
            malformed_scope.unwrap_err(),
            missing_execution.unwrap_err(),
            malformed_execution.unwrap_err(),
            invalid_timestamp.err().expect("invalid timestamp rejected"),
            invalid_status.err().expect("invalid status rejected"),
            oversized_page.err().expect("oversized page rejected"),
            invalid_query_scope
                .err()
                .expect("missing query scope rejected"),
        ] {
            assert_eq!(error.code, ControlErrorCode::InvalidArgument);
        }
        assert_eq!(
            parse_time("not-an-rfc3339-time").unwrap_err().code,
            ControlErrorCode::InvalidArgument
        );
    }

    #[test]
    fn archive_read_errors_keep_their_control_error_classification() {
        // Arrange
        let cases = [
            (
                ArchiveReadError::InvalidRequest,
                ControlErrorCode::InvalidArgument,
            ),
            (
                ArchiveReadError::CursorInvalid,
                ControlErrorCode::InvalidArgument,
            ),
            (ArchiveReadError::NotFound, ControlErrorCode::NotFound),
            (ArchiveReadError::Incompatible, ControlErrorCode::Conflict),
            (ArchiveReadError::Corrupt, ControlErrorCode::Conflict),
            (
                ArchiveReadError::CommandConflict,
                ControlErrorCode::Conflict,
            ),
            (
                ArchiveReadError::QuotaExceeded,
                ControlErrorCode::ResourceExhausted,
            ),
            (
                ArchiveReadError::AuthorizationDenied,
                ControlErrorCode::PermissionDenied,
            ),
            (
                ArchiveReadError::AuthorizationUnavailable,
                ControlErrorCode::Unavailable,
            ),
            (
                ArchiveReadError::AuditUnavailable,
                ControlErrorCode::Unavailable,
            ),
            (ArchiveReadError::Dependency, ControlErrorCode::Unavailable),
        ];

        // Act
        let mapped = cases
            .into_iter()
            .map(|(error, expected)| (archive_error(&error), expected))
            .collect::<Vec<_>>();

        // Assert
        for (actual, expected) in mapped {
            assert_eq!(actual.code, expected);
        }
    }
}
