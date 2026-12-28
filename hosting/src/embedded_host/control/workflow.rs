//! Workflow registration, validation, and migration operations.

use super::*;
use crate::contracts::ports::AuthorizationPermission;
use crate::domain::workflow::{MAX_MIGRATION_MAP_BYTES, MigrationMap};
use tokio::time::timeout as TimeTimeout;

impl EmbeddedControlHost {
    pub(super) async fn dispatch_unregister_workflow(
        &self,
        context: ControlRequestContext,
        request: pb::UnregisterWorkflowRequest,
    ) -> Result<pb::UnregisterWorkflowResponse, ControlError> {
        let scope = control_scope(request.scope)?;
        self.authorize_control_scope(
            &context,
            &scope,
            AuthorizationPermission::WorkflowStart,
            "unregister_workflow",
        )
        .await?;
        let product_scope =
            ProductScope::new(&scope.organization, &scope.namespace, &scope.environment)
                .map_err(core_error)?;
        let removed = self
            .runtime
            .write()
            .await
            .unregister_workflow(
                &request.workflow_id,
                &request.workflow_version,
                &product_scope,
            )
            .map_err(|error| ControlError::from_core(&error, ErrorPhase::Validation))?;
        Ok(pb::UnregisterWorkflowResponse { removed })
    }

    pub(super) async fn dispatch_plan_migration(
        &self,
        context: ControlRequestContext,
        request: pb::PlanMigrationRequest,
    ) -> Result<pb::MigrationPlan, ControlError> {
        let scope = control_scope(request.scope)?;
        self.authorize_control_scope(
            &context,
            &scope,
            AuthorizationPermission::ExecutionMigratePlan,
            "plan_migration",
        )
        .await?;
        let execution = execution_ref(request.execution)?;
        let product_scope =
            ProductScope::new(&scope.organization, &scope.namespace, &scope.environment)
                .map_err(core_error)?;

        match TimeTimeout(
            Duration::new(5, 0),
            self.build_migration_plan(
                &scope,
                &product_scope,
                &execution,
                &request.target_version,
                &request.transform_digest,
            ),
        )
        .await
        {
            Ok(result) => result,
            Err(_) => Err(ControlError::new(
                ControlErrorCode::DeadlineExceeded,
                "migration planning exceeded its 5 second deadline",
            )),
        }
    }

    pub(super) async fn dispatch_register_graph_workflow(
        &self,
        context: ControlRequestContext,
        request: pb::RegisterGraphWorkflowRequest,
    ) -> Result<pb::WorkflowRegistrationResponse, ControlError> {
        let scope = control_scope(request.scope)?;
        self.authorize_control_scope(
            &context,
            &scope,
            AuthorizationPermission::WorkflowStart,
            "register_graph_workflow",
        )
        .await?;
        let migration_map = if request.migration_map_json.is_empty() {
            None
        } else {
            if request.migration_map_json.len() > MAX_MIGRATION_MAP_BYTES {
                return Err(ControlError::invalid(
                    "migration map exceeds its size limit",
                ));
            }
            Some(
                serde_json::from_slice::<MigrationMap>(&request.migration_map_json)
                    .map_err(|_error| ControlError::invalid("migration map JSON is invalid"))?,
            )
        };
        let source_ref = if request.source_ref_json.is_empty() {
            None
        } else {
            Some(
                serde_json::from_slice::<RemoteReference>(&request.source_ref_json).map_err(
                    |_error| {
                        ControlError::invalid(format!(
                            "source_ref_json is invalid: {error}",
                            error = "<redacted>"
                        ))
                    },
                )?,
            )
        };
        let (document, provided_digest, resolved) = if request.source_ref_json.is_empty() {
            let document: AuthoringWorkflow = serde_json::from_slice(&request.document_json)
                .map_err(|_error| {
                    ControlError::invalid(format!(
                        "document_json is invalid: {error}",
                        error = "<redacted>"
                    ))
                })?;
            (document, request.digest, None)
        } else {
            let (document, digest, resolved) = self
                .resolve_remote_graph(&scope, &request.source_ref_json)
                .await?;
            (document, digest, Some(resolved))
        };
        let source_ref = source_ref
            .map(|reference| reference.sanitized())
            .transpose()
            .map_err(remote_resolution_error)?;
        let remote = match (source_ref, resolved) {
            (Some(source_ref), Some(resolved)) => Some(RemoteRegistrationMetadata {
                source_ref,
                resolved,
            }),
            (None, None) => None,
            _ => {
                return Err(ControlError::invalid(
                    "remote registration metadata is incomplete",
                ));
            }
        };
        self.register_graph(
            &scope,
            GraphRegistrationMetadata {
                workflow_id: request.workflow_id,
                version: request.workflow_version,
                digest: provided_digest,
                event_catalog_digest: request.event_catalog_digest,
                migration_map,
            },
            document,
            remote,
        )
        .await
    }

    pub(super) async fn dispatch_validate_graph_workflow(
        &self,
        context: ControlRequestContext,
        request: pb::ValidateGraphWorkflowRequest,
    ) -> Result<pb::ValidationReportResponse, ControlError> {
        let scope = control_scope(request.scope)?;
        self.authorize_control_scope(
            &context,
            &scope,
            AuthorizationPermission::WorkflowRead,
            "validate_graph_workflow",
        )
        .await?;
        let document: AuthoringWorkflow =
            serde_json::from_slice(&request.document_json).map_err(|_error| {
                ControlError::invalid(format!(
                    "document_json is invalid: {error}",
                    error = "<redacted>"
                ))
            })?;
        self.validate_graph(&scope, document).await
    }
}
