//! Event ingress, restart, and control receipt operations.

use super::*;

impl EmbeddedControlHost {
    pub(super) async fn dispatch_get_control_receipt(
        &self,
        context: ControlRequestContext,
        scope: ControlScope,
        execution: CoreExecutionRef,
        command_id: String,
    ) -> Result<pb::CommandReceipt, ControlError> {
        self.authorize_control_scope(
            &context,
            &scope,
            AuthorizationPermission::WorkflowRead,
            "get_control_receipt",
        )
        .await?;
        let identity = control_receipt_identity(&scope, &execution, command_id)?;
        if let Some(store) = self.control_receipt_store().await
            && let Some(record) = store
                .lookup_scoped_control_receipt(&identity)
                .await
                .map_err(core_error)?
        {
            return self.receipt_from_record(&identity, record, false).await;
        }
        let record = self
            .receipts
            .lock()
            .await
            .get(&identity)
            .cloned()
            .ok_or_else(|| {
                ControlError::new(ControlErrorCode::NotFound, "control receipt was not found")
            })?;
        self.receipt_from_record(&identity, record, false).await
    }

    pub(super) async fn dispatch_preview_restart(
        &self,
        context: ControlRequestContext,
        request: pb::PreviewRestartRequest,
    ) -> Result<pb::PreviewRestartResponse, ControlError> {
        let scope = control_scope(request.scope)?;
        let execution = execution_ref(request.execution)?;
        self.authorize_control_scope(
            &context,
            &scope,
            AuthorizationPermission::WorkflowRead,
            "preview_restart",
        )
        .await?;
        let view = self.view(&execution).await?;
        ensure_scope(&view, &scope)?;
        let target_definition = if request.target_definition_json.is_empty() {
            None
        } else {
            Some(
                serde_json::from_slice::<WorkflowDocument>(&request.target_definition_json)
                    .map_err(|_error| {
                        ControlError::invalid(format!(
                            "target_definition_json is invalid: {error}",
                            error = "<redacted>"
                        ))
                    })?,
            )
        };
        let target_version = if request.target_version.is_empty() {
            None
        } else {
            Some(
                request
                    .target_version
                    .parse()
                    .map_err(|_| ControlError::invalid("target_version must be a semver string"))?,
            )
        };
        let preview = self
            .runtime
            .read()
            .await
            .preview_restart(
                &scope,
                &execution,
                request.up_to_sequence,
                target_definition,
                target_version,
            )
            .await
            .map_err(|error| runtime_core_error_for(error, "PreviewRestart"))?;
        Ok(pb::PreviewRestartResponse {
            preview_json: serde_json::to_vec(&preview).map_err(core_error)?,
        })
    }

    pub(super) async fn dispatch_register_source_binding(
        &self,
        context: ControlRequestContext,
        request: pb::RegisterSourceBindingRequest,
    ) -> Result<pb::RegisterSourceBindingResponse, ControlError> {
        let scope = control_scope(request.scope)?;
        self.authorize_control_scope(
            &context,
            &scope,
            AuthorizationPermission::WorkflowStart,
            "register_source_binding",
        )
        .await?;
        let binding: SourceBinding = serde_json::from_slice(&request.binding_json)
            .map_err(|_| ControlError::invalid("binding_json must contain a source binding"))?;
        let entity_outside_scope = matches!(
            &binding.target,
            SourceBindingTarget::EntityCommand {
                organization_id,
                project_id,
                environment,
                ..
            } if *organization_id != scope.organization
                || *project_id != scope.namespace
                || *environment != scope.environment
        );
        let binding_outside_scope = binding.scope.organization_id != scope.organization
            || binding.scope.project_id != scope.namespace
            || binding.scope.environment != scope.environment;
        if binding_outside_scope || entity_outside_scope {
            return Err(ControlError::invalid(
                "the source binding must stay in the request scope",
            ));
        }
        let registered = self
            .runtime
            .read()
            .await
            .register_source_binding(binding)
            .await
            .map_err(core_error)?;
        Ok(pb::RegisterSourceBindingResponse {
            binding_id: registered.binding_id,
            revision: registered.revision,
        })
    }

    pub(super) async fn dispatch_publish_event(
        &self,
        context: ControlRequestContext,
        request: pb::PublishEventRequest,
    ) -> Result<pb::PublishEventResponse, ControlError> {
        let scope = request
            .scope
            .as_ref()
            .ok_or_else(|| ControlError::invalid("scope is required"))?;
        let authorization_scope = control_scope(Some(scope.clone()))?;
        self.authorize_control_scope(
            &context,
            &authorization_scope,
            AuthorizationPermission::WorkflowStart,
            "publish_event",
        )
        .await?;
        let payload = if request.payload_json.is_empty() {
            serde_json::Map::new()
        } else {
            let value: Value = serde_json::from_slice(&request.payload_json).map_err(|_error| {
                ControlError::invalid(format!(
                    "payload_json is invalid: {error}",
                    error = "<redacted>"
                ))
            })?;
            value
                .as_object()
                .cloned()
                .ok_or_else(|| ControlError::invalid("payload_json must contain a JSON object"))?
        };
        let occurred_at = if request.occurred_at.is_empty() {
            None
        } else {
            Some(request.occurred_at.parse().map_err(|_error| {
                ControlError::invalid(format!(
                    "occurred_at is invalid: {error}",
                    error = "<redacted>"
                ))
            })?)
        };
        let receipt = self
            .runtime
            .read()
            .await
            .publish_event(EventIngressRequest {
                scope: EventIngressScope {
                    namespace: scope.project.clone(),
                    environment: scope.environment.clone(),
                },
                event: EventEnvelope {
                    event_type: request.event_name,
                    payload,
                    event_id: request.event_id.clone(),
                    scope: Some(ProductScope {
                        organization_id: scope.organization.clone(),
                        project_id: scope.project.clone(),
                        environment: scope.environment.clone(),
                    }),
                    correlation_key: request.correlation_key,
                    occurred_at,
                    ..EventEnvelope::default()
                },
                target_execution: None,
                target_node: None,
                source_identity: None,
                event_catalog_digest: None,
            })
            .await
            .map_err(core_error)?;
        Ok(pb::PublishEventResponse {
            event_id: request.event_id,
            delivered_waits: receipt.delivered_waits as u64,
            duplicate: receipt.duplicate,
        })
    }

    pub(super) async fn dispatch_restart_as_new(
        &self,
        context: ControlRequestContext,
        request: pb::RestartAsNewRequest,
    ) -> Result<pb::RestartReceipt, ControlError> {
        let scope = control_scope(request.scope)?;
        let execution = execution_ref(request.execution)?;
        self.authorize_control_scope(
            &context,
            &scope,
            AuthorizationPermission::WorkflowStart,
            "restart_as_new",
        )
        .await?;
        let view = self.view(&execution).await?;
        ensure_scope(&view, &scope)?;
        let derive = request.derive.unwrap_or_default();
        let selector = RestartAsNewSelector {
            state_keys: derive.state_keys,
            invocation_outputs: derive.invocation_outputs,
            promise_views: derive.promise_views,
        };
        let target_definition = if request.target_definition_json.is_empty() {
            None
        } else {
            Some(
                serde_json::from_slice::<WorkflowDocument>(&request.target_definition_json)
                    .map_err(|_error| {
                        ControlError::invalid(format!(
                            "target_definition_json is invalid: {error}",
                            error = "<redacted>"
                        ))
                    })?,
            )
        };
        let target_version = if request.target_version.is_empty() {
            None
        } else {
            Some(
                request
                    .target_version
                    .parse()
                    .map_err(|_| ControlError::invalid("target_version must be a semver string"))?,
            )
        };
        let receipt = self
            .runtime
            .read()
            .await
            .restart_as_new(
                &scope,
                &execution,
                selector,
                target_definition,
                target_version,
                request.reason,
            )
            .await
            .map_err(|error| runtime_core_error_for(error, "RestartAsNew"))?;
        Ok(restart_receipt(receipt))
    }
}
