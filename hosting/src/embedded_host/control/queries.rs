//! Read-only control operations and paged execution views.

use super::super::{node_test, span_export_enabled, trace_for_view, visibility};
use super::*;
use crate::contracts::ports::ExecutionAuditConnectorKey;
use crate::engine_core::host::HostMode;
use tokio::time::timeout as TimeTimeout;

fn archive_scope(scope: Option<pb::ArchiveScope>) -> Result<ControlScope, ControlError> {
    let scope = scope.ok_or_else(|| ControlError::invalid("scope is required"))?;
    let scope = ControlScope {
        organization: scope.organization_id,
        namespace: scope.project_id,
        environment: scope.environment,
    };
    scope.validate().map_err(core_error)?;
    Ok(scope)
}

impl EmbeddedControlHost {
    #[cfg(test)]
    async fn pause_runtime_read_for_test(&self) {
        if let Some(gate) = &self.runtime_read_gate {
            gate.pause().await;
        }
    }

    pub(super) async fn dispatch_count_executions(
        &self,
        context: ControlRequestContext,
        request: pb::CountExecutionsRequest,
    ) -> Result<pb::CountExecutionsResponse, ControlError> {
        let config = self.visibility_config()?;
        let (scope, filter) = visibility::count_parts(&request)?;
        let product_scope =
            ProductScope::new(&scope.organization, &scope.namespace, &scope.environment)
                .map_err(core_error)?;
        let identity = self
            .authorize_visibility(&context, &product_scope, "count")
            .await?;
        filter
            .validate_with_max_terms(config.query_max_terms)
            .map_err(|_| visibility::query_error(VisibilityQueryError::RateLimited))?;
        if !self
            .visibility_rate_limiter
            .acquire(&identity, config.query_rate_per_minute)
            .await
        {
            return Err(visibility::query_error(VisibilityQueryError::RateLimited));
        }
        let provider = self
            .visibility_query
            .as_ref()
            .ok_or_else(|| visibility::query_error(VisibilityQueryError::Unavailable))?;
        let count = provider
            .count(&product_scope, filter)
            .await
            .map_err(visibility::query_error)?;
        Ok(visibility::count_response(&count))
    }

    pub(super) async fn dispatch_effective_config(
        &self,
        context: ControlRequestContext,
        scope: ControlScope,
    ) -> Result<pb::GetEffectiveConfigResponse, ControlError> {
        self.authorize_control_scope(
            &context,
            &scope,
            AuthorizationPermission::HostStatusRead,
            "effective_config",
        )
        .await?;
        let runtime_config = {
            let runtime = self.runtime.read().await;
            runtime.runtime_config()
        };
        #[cfg(test)]
        self.pause_runtime_read_for_test().await;
        let view = runtime_config.effective_config().await;
        let observation = StatusObservation::process_local();
        Ok(effective_config_response(
            &view,
            self.result_reservations.window_millis(),
            &self.capacity_findings,
            &observation,
        ))
    }

    pub(super) async fn dispatch_export_replay(
        &self,
        context: ControlRequestContext,
        scope: ControlScope,
        execution: CoreExecutionRef,
    ) -> Result<pb::ExportReplayResponse, ControlError> {
        self.authorize_control_scope(
            &context,
            &scope,
            AuthorizationPermission::WorkflowRead,
            "export_replay",
        )
        .await?;
        let view = self.view(&execution).await?;
        ensure_scope(&view, &scope)?;
        let replay_handle = {
            let runtime = self.runtime.read().await;
            runtime.replay_read_handle()
        };
        #[cfg(test)]
        self.pause_runtime_read_for_test().await;
        let events = replay_handle
            .replay_execution(&execution)
            .await
            .map_err(runtime_core_error)?;
        let exported_at = Utc::now().to_rfc3339();
        let source_workflow = serde_json::to_value(&view.definition).map_err(core_error)?;
        let execution_snapshot = serde_json::to_value(&view).map_err(core_error)?;
        let replay_export = serde_json::json!({
            "format": "flektor.replay-export/v1",
            "sourceWorkflow": source_workflow,
            "execution": execution_snapshot,
            "events": events,
        });
        Ok(pb::ExportReplayResponse {
            replay_json: serde_json::to_vec(&replay_export).map_err(core_error)?,
            history_complete: true,
            exported_at,
        })
    }

    pub(super) async fn dispatch_get_archived_execution(
        &self,
        context: ControlRequestContext,
        request: pb::GetArchivedExecutionRequest,
    ) -> Result<pb::GetArchivedExecutionResponse, ControlError> {
        let identity = self.verify_control_identity(&context).await?;
        let scope = archive_scope(request.scope.clone())?;
        self.authorize_verified_control_scope(
            &identity,
            &scope,
            AuthorizationPermission::WorkflowRead,
            "get_archived_execution",
        )
        .await?;
        self.archive_control
            .as_ref()
            .ok_or_else(|| {
                ControlError::with_stable_error_code(
                    ControlErrorCode::Unavailable,
                    ErrorCode::ArchiveUnavailable,
                    "archive provider is unavailable",
                )
            })?
            .get_archived_execution(identity, request)
            .await
    }

    pub(super) async fn dispatch_get_execution(
        &self,
        context: ControlRequestContext,
        scope: ControlScope,
        execution: CoreExecutionRef,
    ) -> Result<pb::ExecutionDetail, ControlError> {
        self.authorize_control_scope(
            &context,
            &scope,
            AuthorizationPermission::WorkflowRead,
            "get_execution",
        )
        .await?;
        match self.view(&execution).await {
            Ok(view) => {
                ensure_scope(&view, &scope)?;
                Ok(detail(&view))
            }
            Err(error) if error.code == ControlErrorCode::NotFound => {
                node_test::node_test_detail(self, &scope, &execution).await
            }
            Err(error) => Err(error),
        }
    }

    pub(super) async fn dispatch_get_execution_trace(
        &self,
        context: ControlRequestContext,
        request: pb::GetExecutionTraceRequest,
    ) -> Result<pb::GetExecutionTraceResponse, ControlError> {
        let execution = execution_ref(request.execution)?;
        let scope = control_scope(request.scope)?;
        self.authorize_control_scope(
            &context,
            &scope,
            AuthorizationPermission::WorkflowRead,
            "get_execution_trace",
        )
        .await?;
        let view = self.view(&execution).await?;
        ensure_scope(&view, &scope)?;
        let include_trace_id = {
            let runtime = self.runtime.read().await;
            span_export_enabled(&runtime)
        };
        let trace = trace_for_view(&view, include_trace_id);
        let trace_json = serde_json::to_string(&trace)
            .map_err(|error| ControlError::new(ControlErrorCode::Unavailable, error.to_string()))?;
        Ok(pb::GetExecutionTraceResponse { trace_json })
    }

    pub(super) async fn dispatch_set_capture(
        &self,
        context: ControlRequestContext,
        request: pb::SetCaptureRequest,
    ) -> Result<pb::SetCaptureResponse, ControlError> {
        let execution = execution_ref(request.execution)?;
        let scope = control_scope(request.scope)?;
        self.authorize_control_scope(
            &context,
            &scope,
            AuthorizationPermission::WorkflowControl,
            "set_capture",
        )
        .await?;
        let current = self.view(&execution).await?;
        ensure_scope(&current, &scope)?;
        if current.revision != request.expected_revision {
            return Err(ControlError::new(
                ControlErrorCode::Conflict,
                "execution revision does not match the capture request",
            ));
        }
        let scope = ProductScope::new(&scope.organization, &scope.namespace, &scope.environment)
            .map_err(core_error)?;
        let runtime = self.runtime.read().await;
        let updated = runtime
            .set_capture_outputs(
                &scope,
                &execution,
                request.expected_revision,
                &request.command_id,
                request.outputs_enabled,
            )
            .await
            .map_err(core_error)?;
        Ok(pb::SetCaptureResponse {
            execution: Some(pb::ExecutionRef {
                execution_id: execution.execution_id.to_string(),
                run_id: execution.run_id.to_string(),
            }),
            revision: updated.revision,
            outputs_enabled: updated.metadata.include_node_outputs,
        })
    }

    pub(super) async fn dispatch_explain_readiness(
        &self,
        context: ControlRequestContext,
        request: pb::ExplainReadinessRequest,
    ) -> Result<pb::ExplainReadinessResponse, ControlError> {
        let execution = execution_ref(request.execution)?;
        let scope = control_scope(request.scope)?;
        self.authorize_control_scope(
            &context,
            &scope,
            AuthorizationPermission::WorkflowRead,
            "explain_readiness",
        )
        .await?;
        let view = self.view(&execution).await?;
        ensure_scope(&view, &scope)?;
        let runtime = self.runtime.read().await;
        let handle = runtime.read_handle();
        let readiness = handle
            .explain_readiness(
                &execution,
                (!request.node_id.is_empty()).then_some(request.node_id.as_str()),
            )
            .await
            .map_err(core_error)?;
        let readiness_json = serde_json::to_string(&readiness)
            .map_err(|error| ControlError::new(ControlErrorCode::Unavailable, error.to_string()))?;
        Ok(pb::ExplainReadinessResponse { readiness_json })
    }

    pub(super) async fn dispatch_get_pending_execution_status(
        &self,
        context: ControlRequestContext,
        scope: ControlScope,
        execution: CoreExecutionRef,
    ) -> Result<pb::PendingExecutionStatus, ControlError> {
        self.authorize_control_scope(
            &context,
            &scope,
            AuthorizationPermission::WorkflowRead,
            "get_pending_execution_status",
        )
        .await?;
        let view = self.view(&execution).await?;
        ensure_scope(&view, &scope)?;
        let handle = {
            let runtime = self.runtime.read().await;
            runtime.read_handle()
        };
        let status = handle
            .pending_execution_status(&scope, &execution)
            .await
            .map_err(core_error)?;
        Ok(pending_status_message(&status, &scope.organization))
    }

    pub(super) async fn dispatch_hold_pending_gate(
        &self,
        context: ControlRequestContext,
        request: pb::HoldPendingGateRequest,
    ) -> Result<pb::PendingGateReceipt, ControlError> {
        let scope = control_scope(request.scope)?;
        self.authorize_control_scope(
            &context,
            &scope,
            AuthorizationPermission::WorkflowControl,
            "hold_pending_gate",
        )
        .await?;
        let execution = execution_ref(request.execution)?;
        let view = self.view(&execution).await?;
        ensure_scope(&view, &scope)?;
        let receipt = self
            .runtime
            .read()
            .await
            .hold_pending_gate(
                &scope,
                &execution,
                request.gate_id,
                request.reason,
                request.expected_revision,
                request.idempotency_key,
            )
            .await
            .map_err(core_error)?;
        Ok(pending_gate_receipt_message(&receipt, &scope.organization))
    }

    pub(super) async fn dispatch_host_status(
        &self,
        context: ControlRequestContext,
        scope: ControlScope,
    ) -> Result<pb::GetHostStatusResponse, ControlError> {
        self.authorize_control_scope(
            &context,
            &scope,
            AuthorizationPermission::HostStatusRead,
            "host_status",
        )
        .await?;
        let read_handle = { self.runtime.read().await.read_handle() };
        let status = read_handle
            .host_status()
            .await
            .map_err(|error| match error {
                HostStatusError::DeadlineExceeded => ControlError::new(
                    ControlErrorCode::DeadlineExceeded,
                    "host status snapshot exceeded its deadline",
                ),
                HostStatusError::RegistryUnavailable => ControlError::new(
                    ControlErrorCode::Unavailable,
                    "workflow registry snapshot is unavailable",
                ),
                HostStatusError::UsageUnavailable => ControlError::new(
                    ControlErrorCode::Unavailable,
                    "active execution usage snapshot is unavailable",
                ),
                HostStatusError::WorkersUnavailable => ControlError::new(
                    ControlErrorCode::Unavailable,
                    "worker placement snapshot is unavailable",
                ),
            })?;
        let schedules = self.host_schedule_status(&scope).await?;
        let cluster = read_handle.cluster_membership_status().await;
        let (credit_stalled_streams, credit_stalls_observation) = match &self.worker_broker {
            Some(broker) => (
                broker.credit_stalled_streams().await,
                StatusObservation::live(),
            ),
            None => (0, StatusObservation::process_local()),
        };
        let last_drain = if let Some(store) = &self.admin_store {
            match TimeTimeout(HOST_STATUS_DEADLINE, store.load_last_drain_outcome()).await {
                Ok(Ok(outcome)) => outcome,
                Ok(Err(_)) | Err(_) => {
                    tracing::warn!(
                        event = "host_last_drain_load_failed",
                        code = "STORE_UNAVAILABLE",
                        "last Host drain outcome is unavailable"
                    );
                    None
                }
            }
        } else {
            None
        };
        let mut response = host_status_response(
            status,
            schedules,
            cluster,
            credit_stalled_streams,
            &credit_stalls_observation,
            last_drain,
        );
        response.retained_payloads = read_handle
            .execution_store()
            .and_then(|store| store.retained_payload_usage())
            .map(|usage| pb::HostRetainedPayloadStatus {
                current_bytes: usage.current_bytes,
                limit_bytes: usage.limit_bytes,
            });
        response.audit_mode = {
            let runtime = self.runtime.read().await;
            match runtime
                .host()
                .ports()
                .connector::<ExecutionAuditConnectorKey>()
            {
                Ok(audit) if audit.begin_enabled() => "required",
                Ok(_) => "completion_only",
                Err(_) => "none",
            }
        }
        .into();
        response.profile =
            self.host_profile
                .as_ref()
                .map(|(id, version)| pb::HostProfileIdentity {
                    id: id.clone(),
                    version: *version,
                });
        response.profile_observation = Some(status_observation_message(
            &StatusObservation::process_local(),
        ));
        response.generated_at = Utc::now().to_rfc3339();
        Ok(response)
    }

    pub(super) async fn dispatch_info(
        &self,
        context: ControlRequestContext,
        scope: ControlScope,
    ) -> Result<pb::ControlInfoResponse, ControlError> {
        self.authorize_control_scope(
            &context,
            &scope,
            AuthorizationPermission::HostStatusRead,
            "info",
        )
        .await?;
        let (readiness_handle, runtime_requests_worker_activations, migration_apply_available) = {
            let runtime = self.runtime.read().await;
            let handle = runtime.read_handle();
            let migration_apply_available = handle
                .execution_store()
                .is_some_and(|store| store.capabilities().migration_apply);
            (
                handle,
                runtime
                    .host()
                    .ports()
                    .available_extensions
                    .contains("worker_activation"),
                migration_apply_available,
            )
        };
        let readiness = readiness_handle.readiness().await;
        let durable_activation_required = readiness.mode == HostMode::Production
            && (runtime_requests_worker_activations || self.worker_broker.is_some());
        let durable_activation_configured = self
            .worker_broker
            .as_ref()
            .is_some_and(|broker| broker.has_durable_authority());
        let mut descriptor = host_descriptor(
            &readiness,
            durable_activation_required,
            durable_activation_configured,
            migration_apply_available,
        );
        descriptor.profile =
            self.host_profile
                .as_ref()
                .map(|(id, version)| pb::HostProfileIdentity {
                    id: id.clone(),
                    version: *version,
                });
        let pending_cleanup = self.failed_ephemeral_purges.lock().await.len();
        if pending_cleanup > 0 {
            descriptor.ready = false;
            descriptor.diagnostics.push(format!(
                "stateless_execution_cleanup_pending:{pending_cleanup}"
            ));
        }
        Ok(pb::ControlInfoResponse {
            protocol: CONTROL_PROTOCOL.into(),
            version: CONTROL_VERSION.into(),
            status: if descriptor.ready {
                "healthy"
            } else {
                "not_ready"
            }
            .into(),
            capabilities: vec![
                "executions".into(),
                "registration".into(),
                "validation".into(),
                "controls".into(),
                "replay".into(),
                "restart_as_new".into(),
                "preview_reset".into(),
                "reset_to_point".into(),
                "pending_gates".into(),
                "deterministic-feature-decisions-v1".into(),
            ],
            required_actions: vec![
                "pause".into(),
                "resume".into(),
                "cancel".into(),
                "terminate".into(),
                "restart_as_new".into(),
                "preview_reset".into(),
                "reset_to_point".into(),
                "hold_pending_gate".into(),
                "release_pending_gate".into(),
            ],
            max_page_size: self.control_page_size(),
            max_wake_payload_bytes: 1024 * 1024,
            event_retention_seconds: 0,
            plugin_packages: Vec::new(),
            descriptor: Some(descriptor),
            panic_strategy: if panic_strategy_is_unwind() {
                "unwind"
            } else {
                "abort"
            }
            .into(),
        })
    }

    pub(super) async fn dispatch_list_executions(
        &self,
        context: ControlRequestContext,
        request: pb::ListExecutionsRequest,
    ) -> Result<pb::ListExecutionsResponse, ControlError> {
        let scope = request
            .scope
            .ok_or_else(|| ControlError::invalid("scope is required"))?;
        let authorization_scope = control_scope(Some(scope.clone()))?;
        self.authorize_control_scope(
            &context,
            &authorization_scope,
            AuthorizationPermission::WorkflowRead,
            "list_executions",
        )
        .await?;
        let handle = {
            let runtime = self.runtime.read().await;
            runtime.read_handle()
        };
        let views = handle
            .list_executions(
                (!request.workflow_id.is_empty()).then_some(request.workflow_id.as_str()),
                &request.statuses,
                request.page_size.clamp(1, self.control_page_size()) as usize,
            )
            .await
            .map_err(core_error)?;
        let mut executions = Vec::new();
        for view in views {
            if view.metadata.scope.organization_id != scope.organization {
                continue;
            }
            if !scope.project.is_empty() && view.metadata.namespace != scope.project {
                continue;
            }
            if !scope.environment.is_empty() && view.metadata.environment != scope.environment {
                continue;
            }
            if !request.workflow_id.is_empty() && view.metadata.workflow_id != request.workflow_id {
                continue;
            }
            if !request.statuses.is_empty()
                && !request
                    .statuses
                    .iter()
                    .any(|status| status == view.status.as_str())
            {
                continue;
            }
            executions.push(summary(&view));
        }
        Ok(pb::ListExecutionsResponse {
            executions,
            next_page_token: String::new(),
            read_at: Utc::now().to_rfc3339(),
        })
    }

    pub(super) async fn dispatch_list_timeline(
        &self,
        context: ControlRequestContext,
        request: pb::ListTimelineRequest,
    ) -> Result<pb::ListTimelineResponse, ControlError> {
        let execution = execution_ref(request.execution)?;
        let scope = control_scope(request.scope)?;
        self.authorize_control_scope(
            &context,
            &scope,
            AuthorizationPermission::WorkflowRead,
            "list_timeline",
        )
        .await?;
        let view = self.view(&execution).await?;
        ensure_scope(&view, &scope)?;
        let requested_page_size = if request.page_size == 0 {
            DEFAULT_TIMELINE_PAGE_SIZE
        } else {
            request.page_size as usize
        };
        let page_size_limit =
            (self.control_page_size().max(1) as usize).min(MAX_REPLAY_PAGE_SIZE - 1);
        let page_size = requested_page_size.clamp(1, page_size_limit);
        let node_ids = request.node_ids;
        let event_kinds = request.event_kinds;
        let mut scan_after = decode_timeline_cursor(
            &request.page_token,
            &scope,
            &execution,
            &node_ids,
            &event_kinds,
        )?;
        let mut entries = Vec::with_capacity(page_size);
        let mut available_from = None;
        let mut scanned = 0usize;
        let mut exhausted = false;
        let mut next_after = None;
        while scanned < MAX_REPLAY_PAGE_SIZE {
            let limit = MAX_REPLAY_PAGE_SIZE - scanned;
            let page = self
                .runtime
                .read()
                .await
                .replay_execution_page(&scope, &execution, scan_after, limit)
                .await
                .map_err(runtime_core_error)?;
            available_from = available_from.or(page.available_from);
            if page.events.is_empty() {
                exhausted = true;
                break;
            }
            let page_len = page.events.len();
            for event in page.events {
                scan_after = Some(event.sequence);
                scanned += 1;
                let Some(entry) = event.after.timeline.last() else {
                    continue;
                };
                let node_matches =
                    node_ids.is_empty() || node_ids.iter().any(|id| id == &entry.node_id);
                let kind_matches = event_kinds.is_empty()
                    || event_kinds
                        .iter()
                        .any(|kind| kind == &entry.kind.to_string());
                if node_matches && kind_matches {
                    entries.push(timeline_entry(event.sequence, entry));
                    if entries.len() > page_size {
                        next_after = entries.get(page_size - 1).map(|entry| entry.sequence);
                        break;
                    }
                }
            }
            if next_after.is_some() {
                break;
            }
            if page_len < limit {
                exhausted = true;
                break;
            }
        }
        if next_after.is_none() && !exhausted && scanned == MAX_REPLAY_PAGE_SIZE {
            let probe = self
                .runtime
                .read()
                .await
                .replay_execution_page(&scope, &execution, scan_after, 1)
                .await
                .map_err(core_error)?;
            if !probe.events.is_empty() {
                next_after = if entries.len() == page_size {
                    entries.last().map(|entry| entry.sequence)
                } else {
                    scan_after
                };
            }
        }
        entries.truncate(page_size);
        let next_page_token = next_after
            .map(|after| encode_timeline_cursor(after, &scope, &execution, &node_ids, &event_kinds))
            .transpose()?;
        Ok(pb::ListTimelineResponse {
            entries,
            next_page_token: next_page_token.unwrap_or_default(),
            available_from: available_from.unwrap_or_default(),
        })
    }

    pub(super) async fn dispatch_query_archive(
        &self,
        context: ControlRequestContext,
        request: pb::QueryArchiveRequest,
    ) -> Result<pb::QueryArchiveResponse, ControlError> {
        let identity = self.verify_control_identity(&context).await?;
        let scope = archive_scope(request.scope.clone())?;
        self.authorize_verified_control_scope(
            &identity,
            &scope,
            AuthorizationPermission::WorkflowRead,
            "query_archive",
        )
        .await?;
        self.archive_control
            .as_ref()
            .ok_or_else(|| {
                ControlError::with_stable_error_code(
                    ControlErrorCode::Unavailable,
                    ErrorCode::ArchiveUnavailable,
                    "archive provider is unavailable",
                )
            })?
            .query_archive(identity, request)
            .await
    }

    pub(super) async fn dispatch_query_execution(
        &self,
        context: ControlRequestContext,
        request: pb::QueryExecutionRequest,
    ) -> Result<pb::QueryResponse, ControlError> {
        self.handle_query_execution(context, request).await
    }

    pub(super) async fn dispatch_query_executions(
        &self,
        context: ControlRequestContext,
        request: pb::QueryExecutionsRequest,
    ) -> Result<pb::QueryExecutionsResponse, ControlError> {
        let config = self.visibility_config()?;
        let (scope, mut query) = visibility::query_parts(&request)?;
        let product_scope =
            ProductScope::new(&scope.organization, &scope.namespace, &scope.environment)
                .map_err(core_error)?;
        let identity = self
            .authorize_visibility(&context, &product_scope, "query")
            .await?;
        if query.page_size > config.query_max_page_size {
            if request.page_size == 0 {
                query.page_size = config.query_max_page_size;
            } else {
                return Err(visibility::query_error(VisibilityQueryError::RateLimited));
            }
        }
        query
            .filter
            .validate_with_max_terms(config.query_max_terms)
            .map_err(|_| visibility::query_error(VisibilityQueryError::RateLimited))?;
        if !self
            .visibility_rate_limiter
            .acquire(&identity, config.query_rate_per_minute)
            .await
        {
            return Err(visibility::query_error(VisibilityQueryError::RateLimited));
        }
        let provider = self
            .visibility_query
            .as_ref()
            .ok_or_else(|| visibility::query_error(VisibilityQueryError::Unavailable))?;
        let page = provider
            .query(&product_scope, query)
            .await
            .map_err(visibility::query_error)?;
        Ok(visibility::query_response(page))
    }

    pub(super) async fn dispatch_release_pending_gate(
        &self,
        context: ControlRequestContext,
        request: pb::ReleasePendingGateRequest,
    ) -> Result<pb::PendingGateReceipt, ControlError> {
        let scope = control_scope(request.scope)?;
        self.authorize_control_scope(
            &context,
            &scope,
            AuthorizationPermission::WorkflowControl,
            "release_pending_gate",
        )
        .await?;
        let execution = execution_ref(request.execution)?;
        let view = self.view(&execution).await?;
        ensure_scope(&view, &scope)?;
        let receipt = self
            .runtime
            .read()
            .await
            .release_pending_gate(
                &scope,
                &execution,
                request.gate_id,
                request.expected_revision,
                request.idempotency_key,
            )
            .await
            .map_err(core_error)?;
        Ok(pending_gate_receipt_message(&receipt, &scope.organization))
    }

    pub(super) async fn dispatch_restore_archive(
        &self,
        context: ControlRequestContext,
        request: pb::RestoreArchiveRequest,
    ) -> Result<pb::RestoreArchiveResponse, ControlError> {
        let identity = self.verify_control_identity(&context).await?;
        let scope = archive_scope(request.scope.clone())?;
        self.authorize_verified_control_scope(
            &identity,
            &scope,
            AuthorizationPermission::WorkflowControl,
            "restore_archive",
        )
        .await?;
        self.archive_control
            .as_ref()
            .ok_or_else(|| {
                ControlError::with_stable_error_code(
                    ControlErrorCode::Unavailable,
                    ErrorCode::ArchiveUnavailable,
                    "archive provider is unavailable",
                )
            })?
            .restore_archive(identity, request)
            .await
    }

    /// The archive service authorizes each operation, because their permissions differ.
    pub(super) async fn dispatch_invoke_archive(
        &self,
        context: ControlRequestContext,
        request: pb::ArchiveOperationRequest,
    ) -> Result<pb::ArchiveOperationResponse, ControlError> {
        let identity = self.verify_control_identity(&context).await?;
        self.archive_control
            .as_ref()
            .ok_or_else(|| {
                ControlError::with_stable_error_code(
                    ControlErrorCode::Unavailable,
                    ErrorCode::ArchiveUnavailable,
                    "archive provider is unavailable",
                )
            })?
            .invoke_archive(identity, request)
            .await
    }

    pub(super) async fn dispatch_watch_execution(
        &self,
        context: ControlRequestContext,
        request: pb::WatchExecutionRequest,
    ) -> Result<ControlEventStream, ControlError> {
        let execution = execution_ref(request.execution)?;
        let scope = request
            .scope
            .clone()
            .ok_or_else(|| ControlError::invalid("scope is required"))?;
        let scope = ControlScope {
            organization: scope.organization,
            namespace: scope.project,
            environment: scope.environment,
        };
        self.authorize_control_scope(
            &context,
            &scope,
            AuthorizationPermission::WorkflowRead,
            "watch_execution",
        )
        .await?;
        let view = self.view(&execution).await?;
        ensure_scope(&view, &scope)?;
        let state = EmbeddedWatchState {
            runtime: Arc::clone(&self.runtime),
            execution,
            scope,
            cursor: request.after_cursor,
            initial_snapshot: Some(detail(&view)),
            pending: VecDeque::new(),
            complete: false,
            poll_interval: Duration::from_millis(self.sessions.watch_poll_interval_ms),
        };
        Ok(Box::pin(stream::unfold(state, |mut state| async move {
            state.next_event().await.map(|event| (event, state))
        })))
    }
}

#[cfg(test)]
mod runtime_read_lock_tests {
    use super::*;
    use crate::contracts::ports::ExecutionEvent;
    use crate::core_runtime::internal::EngineRuntimeConfig;
    use crate::core_runtime::local::volatile::VolatileExecutionStore;
    use crate::domain::context::ExecutionRef;
    use crate::domain::state::{
        ExecutionView, FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot, TimelineEntry,
    };
    use crate::domain::workflow::EventKind;
    use crate::engine_core::host::{FlektorRuntime, HostBuilder, PersistenceBundle};
    use crate::protocol_impl::embedded_host::RuntimeReadGate;
    use chrono::{DateTime, Utc};
    use serde_json::{Value, json};
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::sync::oneshot;
    use tokio::task::JoinHandle;
    use tokio::time::timeout as TimeTimeout;

    const CONTROL_TOKEN: &str = "runtime-read-token-000000000000000000000000000000000000000000000";

    fn configured_runtime(workflow_compiler_capacity: usize) -> FlektorRuntime {
        let host = HostBuilder::in_memory().build().expect("in-memory Host");
        let config = EngineRuntimeConfig {
            workflow_compiler_capacity,
            ..EngineRuntimeConfig::default()
        };
        FlektorRuntime::from_host_with_runtime_config(host, config).expect("configured runtime")
    }

    fn test_host(runtime: FlektorRuntime, gate: Arc<RuntimeReadGate>) -> Arc<EmbeddedControlHost> {
        let mut host = EmbeddedControlHost::from_runtime(CONTROL_TOKEN.into(), runtime)
            .expect("embedded control Host");
        host.grant_test_organization(CONTROL_TOKEN, "test-org");
        Arc::get_mut(&mut host)
            .expect("Host has one strong reference")
            .runtime_read_gate = Some(gate);
        host
    }

    fn request_context() -> ControlRequestContext {
        ControlRequestContext {
            authorization: Some(format!("Bearer {CONTROL_TOKEN}")),
        }
    }

    fn control_scope() -> ControlScope {
        ControlScope {
            organization: "test-org".into(),
            namespace: "orders".into(),
            environment: "production".into(),
        }
    }

    fn assert_status_observation(observation: Option<&pb::HostStatusObservation>) {
        let observation = observation.expect("status observation");
        assert!(DateTime::parse_from_rfc3339(&observation.observed_at).is_ok());
        assert!(matches!(
            observation.source.as_str(),
            "live" | "process_local"
        ));
        assert!(observation.max_age_ms.is_none());
    }

    async fn start_runtime_writer(
        host: &Arc<EmbeddedControlHost>,
        replacement: FlektorRuntime,
    ) -> JoinHandle<()> {
        let (attempted_tx, attempted_rx) = oneshot::channel();
        let writer_host = Arc::clone(host);
        let writer = tokio::spawn(async move {
            attempted_tx
                .send(())
                .expect("test waits for writer attempt");
            *writer_host.runtime.write().await = replacement;
        });
        attempted_rx.await.expect("writer reached the lock");
        writer
    }

    fn execution_view(execution: &ExecutionRef) -> ExecutionView {
        let snapshot = serde_json::to_value(FeatureDecisionSnapshot::empty())
            .expect("feature decision snapshot");
        serde_json::from_value(json!({
            "schema_version": 1,
            "execution": {
                "executionId": execution.execution_id,
                "runId": execution.run_id
            },
            "definition": {
                "api_version": "1.0.0",
                "workflow": {
                    "id": "replay-test",
                    "entry": ["selected"],
                    "event_schema": {"type": "object"}
                },
                "nodes": []
            },
            "event": {},
            "context": {},
            "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
            "feature_decision_snapshot": snapshot,
            "metadata": {
                "namespace": "orders",
                "environment": "production",
                "scope": {
                    "organizationId": "test-org",
                    "projectId": "orders",
                    "environment": "production"
                },
                "now": "2026-11-13T00:00:00Z",
                "featureDecisionCatalogDigest": FEATURE_DECISION_CATALOG_DIGEST,
                "featureDecisionSnapshot": snapshot
            },
            "state": {},
            "status": "running",
            "revision": 1,
            "pending_invocations": {},
            "timeline": [],
            "nodes": {}
        }))
        .expect("execution view")
    }

    fn execution_event(execution: &ExecutionRef, view: &ExecutionView) -> ExecutionEvent {
        let mut after = view.clone();
        after.timeline = Arc::new(
            vec![TimelineEntry {
                kind: EventKind::NodeStarted,
                node_id: "selected".into(),
                ..TimelineEntry::default()
            }]
            .into(),
        );
        ExecutionEvent {
            event_schema_version: 1,
            sequence: 9,
            transition_id: "runtime-read-replay-event".into(),
            execution: execution.clone(),
            generation: 0,
            revision: 2,
            kind: "node_started".into(),
            at: Utc::now(),
            before: None,
            after: Arc::new(after),
            cause: None,
            error: None,
            migration: None,
        }
    }

    fn replay_runtime(execution: &ExecutionRef) -> FlektorRuntime {
        let store = VolatileExecutionStore::new(None);
        let view = execution_view(execution);
        store
            .restore_view(view.clone())
            .expect("restore execution view");
        store
            .restore_events_for_testing(execution.clone(), vec![execution_event(execution, &view)])
            .expect("restore replay event");
        let host = HostBuilder::in_memory()
            .persistence(PersistenceBundle::new(store))
            .build()
            .expect("replay Host");
        FlektorRuntime::from_host(host).expect("replay runtime")
    }

    fn event_sequences(json_bytes: &[u8]) -> Vec<u64> {
        let replay: Value = serde_json::from_slice(json_bytes).expect("replay JSON");
        let events = replay["events"].as_array().expect("replay events");
        events
            .iter()
            .map(|event| event["sequence"].as_u64().expect("event sequence"))
            .collect()
    }

    #[tokio::test]
    async fn effective_config_read_releases_runtime_writer_and_keeps_its_selected_snapshot() {
        let selected = configured_runtime(5);
        let expected = selected
            .runtime_config()
            .effective_config()
            .await
            .fingerprint;
        let replacement = configured_runtime(17);
        let replacement_fingerprint = replacement
            .runtime_config()
            .effective_config()
            .await
            .fingerprint;
        assert_ne!(expected, replacement_fingerprint);
        let gate = Arc::new(RuntimeReadGate::new());
        let host = test_host(selected, Arc::clone(&gate));
        let operation_host = Arc::clone(&host);
        let operation = tokio::spawn(async move {
            operation_host
                .dispatch_effective_config(request_context(), control_scope())
                .await
                .expect("effective config response")
        });
        gate.wait_until_paused().await;

        let mut writer = start_runtime_writer(&host, replacement).await;
        TimeTimeout(Duration::from_secs(1), &mut writer)
            .await
            .expect("runtime writer progresses while config read is paused")
            .expect("runtime writer task");

        gate.resume();
        let response = operation.await.expect("effective config task");

        assert_eq!(response.fingerprint, expected);
        assert!(!response.generated_at.is_empty());
        assert!(response.observation.is_some());
        assert!(
            response
                .entries
                .iter()
                .all(|entry| entry.observation.is_some())
        );
    }

    #[tokio::test]
    async fn host_status_sections_report_observation_metadata() {
        let host = test_host(
            FlektorRuntime::in_memory().expect("runtime"),
            Arc::new(RuntimeReadGate::new()),
        );
        let response = host
            .dispatch_host_status(request_context(), control_scope())
            .await
            .expect("Host status response");

        assert!(!response.generated_at.is_empty());
        assert_status_observation(response.lifecycle_observation.as_ref());
        assert_status_observation(response.admission_observation.as_ref());
        assert_status_observation(response.packages_observation.as_ref());
        assert_status_observation(response.plugin_packages_observation.as_ref());
        assert_status_observation(response.process_scoped_keys_observation.as_ref());
        assert_status_observation(response.profile_observation.as_ref());
        assert_status_observation(
            response
                .config
                .as_ref()
                .expect("config section")
                .observation
                .as_ref(),
        );
        let registry = response.registry.as_ref().expect("registry section");
        assert_status_observation(registry.observation.as_ref());
        assert_status_observation(registry.workflow_tags_observation.as_ref());
        assert_status_observation(registry.usage_observation.as_ref());
        let worker = response.worker.as_ref().expect("worker section");
        assert_status_observation(worker.observation.as_ref());
        assert_status_observation(worker.placement_observation.as_ref());
        assert_status_observation(worker.credit_stalls_observation.as_ref());
        assert_status_observation(
            response
                .membership
                .as_ref()
                .and_then(|membership| membership.observation.as_ref()),
        );
        assert_status_observation(
            response
                .readiness
                .as_ref()
                .and_then(|readiness| readiness.observation.as_ref()),
        );
        assert_status_observation(
            response
                .schedules
                .as_ref()
                .and_then(|schedules| schedules.observation.as_ref()),
        );
        assert_status_observation(
            response
                .cluster
                .as_ref()
                .and_then(|cluster| cluster.observation.as_ref()),
        );
    }

    #[tokio::test]
    async fn replay_export_releases_runtime_writer_and_keeps_its_selected_store() {
        let execution =
            ExecutionRef::new("runtime-read-execution", "run-0").expect("execution reference");
        let gate = Arc::new(RuntimeReadGate::new());
        let host = test_host(replay_runtime(&execution), Arc::clone(&gate));
        let operation_host = Arc::clone(&host);
        let operation_execution = execution.clone();
        let operation = tokio::spawn(async move {
            operation_host
                .dispatch_export_replay(request_context(), control_scope(), operation_execution)
                .await
                .expect("replay export response")
        });
        gate.wait_until_paused().await;

        let mut writer = start_runtime_writer(
            &host,
            FlektorRuntime::in_memory().expect("replacement runtime"),
        )
        .await;
        TimeTimeout(Duration::from_secs(1), &mut writer)
            .await
            .expect("runtime writer progresses while replay is paused")
            .expect("runtime writer task");

        gate.resume();
        let response = operation.await.expect("replay export task");

        assert_eq!(event_sequences(&response.replay_json), [9]);
    }
}
