//! Execution startup and result transfer operations.

use super::super::node_test;
use super::workflow_api::AcceptedStart;
use super::*;
use crate::domain::state::SemanticDecisionCatalog;
use crate::embedded_host::RegisteredStart;
use crate::embedded_host::start_admission::StatelessStartLease;
use crate::embedded_host::workflow_results::ResultAdmission;
use serde_json::Map;
use std::mem::take as MemTake;
use std::sync::atomic::Ordering as SyncAtomicOrdering;

impl EmbeddedControlHost {
    async fn preview_keyless_start_execution_id(
        &self,
        scope: &ControlScope,
        workflow_id: &str,
        workflow_version: &str,
        input: Value,
        start_options: StartOptions,
    ) -> Result<String, ControlError> {
        let context = Value::Object(Map::from_iter([
            ("namespace".into(), Value::String(scope.namespace.clone())),
            (
                "environment".into(),
                Value::String(scope.environment.clone()),
            ),
        ]));
        let handle = {
            let runtime = self.runtime.read().await;
            runtime.read_handle()
        };
        handle
            .preview_keyless_start_execution_id(
                workflow_id,
                workflow_version,
                input,
                context,
                start_options,
            )
            .await
            .map_err(|error| ControlError::from_core(&error, ErrorPhase::Validation))
    }

    async fn reserve_stateless_start(&self) -> Result<Option<StatelessStartLease>, ControlError> {
        if !self.in_memory {
            return Ok(None);
        }
        let config = self.runtime_config.config().await;
        let Some(limit) = config.executions.max_in_flight else {
            return Ok(None);
        };
        self.stateless_start_admission
            .reserve(limit)
            .map(Some)
            .map_err(|error| ControlError::from_core(&error, ErrorPhase::Dispatch))
    }

    async fn stateless_cleanup_pending(&self) -> bool {
        !self.pending_ephemeral_purges.lock().await.is_empty()
    }

    async fn stateless_cleanup_failed(&self) -> bool {
        !self.failed_ephemeral_purges.lock().await.is_empty()
    }

    async fn stateless_cleanup_blocks_start(
        &self,
        execution_id: &str,
        idempotency_key: &str,
        keyless_execution_id: Option<&str>,
    ) -> bool {
        if !self.failed_ephemeral_purges.lock().await.is_empty() {
            return true;
        }
        let pending = self.pending_ephemeral_purges.lock().await;
        if pending.is_empty() {
            return false;
        }
        // Keyless starts use the runtime's shared derivation before admission so only an
        // identical start is held while its prior execution is being purged.
        if execution_id.is_empty() && idempotency_key.is_empty() {
            return keyless_execution_id.is_none_or(|execution_id| {
                pending
                    .iter()
                    .any(|(_, _, _, pending_id, _)| pending_id == execution_id)
            });
        }
        if pending
            .iter()
            .any(|(_, _, _, pending_id, _)| pending_id == execution_id)
        {
            return true;
        }
        if idempotency_key.is_empty() {
            return false;
        }
        // The runtime derives the execution id from the idempotency key, so only a start that
        // reuses the key of a purging execution can target it. Keys are compared across scopes.
        let keys = self.ephemeral_idempotency_keys.lock().await;
        pending
            .iter()
            .any(|key| keys.get(key).is_some_and(|held| held == idempotency_key))
    }

    pub(super) async fn dispatch_start_execution(
        &self,
        context: ControlRequestContext,
        request: pb::StartExecutionRequest,
    ) -> Result<pb::StartExecutionResponse, ControlError> {
        Box::pin(self.accept_start_execution(context, request, None))
            .await
            .map(|accepted| accepted.response)
    }

    /// Starts an execution. With an `admission`, this Host also tracks the result of the execution
    /// that it creates for the public workflow API.
    pub(super) async fn accept_start_execution(
        &self,
        context: ControlRequestContext,
        mut request: pb::StartExecutionRequest,
        admission: Option<ResultAdmission>,
    ) -> Result<AcceptedStart, ControlError> {
        let identity = self.verify_control_identity(&context).await?;
        let scope = control_scope(request.scope.clone())?;
        self.authorize_verified_control_scope(
            &identity,
            &scope,
            AuthorizationPermission::WorkflowStart,
            "start_execution",
        )
        .await?;
        if self.shutting_down.load(SyncAtomicOrdering::Acquire) {
            return Err(ControlError::new(
                ControlErrorCode::Unavailable,
                "embedded host is shutting down",
            ));
        }
        let cleanup_execution_id = request.execution_id.clone();
        let cleanup_idempotency_key = request.idempotency_key.clone();
        let collect_result = request.collect_result;
        let input: Value = serde_json::from_slice(&request.input_json).map_err(|_error| {
            ControlError::invalid(format!(
                "input_json is invalid: {error}",
                error = "<redacted>"
            ))
        })?;
        let feature_decision_snapshot: FeatureDecisionSnapshot = if request
            .feature_decision_snapshot_json
            .is_empty()
        {
            FeatureDecisionSnapshot::empty()
        } else {
            serde_json::from_slice(&request.feature_decision_snapshot_json).map_err(|_error| {
                ControlError::invalid(format!(
                    "feature_decision_snapshot_json is invalid: {error}",
                    error = "<redacted>"
                ))
            })?
        };
        let feature_decision_catalog_digest = FeatureDecisionCatalogDigest::parse(MemTake(
            &mut request.feature_decision_catalog_digest,
        ))
        .map_err(|error| ControlError::invalid(error.to_string()))?;
        SemanticDecisionCatalog::empty()
            .validate_negotiated(&feature_decision_catalog_digest, &feature_decision_snapshot)
            .map_err(|error| ControlError::invalid(error.to_string()))?;
        let registered_result_execution = if request.workflow_json.is_empty() && collect_result {
            if request.execution_id.trim().is_empty() {
                return Err(ControlError::invalid(
                    "execution_id is required when collect_result is enabled",
                ));
            }
            let run_id = if request.run_id.is_empty() {
                "run-0"
            } else {
                request.run_id.as_str()
            };
            let execution =
                CoreExecutionRef::new(request.execution_id.clone(), run_id).map_err(core_error)?;
            self.result_reservations
                .wait_registered(
                    &result_session_key(&scope, &execution),
                    RESULT_SUBSCRIPTION_WAIT,
                )
                .await?;
            Some(execution)
        } else {
            None
        };
        let (workflow_id, workflow_version) =
            self.resolve_start_workflow(&scope, &mut request).await?;
        let mut start_options = StartOptions {
            include_node_outputs: request.include_node_outputs,
            timeout_ms: request.timeout_ms,
            feature_decision_catalog_digest,
            feature_decision_snapshot,
            ..StartOptions::default()
        };
        if self.disable_failed_attempt_input_capture {
            start_options.metadata.capture_failed_attempt_inputs = Some(false);
        }
        let requested_execution = if let Some(execution) = registered_result_execution {
            Some(execution)
        } else if collect_result {
            if request.execution_id.trim().is_empty() {
                return Err(ControlError::invalid(
                    "execution_id is required when collect_result is enabled",
                ));
            }
            let run_id = if request.run_id.is_empty() {
                "run-0"
            } else {
                request.run_id.as_str()
            };
            let execution =
                CoreExecutionRef::new(request.execution_id.clone(), run_id).map_err(core_error)?;
            self.result_reservations
                .wait_registered(
                    &result_session_key(&scope, &execution),
                    RESULT_SUBSCRIPTION_WAIT,
                )
                .await?;
            Some(execution)
        } else if !request.execution_id.is_empty() {
            let run_id = if request.run_id.is_empty() {
                "run-0"
            } else {
                request.run_id.as_str()
            };
            Some(CoreExecutionRef::new(request.execution_id.clone(), run_id).map_err(core_error)?)
        } else {
            None
        };
        let requested_result_key = requested_execution
            .as_ref()
            .map(|execution| result_session_key(&scope, execution));
        start_options.execution = requested_execution;
        if !request.idempotency_key.is_empty() {
            start_options.idempotency = Idempotency::Key(
                IdempotencyKey::new(request.idempotency_key.clone()).map_err(core_error)?,
            );
        }
        if let Some(profile) = request.profile {
            let selector = if profile.version == 0 {
                ProfileSelector::new(profile.profile_id)
            } else {
                ProfileSelector::pinned(profile.profile_id, profile.version)
            };
            let selector = if profile.namespace.is_empty() {
                selector
            } else {
                selector.with_namespace(profile.namespace)
            };
            start_options.profile = Some(selector);
        }
        start_options.metadata.workflow_id = workflow_id.clone();
        start_options.metadata.version = workflow_version.clone();
        start_options.metadata.scope =
            ProductScope::new(&scope.organization, &scope.namespace, &scope.environment)
                .map_err(core_error)?;
        start_options.metadata.namespace = scope.namespace.clone();
        start_options.metadata.environment = scope.environment.clone();
        let keyless_start = request.execution_id.is_empty() && request.idempotency_key.is_empty();
        let mut keyless_execution_id = None;
        if self.in_memory
            && keyless_start
            && !self.stateless_cleanup_failed().await
            && self.stateless_cleanup_pending().await
        {
            keyless_execution_id = Some(
                self.preview_keyless_start_execution_id(
                    &scope,
                    &workflow_id,
                    &workflow_version,
                    input.clone(),
                    start_options.clone(),
                )
                .await?,
            );
        }
        if self.in_memory
            && self
                .stateless_cleanup_blocks_start(
                    &cleanup_execution_id,
                    &cleanup_idempotency_key,
                    keyless_execution_id.as_deref(),
                )
                .await
        {
            if keyless_start
                && keyless_execution_id.is_none()
                && !self.stateless_cleanup_failed().await
            {
                keyless_execution_id = Some(
                    self.preview_keyless_start_execution_id(
                        &scope,
                        &workflow_id,
                        &workflow_version,
                        input.clone(),
                        start_options.clone(),
                    )
                    .await?,
                );
            }
            if self
                .stateless_cleanup_blocks_start(
                    &cleanup_execution_id,
                    &cleanup_idempotency_key,
                    keyless_execution_id.as_deref(),
                )
                .await
            {
                return Err(ControlError::new(
                    ControlErrorCode::Unavailable,
                    "stateless execution cleanup is pending; new starts are temporarily unavailable",
                ));
            }
        }
        let admission_lease = self.reserve_stateless_start().await?;
        let RegisteredStart { execution, created } = match self
            .start_registered(
                &scope,
                &workflow_id,
                &workflow_version,
                input,
                start_options,
            )
            .await
        {
            Ok(start) => start,
            Err(error) => {
                self.fail_requested_start_result(
                    &scope,
                    request.collect_result,
                    &request.execution_id,
                    &request.run_id,
                );
                return Err(error);
            }
        };
        let actual_key = result_session_key(&scope, &execution);
        let activated = self.result_reservations.activate(
            requested_result_key.as_ref().unwrap_or(&actual_key),
            &actual_key,
        );
        let tracked = self.track_workflow_result(admission, created, &actual_key);
        if self.in_memory || collect_result || activated || tracked {
            self.spawn_terminal_result_monitor(
                scope,
                execution.clone(),
                false,
                &request.idempotency_key,
                admission_lease,
            )
            .await?;
        }
        Ok(AcceptedStart {
            response: pb::StartExecutionResponse {
                execution: Some(core_ref(&execution)),
                status: "submitted".into(),
                submitted_at: Utc::now().to_rfc3339(),
            },
            created,
        })
    }

    async fn resolve_start_workflow(
        &self,
        scope: &ControlScope,
        request: &mut pb::StartExecutionRequest,
    ) -> Result<(String, String), ControlError> {
        if !request.workflow_json.is_empty() {
            let authoring: AuthoringWorkflow = serde_json::from_slice(&request.workflow_json)
                .map_err(|_error| {
                    ControlError::invalid(format!(
                        "workflow_json is invalid: {error}",
                        error = "<redacted>"
                    ))
                })?;
            let workflow_id = authoring.workflow.id.clone();
            let version = if request.registered_workflow_version.is_empty() {
                "1.0.0".to_string()
            } else {
                request.registered_workflow_version.clone()
            };
            let digest = canonical_document_digest(&authoring)?;
            let registration = self
                .register_graph(
                    scope,
                    GraphRegistrationMetadata {
                        workflow_id: workflow_id.clone(),
                        version: version.clone(),
                        digest,
                        event_catalog_digest: String::new(),
                        migration_map: None,
                    },
                    authoring,
                    None,
                )
                .await?;
            Ok((workflow_id, registration.workflow_version))
        } else if !request.registered_workflow_version_tag.trim().is_empty() {
            let workflow_id = MemTake(&mut request.registered_workflow_id);
            let product_scope =
                ProductScope::new(&scope.organization, &scope.namespace, &scope.environment)
                    .map_err(core_error)?;
            let handle = {
                let runtime = self.runtime.read().await;
                runtime.read_handle()
            };
            let registration = match handle
                .lookup_workflow_selector(
                    &product_scope,
                    &workflow_id,
                    VersionSelector::Tag(MemTake(&mut request.registered_workflow_version_tag)),
                )
                .await
                .map_err(registry_error)
                .and_then(|registration| {
                    registration.ok_or_else(|| {
                        ControlError::new(
                            ControlErrorCode::NotFound,
                            format!("workflow {workflow_id} tag is not registered in scope"),
                        )
                    })
                }) {
                Ok(registration) => registration,
                Err(error) => {
                    self.fail_requested_start_result(
                        scope,
                        request.collect_result,
                        &request.execution_id,
                        &request.run_id,
                    );
                    return Err(error);
                }
            };
            Ok((workflow_id, registration.version.to_string()))
        } else {
            if request.registered_workflow_id.trim().is_empty() {
                return Err(ControlError::invalid("registered workflow id is required"));
            }
            let selector = if request.registered_workflow_version.trim().is_empty() {
                VersionSelector::Latest
            } else {
                VersionSelector::Version(
                    match request.registered_workflow_version.parse::<Version>() {
                        Ok(version) => version,
                        Err(_) => {
                            self.fail_requested_start_result(
                                scope,
                                request.collect_result,
                                &request.execution_id,
                                &request.run_id,
                            );
                            return Err(ControlError::invalid("workflow version is invalid"));
                        }
                    },
                )
            };
            let workflow_id = MemTake(&mut request.registered_workflow_id);
            let product_scope =
                ProductScope::new(&scope.organization, &scope.namespace, &scope.environment)
                    .map_err(core_error)?;
            let handle = {
                let runtime = self.runtime.read().await;
                runtime.read_handle()
            };
            let registration = match handle
                .lookup_workflow_selector(&product_scope, &workflow_id, selector)
                .await
                .map_err(registry_error)
                .and_then(|registration| {
                    registration.ok_or_else(|| {
                        ControlError::new(
                            ControlErrorCode::NotFound,
                            "registered workflow selector was not found",
                        )
                    })
                }) {
                Ok(registration) => registration,
                Err(error) => {
                    self.fail_requested_start_result(
                        scope,
                        request.collect_result,
                        &request.execution_id,
                        &request.run_id,
                    );
                    return Err(error);
                }
            };
            Ok((workflow_id, registration.version.to_string()))
        }
    }

    pub(super) async fn dispatch_take_execution_result(
        &self,
        context: ControlRequestContext,
        request: pb::TakeExecutionResultRequest,
    ) -> Result<pb::TakeExecutionResultResponse, ControlError> {
        let scope = control_scope(request.scope)?;
        let execution = execution_ref(request.execution)?;
        self.authorize_control_scope(
            &context,
            &scope,
            AuthorizationPermission::WorkflowRead,
            "take_execution_result",
        )
        .await?;
        let key = result_session_key(&scope, &execution);
        let node_test_session = { self.node_test_sessions.lock().await.get(&key).cloned() };
        if let Some(session) = node_test_session {
            return node_test::take_node_test_result(self, key, session).await;
        }
        let start = self.reservation_start(&scope, &execution).await?;
        let subscription = self.result_reservations.reserve(key, start)?;
        if start == ReservationStart::Running
            && self.reservation_start(&scope, &execution).await? != ReservationStart::Running
        {
            subscription.restart_window();
        }
        subscription.wait().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn start_workflow_resolution_requires_registered_workflow_id() {
        let host = EmbeddedControlHost::new("d".repeat(64)).expect("embedded Host builds");
        let scope = ControlScope {
            organization: "test-org".into(),
            namespace: "orders".into(),
            environment: "production".into(),
        };
        let mut request = pb::StartExecutionRequest::default();

        let error = host
            .resolve_start_workflow(&scope, &mut request)
            .await
            .expect_err("missing registered workflow id");

        assert_eq!(error.code, ControlErrorCode::InvalidArgument);
        assert_eq!(error.message, "registered workflow id is required");
    }

    #[tokio::test]
    async fn keyless_cleanup_gate_blocks_only_the_derived_execution_id() {
        let host = EmbeddedControlHost::new("d".repeat(64)).expect("embedded Host builds");
        let execution_id = "fanout_previous";
        host.pending_ephemeral_purges.lock().await.insert((
            "org".into(),
            "namespace".into(),
            "environment".into(),
            execution_id.into(),
            "run-0".into(),
        ));
        assert!(
            host.stateless_cleanup_blocks_start("", "", Some(execution_id))
                .await
        );
        assert!(
            !host
                .stateless_cleanup_blocks_start("", "", Some("fanout_unrelated"))
                .await
        );
        assert!(host.stateless_cleanup_blocks_start("", "", None).await);
    }
}
