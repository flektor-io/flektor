use super::*;
#[cfg(feature = "protocol")]
use super::{publish_event_request, with_method_scope};
#[cfg(feature = "runtime")]
use crate::host::internal::{IN_MEMORY_ENDPOINT, InMemoryHost};
use flektor_contracts::domain::workflow::SourceBinding;
#[cfg(feature = "protocol")]
use flektor_contracts::tls;
#[cfg(feature = "protocol")]
use flektor_host::protocol_impl::{CLIENT_CAPABILITIES, CONTRACT_DIGEST, CONTRACT_VERSION};

#[cfg(feature = "protocol")]
impl Worker {
    #[cfg(feature = "runtime")]
    pub(super) async fn connect(
        endpoint: impl Into<String>,
        token: Option<String>,
        timeout: Option<Duration>,
        scope: Scope,
        limits: ResponseLimits,
        close_timeout: CloseTimeout,
    ) -> Result<Self, FlektorError> {
        Self::connect_with_token_provider(
            endpoint,
            token,
            None,
            timeout,
            scope,
            limits,
            close_timeout,
        )
        .await
    }

    pub(crate) async fn connect_with_token_provider(
        endpoint: impl Into<String>,
        token: Option<String>,
        token_provider: Option<FlektorConnectionTokenProvider>,
        timeout: Option<Duration>,
        scope: Scope,
        limits: ResponseLimits,
        close_timeout: CloseTimeout,
    ) -> Result<Self, FlektorError> {
        tls::initialize_tls_provider()
            .map_err(|_error| FlektorError::Host("Rustls ring provider is unavailable".into()))?;
        let mut builder = reqwest::Client::builder();
        if let Some(timeout) = timeout {
            builder = builder.timeout(timeout);
        }
        let state = AppState::new(
            builder
                .build()
                .map_err(FlektorTransportError::from_reqwest)?,
            reqwest::Client::builder()
                .build()
                .map_err(FlektorTransportError::from_reqwest)?,
            endpoint.into(),
            token,
            limits,
        )
        .with_close_timeout(close_timeout)
        .with_token_provider(token_provider);
        Self::handshake(state, scope).await
    }

    /// Connects to a Host composed in this process. Requests use the Host's bearer token and go
    /// to its router without a socket; the client still builds them with `reqwest`, so no request
    /// timeout applies, as with a managed session over loopback.
    #[cfg(feature = "runtime")]
    pub(super) async fn connect_in_memory(
        host: &InMemoryHost,
        scope: Scope,
        limits: ResponseLimits,
        close_timeout: CloseTimeout,
    ) -> Result<Self, FlektorError> {
        tls::initialize_tls_provider()
            .map_err(|_error| FlektorError::Host("Rustls ring provider is unavailable".into()))?;
        let client = reqwest::Client::builder()
            .build()
            .map_err(FlektorTransportError::from_reqwest)?;
        let state = AppState::new(
            client.clone(),
            client,
            IN_MEMORY_ENDPOINT.into(),
            Some(host.token().to_owned()),
            limits,
        )
        .with_close_timeout(close_timeout)
        .with_in_memory_router(host.router());
        Self::handshake(state, scope).await
    }

    async fn handshake(state: AppState, scope: Scope) -> Result<Self, FlektorError> {
        let worker = Self {
            state: Arc::new(state),
            scope,
        };
        let negotiation = worker
            .call(
                "/flektor.engine.v1.EngineService/Negotiate",
                json!({
                    "clientMinVersion": 1,
                    "clientMaxVersion": 1,
                    "capabilities": CLIENT_CAPABILITIES,
                    "handshake": true,
                    "contractDigest": CONTRACT_DIGEST,
                    "productVersion": CONTRACT_VERSION,
                    "errorContractVersion": "1.0.0",
                }),
            )
            .await;
        match negotiation {
            Ok(_) => Ok(worker),
            Err(error) => {
                let _ = worker.close().await;
                Err(error)
            }
        }
    }

    pub(crate) fn with_scope(&self, scope: Scope) -> Self {
        Self {
            state: Arc::clone(&self.state),
            scope,
        }
    }

    pub(crate) async fn register<D: WorkflowRegistrationSource>(
        &self,
        definition: D,
    ) -> Result<WorkflowRegistration, FlektorError> {
        let registration_scope = self.scope.clone();
        let registration = definition.registration_request(&registration_scope, "rust")?;
        let response = self
            .call(registration.method_path, registration.request)
            .await?;
        let digest = response
            .get("digest")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| {
                invalid_engine_response("engine omitted workflow registration digest")
            })?;
        let workflow_id = response
            .get("workflowId")
            .and_then(Value::as_str)
            .unwrap_or(&registration.workflow_id)
            .to_owned();
        let workflow_version = response
            .get("workflowVersion")
            .and_then(Value::as_str)
            .unwrap_or(&registration.workflow_version)
            .to_owned();
        let scope = response
            .get("scope")
            .and_then(|scope| serde_json::from_value::<Scope>(scope.clone()).ok())
            .unwrap_or(registration_scope);
        let reference = WorkflowRef {
            namespace: scope.project,
            workflow_id: workflow_id.clone(),
            environment: scope.environment,
            version: Some(workflow_version.clone()),
            version_tag: None,
        };
        reference.validate().map_err(|_| {
            invalid_engine_response("engine returned an invalid workflow reference")
        })?;
        Ok(WorkflowRegistration {
            workflow_id,
            workflow_version,
            reference,
            digest: digest.to_owned(),
            status: response
                .get("status")
                .and_then(Value::as_str)
                .unwrap_or("registered")
                .to_owned(),
            duplicate: response
                .get("duplicate")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            outcome: response
                .get("outcome")
                .and_then(Value::as_str)
                .unwrap_or_else(|| {
                    if response
                        .get("duplicate")
                        .and_then(Value::as_bool)
                        .unwrap_or(false)
                    {
                        "Deduplicated"
                    } else {
                        "Created"
                    }
                })
                .to_owned(),
        })
    }

    pub(super) async fn start_request(
        &self,
        mut request: StartRequest,
        workflow_ref: Option<WorkflowRef>,
        include_node_outputs: bool,
    ) -> Result<ExecutionHandle, FlektorError> {
        self.state.ensure_open()?;
        let workflow_ref = workflow_ref.as_ref();
        if let Some(workflow_ref) = workflow_ref {
            workflow_ref
                .validate()
                .map_err(|error| FlektorError::InvalidWorkflowDefinition(error.into()))?;
            if !request.workflow.is_empty() && request.workflow != workflow_ref.workflow_id {
                return Err(FlektorError::InvalidWorkflowDefinition(
                    "workflow id does not match workflow reference".into(),
                ));
            }
        }
        let workflow_id = workflow_ref.map_or(request.workflow.as_str(), |target| {
            target.workflow_id.as_str()
        });
        if workflow_id.trim().is_empty() {
            return Err(FlektorError::MissingResponse("workflow"));
        }
        let scope = workflow_ref.map_or_else(
            || request.scope.clone(),
            |target| {
                Scope::new(
                    &self.scope.organization,
                    &target.namespace,
                    &target.environment,
                )
            },
        );
        if request.request_id.trim().is_empty() {
            request.request_id = format!("flektor-rust-sdk-start-{}", Uuid::new_v4());
        }
        if request.idempotency_key.trim().is_empty() {
            request.idempotency_key = format!("flektor-rust-sdk-start-{}", Uuid::new_v4());
        }
        let request_id = request.request_id.clone();
        let idempotency_key = request.idempotency_key.clone();
        let workflow_version = workflow_ref
            .and_then(|reference| reference.version.clone())
            .unwrap_or_default();
        if request.execution_id.trim().is_empty() {
            request.execution_id = format!("flektor-{}", Uuid::new_v4());
        }
        let execution_id = request.execution_id.clone();
        let run_id = if request.run_id.trim().is_empty() {
            "run-0".to_owned()
        } else {
            request.run_id.clone()
        };
        let result_state = Arc::clone(&self.state);
        let result_scope = scope.clone();
        let result_execution_id = execution_id.clone();
        let result_run_id = run_id.clone();
        let result_task = self.state.waits.spawn(async move {
            result_state
                .call_result(&result_scope, &result_execution_id, &result_run_id)
                .await
        });
        let body = start_execution_payload(
            &request,
            workflow_ref,
            workflow_id,
            &scope,
            &execution_id,
            &run_id,
            include_node_outputs,
        )?;
        let response = self
            .call("/flektor.control.v1.ControlService/StartExecution", body)
            .await?;
        let Some(execution) = response.get("execution").and_then(Value::as_object) else {
            return Err(FlektorError::execution_id_missing());
        };
        let Some(execution_id) = execution.get("executionId").and_then(Value::as_str) else {
            return Err(FlektorError::execution_id_missing());
        };
        Ok(ExecutionHandle {
            state: Arc::clone(&self.state),
            execution_id: execution_id.to_owned(),
            run_id: execution
                .get("runId")
                .and_then(Value::as_str)
                .unwrap_or(&run_id)
                .to_owned(),
            workflow_id: workflow_id.to_owned(),
            workflow_version,
            request_id,
            idempotency_key,
            scope,
            result_task: TerminalResultTask::new(result_task),
        })
    }

    pub async fn health(&self) -> Result<Value, FlektorError> {
        self.call("/flektor.engine.v1.EngineService/Health", json!({}))
            .await
    }

    pub async fn capabilities(&self) -> Result<Value, FlektorError> {
        self.call("/flektor.engine.v1.EngineService/Capabilities", json!({}))
            .await
    }

    pub async fn negotiate(&self, required: &[String]) -> Result<Value, FlektorError> {
        let response = self
            .call(
                "/flektor.engine.v1.EngineService/Negotiate",
                json!({"requiredCapabilities": required}),
            )
            .await?;
        let capabilities = response
            .get("capabilities")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect::<Vec<_>>();
        if required
            .iter()
            .any(|item| !capabilities.contains(&item.as_str()))
        {
            return Err(FlektorError::contract_incompatible());
        }
        Ok(response)
    }

    pub async fn info(&self) -> Result<Value, FlektorError> {
        self.call(
            "/flektor.control.v1.ControlService/GetInfo",
            json!({"scope": self.scope}),
        )
        .await
    }

    pub async fn effective_config(&self) -> Result<EffectiveConfig, FlektorError> {
        from_value(
            self.call(
                "/flektor.control.v1.ControlService/GetEffectiveConfig",
                json!({"scope": self.scope}),
            )
            .await?,
        )
    }

    pub async fn host_status(&self) -> Result<HostStatus, FlektorError> {
        from_value(
            self.call(
                "/flektor.control.v1.ControlService/GetHostStatus",
                json!({"scope": self.scope}),
            )
            .await?,
        )
    }

    /// Fetches Host-local status with the configured stateless execution audit mode.
    pub async fn host_status_with_execution_audit(
        &self,
    ) -> Result<HostStatusWithExecutionAudit, FlektorError> {
        from_value(
            self.call(
                "/flektor.control.v1.ControlService/GetHostStatus",
                json!({"scope": self.scope}),
            )
            .await?,
        )
    }

    /// Fetches Host-local status and the optional aggregated cluster inventory.
    pub async fn host_status_with_cluster(&self) -> Result<HostStatusWithCluster, FlektorError> {
        from_value(
            self.call(
                "/flektor.control.v1.ControlService/GetHostStatus",
                json!({"scope": self.scope}),
            )
            .await?,
        )
    }

    /// Fetches Host-local status with runtime safety details.
    pub async fn host_status_with_runtime_safety(
        &self,
    ) -> Result<HostStatusWithRuntimeSafety, FlektorError> {
        from_value(
            self.call(
                "/flektor.control.v1.ControlService/GetHostStatus",
                json!({"scope": self.scope}),
            )
            .await?,
        )
    }

    pub async fn list_executions(&self, request: Value) -> Result<ExecutionPage, FlektorError> {
        let body = with_scope(request, &self.scope);
        from_value(
            self.call("/flektor.control.v1.ControlService/ListExecutions", body)
                .await?,
        )
    }

    pub async fn query_executions(
        &self,
        query: VisibilityQuery,
    ) -> Result<VisibilityQueryPage, FlektorError> {
        let body = with_scope(serde_json::to_value(query)?, &self.scope);
        from_value(
            self.call("/flektor.control.v1.ControlService/QueryExecutions", body)
                .await?,
        )
    }

    pub async fn count_executions(
        &self,
        filter: VisibilityFilter,
    ) -> Result<VisibilityCount, FlektorError> {
        let body = with_scope(
            serde_json::to_value(serde_json::json!({ "filter": filter }))?,
            &self.scope,
        );
        from_value(
            self.call("/flektor.control.v1.ControlService/CountExecutions", body)
                .await?,
        )
    }

    pub async fn get_execution(
        &self,
        execution: ExecutionRef,
    ) -> Result<ExecutionSnapshot, FlektorError> {
        let raw = self
            .call(
                "/flektor.control.v1.ControlService/GetExecution",
                json!({"scope": self.scope, "execution": execution}),
            )
            .await?;
        snapshot_from_value(raw, execution)
    }

    pub async fn pending_status(
        &self,
        execution: ExecutionRef,
    ) -> Result<PendingStatus, FlektorError> {
        from_value(
            self.call(
                "/flektor.control.v1.ControlService/GetPendingExecutionStatus",
                json!({"scope": self.scope, "execution": execution}),
            )
            .await?,
        )
    }

    pub async fn hold_pending_gate(
        &self,
        execution: ExecutionRef,
        gate_id: impl Into<String>,
        reason: impl Into<String>,
        expected_revision: i64,
        idempotency_key: impl Into<String>,
    ) -> Result<PendingGateReceipt, FlektorError> {
        from_value(
            self.call(
                "/flektor.control.v1.ControlService/HoldPendingGate",
                json!({
                    "scope": self.scope,
                    "execution": execution,
                    "gateId": gate_id.into(),
                    "reason": reason.into(),
                    "expectedRevision": expected_revision,
                    "idempotencyKey": idempotency_key.into(),
                }),
            )
            .await?,
        )
    }

    pub async fn release_pending_gate(
        &self,
        execution: ExecutionRef,
        gate_id: impl Into<String>,
        expected_revision: i64,
        idempotency_key: impl Into<String>,
    ) -> Result<PendingGateReceipt, FlektorError> {
        from_value(
            self.call(
                "/flektor.control.v1.ControlService/ReleasePendingGate",
                json!({
                    "scope": self.scope,
                    "execution": execution,
                    "gateId": gate_id.into(),
                    "expectedRevision": expected_revision,
                    "idempotencyKey": idempotency_key.into(),
                }),
            )
            .await?,
        )
    }

    pub async fn timeline(&self, request: Value) -> Result<TimelinePage, FlektorError> {
        let body = with_scope(request, &self.scope);
        from_value(
            self.call("/flektor.control.v1.ControlService/ListTimeline", body)
                .await?,
        )
    }

    pub async fn execution_trace(&self, execution: ExecutionRef) -> Result<Value, FlektorError> {
        let response = self
            .call(
                "/flektor.control.v1.ControlService/GetExecutionTrace",
                json!({"scope": self.scope, "execution": execution}),
            )
            .await?;
        from_value(
            response
                .get("traceJson")
                .cloned()
                .ok_or(FlektorError::MissingResponse("traceJson"))?,
        )
    }

    pub async fn set_capture(
        &self,
        execution: ExecutionRef,
        outputs_enabled: bool,
        expected_revision: i64,
        command_id: impl Into<String>,
    ) -> Result<CaptureSettings, FlektorError> {
        from_value(
            self.call(
                "/flektor.control.v1.ControlService/SetCapture",
                json!({
                    "scope": self.scope,
                    "execution": execution,
                    "outputsEnabled": outputs_enabled,
                    "expectedRevision": expected_revision,
                    "commandId": command_id.into(),
                }),
            )
            .await?,
        )
    }

    pub async fn explain_readiness(
        &self,
        execution: ExecutionRef,
        node: Option<&str>,
    ) -> Result<Value, FlektorError> {
        let response = self
            .call(
                "/flektor.control.v1.ControlService/ExplainReadiness",
                json!({
                    "scope": self.scope,
                    "execution": execution,
                    "nodeId": node.unwrap_or_default(),
                }),
            )
            .await?;
        let readiness = response
            .get("readinessJson")
            .and_then(Value::as_str)
            .ok_or(FlektorError::MissingResponse("readinessJson"))?;
        serde_json::from_str(readiness).map_err(FlektorError::from)
    }

    pub async fn control(
        &self,
        execution: ExecutionRef,
        request: ControlRequest,
    ) -> Result<ControlReceipt, FlektorError> {
        let mut body = json!({
            "scope": request.scope,
            "execution": execution,
            "commandId": request.command_id,
            "expectedRevision": request.expected_revision,
            "reason": request.reason,
            "action": request.action,
        });
        if body.get("scope").is_some_and(Value::is_null) {
            body["scope"] = serde_json::to_value(&self.scope)?;
        }
        from_value(
            self.call("/flektor.control.v1.ControlService/SubmitControl", body)
                .await?,
        )
    }

    pub async fn control_typed(
        &self,
        execution: ExecutionRef,
        action: ControlAction,
        reason: impl Into<String>,
        command_id: impl Into<String>,
        expected_revision: i64,
    ) -> Result<ControlReceipt, FlektorError> {
        from_value(
            self.call(
                "/flektor.control.v1.ControlService/SubmitControl",
                json!({
                    "scope": self.scope,
                    "execution": execution,
                    "commandId": command_id.into(),
                    "expectedRevision": expected_revision,
                    "reason": reason.into(),
                    "action": action.as_value(),
                }),
            )
            .await?,
        )
    }

    pub async fn control_receipt(
        &self,
        execution: ExecutionRef,
        command_id: impl Into<String>,
    ) -> Result<ControlReceipt, FlektorError> {
        from_value(
            self.call(
                "/flektor.control.v1.ControlService/GetControlReceipt",
                json!({"scope": self.scope, "execution": execution, "commandId": command_id.into()}),
            )
            .await?,
        )
    }

    pub async fn repin_execution(
        &self,
        execution: ExecutionRef,
        expected_revision: i64,
        command_id: String,
        reason: impl Into<String>,
    ) -> Result<ControlReceipt, FlektorError> {
        from_value(
            self.call(
                "/flektor.control.v1.ControlService/RepinExecution",
                json!({
                    "scope": self.scope,
                    "execution": execution,
                    "commandId": command_id,
                    "expectedRevision": expected_revision,
                    "reason": reason.into(),
                }),
            )
            .await?,
        )
    }

    pub async fn publish_event(&self, request: Value) -> Result<Value, FlektorError> {
        self.call(
            "/flektor.control.v1.ControlService/PublishEvent",
            publish_event_request(request, &self.scope)?,
        )
        .await
    }

    /// Registers the source binding that an HTTP ingress route or an event source delivers to.
    ///
    /// The binding, and an entity that it targets, must be in the scope of this session.
    pub async fn register_source_binding(
        &self,
        binding: SourceBinding,
    ) -> Result<Value, FlektorError> {
        let binding = STANDARD.encode(serde_json::to_vec(&binding)?);
        self.call(
            "/flektor.control.v1.ControlService/RegisterSourceBinding",
            json!({ "scope": self.scope, "bindingJson": binding }),
        )
        .await
    }

    pub async fn start_node_test(&self, request: Value) -> Result<Value, FlektorError> {
        self.call(
            "/flektor.control.v1.ControlService/StartNodeTest",
            with_scope(request, &self.scope),
        )
        .await
    }

    /// Starts an individual Graph node test and subscribes to its ephemeral result.
    pub async fn start_node_test_handle(
        &self,
        options: NodeTestOptions,
    ) -> Result<NodeTestHandle, FlektorError> {
        let encode_json = |value: &Value| -> Result<String, FlektorError> {
            Ok(STANDARD.encode(serde_json::to_vec(value)?))
        };
        let response = self
            .call(
                "/flektor.control.v1.ControlService/StartNodeTest",
                json!({
                    "requestId": format!("flektor-rust-sdk-node-test-{}", uuid::Uuid::new_v4()),
                    "draftId": options.draft_id,
                    "expectedRevision": options.expected_revision,
                    "nodeId": options.node_id,
                    "eventJson": encode_json(&options.event)?,
                    "contextJson": encode_json(&options.context)?,
                    "configOverrideJson": encode_json(&options.config_override)?,
                    "variablesJson": encode_json(&options.variables)?,
                    "upstreamOutputsJson": encode_json(&options.upstream_outputs)?,
                    "timeoutMs": options.timeout_ms,
                    "useNodePolicy": options.use_node_policy,
                }),
            )
            .await?;
        let execution = response
            .get("execution")
            .and_then(Value::as_object)
            .ok_or(FlektorError::MissingResponse("execution"))?;
        let execution_id = execution
            .get("executionId")
            .and_then(Value::as_str)
            .ok_or(FlektorError::MissingResponse("executionId"))?
            .to_owned();
        let run_id = execution
            .get("runId")
            .and_then(Value::as_str)
            .unwrap_or("run-0")
            .to_owned();
        let state = Arc::clone(&self.state);
        let result_scope = self.scope.clone();
        let result_execution_id = execution_id.clone();
        let result_run_id = run_id.clone();
        let result_task = self.state.waits.spawn(async move {
            state
                .call_result(&result_scope, &result_execution_id, &result_run_id)
                .await
        });
        Ok(NodeTestHandle {
            worker: self.clone(),
            execution_id,
            run_id,
            result_task: TerminalResultTask::new(result_task),
        })
    }

    pub async fn export_replay(
        &self,
        execution: ExecutionRef,
    ) -> Result<ReplayExport, FlektorError> {
        from_value(
            self.call(
                "/flektor.control.v1.ControlService/ExportReplay",
                json!({"scope": self.scope, "execution": execution}),
            )
            .await?,
        )
    }

    pub async fn preview_restart(&self, request: Value) -> Result<Value, FlektorError> {
        self.call(
            "/flektor.control.v1.ControlService/PreviewRestart",
            with_scope(request, &self.scope),
        )
        .await
    }

    pub async fn restart_as_new(&self, request: Value) -> Result<Value, FlektorError> {
        self.call(
            "/flektor.control.v1.ControlService/RestartAsNew",
            with_scope(request, &self.scope),
        )
        .await
    }

    pub async fn preview_reset(&self, request: Value) -> Result<Value, FlektorError> {
        self.call(
            "/flektor.control.v1.ControlService/PreviewReset",
            with_scope(request, &self.scope),
        )
        .await
    }

    pub async fn reset_to_point(&self, request: Value) -> Result<Value, FlektorError> {
        self.call(
            "/flektor.control.v1.ControlService/ResetToPoint",
            with_scope(request, &self.scope),
        )
        .await
    }

    pub async fn evaluate_policy_batch(&self, request: Value) -> Result<Value, FlektorError> {
        self.call(
            "/flektor.control.v1.ControlService/EvaluatePolicyBatch",
            with_scope(request, &self.scope),
        )
        .await
    }

    /// Closes this Worker: new work is rejected, its active result waits are cancelled and awaited
    /// for up to the configured `close_timeout_ms` (30 seconds by default), and pending `result()` calls fail with the closing error.
    ///
    /// Closing is idempotent. It neither cancels running workflows nor stops an external Host; use
    /// the handle's `cancel` control for the workflow itself.
    pub async fn close(&self) -> Result<(), FlektorError> {
        self.state.closed.store(true, Ordering::Release);
        self.state
            .waits
            .shutdown(self.state.close_timeout.duration())
            .await;
        Ok(())
    }

    pub(super) async fn call(&self, method: &str, body: Value) -> Result<Value, FlektorError> {
        self.state.ensure_open()?;
        let request = with_method_scope(method, body, &self.scope);
        let response = with_optional_bearer_auth(
            self.state
                .http
                .post(format!("{}{}", self.state.endpoint, method)),
            self.state.current_token().as_deref(),
        )
        .header("content-type", "application/json")
        .json(&request);
        let response = self
            .state
            .send(response)
            .await
            .map_err(|source| contextual_transport_error(source, &request))?;
        if let Some(error) = http_semantic_error(&response) {
            return Err(error);
        }
        let status = response.status();
        let body = BoundedBody::new(self.state.limits)
            .read(response)
            .await
            .map_err(|error| error.into_flektor_error(&request))?;
        if !status.is_success() {
            return Err(http_status_error(status.as_u16(), body));
        }
        let bytes = body.into_bytes();
        serde_json::from_slice(&bytes).map_err(|source| contextual_json_error(source, &request))
    }
}
