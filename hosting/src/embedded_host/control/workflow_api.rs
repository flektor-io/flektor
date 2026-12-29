//! Host rules of the public workflow API: negotiation, start, status, and result.

use std::collections::HashSet;
use std::time::Duration;

use async_trait::async_trait;
use tokio::time::timeout;

use super::*;
use crate::domain::error::{ERROR_CONTRACT_VERSION, FlektorError};
use crate::embedded_host::ResultSessionKey;
use crate::embedded_host::terminal_monitor::TerminalResultMonitor;
use crate::embedded_host::workflow_results::{ClaimRefusal, ResultAdmission};
use crate::transport_impl::connect_json::MAX_REQUEST_BYTES;
use crate::transport_impl::engine_service::flektor_workflow_api_v1 as api;
use crate::transport_impl::engine_service::workflow_api::{WORKFLOW_API_VERSION, WorkflowApiHost};
use crate::transport_impl::{CONTRACT_DIGEST, CONTRACT_VERSION, FEATURE_DECISION_CATALOG_DIGEST};

const WORKFLOW_API_CAPABILITIES: [&str; 3] =
    ["workflow.start", "workflow.status", "workflow.result"];
/// Below the idle limit of common proxies, so a quiet wait ends with an answer.
const MAX_RESULT_WAIT: Duration = Duration::from_secs(30);

/// A start that the Host accepted.
pub(super) struct AcceptedStart {
    pub(super) response: pb::StartExecutionResponse,
    /// False when the start found the execution of an earlier request.
    pub(super) created: bool,
}

#[async_trait]
impl WorkflowApiHost for EmbeddedControlHost {
    async fn negotiate(
        &self,
        context: ControlRequestContext,
        request: api::NegotiateRequest,
    ) -> Result<api::NegotiateResponse, ControlError> {
        self.verify_control_identity(&context).await?;
        if !(request.client_min_version..=request.client_max_version)
            .contains(&WORKFLOW_API_VERSION)
        {
            return Err(WorkflowApi::sdk_error(
                ControlErrorCode::Conflict,
                "CONTRACT_INCOMPATIBLE",
                format!("the Host serves only version {WORKFLOW_API_VERSION} of the workflow API"),
            ));
        }
        let available = WORKFLOW_API_CAPABILITIES
            .into_iter()
            .collect::<HashSet<_>>();
        if !request
            .required_capabilities
            .iter()
            .all(|capability| available.contains(capability.as_str()))
        {
            return Err(ControlError::with_stable_error_code(
                ControlErrorCode::InvalidArgument,
                ErrorCode::CapabilityUnavailable,
                "a required workflow API capability is unavailable",
            ));
        }
        Ok(api::NegotiateResponse {
            version: WORKFLOW_API_VERSION,
            capabilities: WORKFLOW_API_CAPABILITIES.map(str::to_owned).into(),
            product_version: CONTRACT_VERSION.into(),
            contract_digest: CONTRACT_DIGEST.into(),
            error_contract_version: ERROR_CONTRACT_VERSION.to_string(),
            max_request_bytes: WorkflowApi::saturated(MAX_REQUEST_BYTES),
            max_result_wait_ms: WorkflowApi::saturated(MAX_RESULT_WAIT.as_millis()),
            result_retention_ms: WorkflowApi::saturated(
                self.workflow_results.retention().as_millis(),
            ),
        })
    }

    async fn start_workflow(
        &self,
        context: ControlRequestContext,
        request: api::StartWorkflowRequest,
    ) -> Result<api::StartWorkflowResponse, ControlError> {
        let scope = WorkflowApi::scope(request.scope)?;
        if request.idempotency_key.is_empty() {
            return Err(ControlError::with_stable_error_code(
                ControlErrorCode::InvalidArgument,
                ErrorCode::IdempotencyRequired,
                "idempotency_key is required",
            ));
        }
        if request.workflow_id.trim().is_empty() || request.workflow_version.trim().is_empty() {
            return Err(ControlError::invalid(
                "workflow_id and workflow_version are required",
            ));
        }
        let admission = self.workflow_results.admit()?;
        let accepted = Box::pin(self.accept_start_execution(
            context,
            pb::StartExecutionRequest {
                scope: Some(scope),
                registered_workflow_id: request.workflow_id,
                registered_workflow_version: request.workflow_version,
                input_json: request.input_json.into_bytes(),
                idempotency_key: request.idempotency_key,
                timeout_ms: request.execution_timeout_ms,
                feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
                ..Default::default()
            },
            Some(admission),
        ))
        .await
        .map_err(WorkflowApi::start_error)?;
        Ok(api::StartWorkflowResponse {
            execution: accepted
                .response
                .execution
                .map(|execution| api::WorkflowExecution {
                    execution_id: execution.execution_id,
                    run_id: execution.run_id,
                }),
            created: accepted.created,
        })
    }

    async fn get_workflow_status(
        &self,
        context: ControlRequestContext,
        request: api::GetWorkflowStatusRequest,
    ) -> Result<api::GetWorkflowStatusResponse, ControlError> {
        let scope = control_scope(Some(WorkflowApi::scope(request.scope)?))?;
        let execution = WorkflowApi::execution(request.execution)?;
        self.authorize_control_scope(
            &context,
            &scope,
            AuthorizationPermission::WorkflowRead,
            "get_workflow_status",
        )
        .await?;
        let view = self.view(&execution).await?;
        ensure_scope(&view, &scope)?;
        Ok(api::GetWorkflowStatusResponse {
            execution: Some(api::WorkflowExecution {
                execution_id: view.execution.execution_id.to_string(),
                run_id: view.execution.run_id.to_string(),
            }),
            workflow_id: view.definition.workflow.id.clone(),
            workflow_version: view.metadata.version.clone(),
            status: view.status.as_str().to_owned(),
            terminal: view.status.is_terminal(),
            started_at: view
                .started_at
                .map(|started| started.to_rfc3339())
                .unwrap_or_default(),
            finished_at: view
                .finished_at
                .map(|finished| finished.to_rfc3339())
                .unwrap_or_default(),
        })
    }

    async fn take_workflow_result(
        &self,
        context: ControlRequestContext,
        request: api::TakeWorkflowResultRequest,
    ) -> Result<api::TakeWorkflowResultResponse, ControlError> {
        let scope = control_scope(Some(WorkflowApi::scope(request.scope)?))?;
        let execution = WorkflowApi::execution(request.execution)?;
        let wait = Duration::from_millis(request.wait_ms);
        if wait > MAX_RESULT_WAIT {
            return Err(ControlError::invalid(format!(
                "wait_ms must be at most {}",
                MAX_RESULT_WAIT.as_millis()
            )));
        }
        self.authorize_control_scope(
            &context,
            &scope,
            AuthorizationPermission::WorkflowRead,
            "take_workflow_result",
        )
        .await?;
        let claim = match self
            .workflow_results
            .claim(&result_session_key(&scope, &execution))
        {
            Ok(claim) => claim,
            Err(refusal) => {
                if refusal == ClaimRefusal::Unknown {
                    // An execution that is not in the store, or not in this scope, was never started.
                    ensure_scope(&self.view(&execution).await?, &scope)?;
                }
                return Err(refusal.into_error());
            }
        };
        let Ok(finished) = timeout(wait, claim.finished()).await else {
            return Ok(api::TakeWorkflowResultResponse {
                pending: true,
                ..Default::default()
            });
        };
        let audit_failed = finished?;
        let view = match self.view(&execution).await {
            Ok(view) => view,
            Err(error) if error.code == ControlErrorCode::NotFound => {
                claim.expire();
                return Err(ClaimRefusal::Expired.into_error());
            }
            Err(error) => return Err(error),
        };
        let result = TerminalResultMonitor::deliverable_response(&view, audit_failed);
        let response = api::TakeWorkflowResultResponse {
            pending: false,
            status: result.status,
            output_json: WorkflowApi::json_text(result.result_json)?,
            error_json: WorkflowApi::json_text(result.error_envelope_json)?,
        };
        claim.consume();
        Ok(response)
    }
}

impl EmbeddedControlHost {
    /// Tracks the result of a start that created an execution on this Host.
    ///
    /// A start that found an existing execution changes nothing: its result belongs to the Host that
    /// created it, even when that is this Host.
    pub(super) fn track_workflow_result(
        &self,
        admission: Option<ResultAdmission>,
        created: bool,
        key: &ResultSessionKey,
    ) -> bool {
        match admission {
            Some(admission) if created => {
                admission.track(key.clone());
                true
            }
            _ => false,
        }
    }
}

/// Conversions between the public messages and the Host types.
struct WorkflowApi;

impl WorkflowApi {
    fn scope(scope: Option<api::WorkflowScope>) -> Result<pb::Scope, ControlError> {
        let scope = scope.ok_or_else(|| ControlError::invalid("scope is required"))?;
        Ok(pb::Scope {
            organization: scope.organization,
            project: scope.project,
            environment: scope.environment,
        })
    }

    fn execution(
        execution: Option<api::WorkflowExecution>,
    ) -> Result<CoreExecutionRef, ControlError> {
        let execution = execution.ok_or_else(|| ControlError::invalid("execution is required"))?;
        CoreExecutionRef::new(execution.execution_id, execution.run_id).map_err(core_error)
    }

    fn json_text(bytes: Vec<u8>) -> Result<String, ControlError> {
        String::from_utf8(bytes).map_err(|_| {
            ControlError::new(
                ControlErrorCode::Internal,
                "the workflow result is not text",
            )
        })
    }

    fn saturated<T: TryInto<u64>>(value: T) -> u64 {
        value.try_into().unwrap_or(u64::MAX)
    }

    fn sdk_error(
        code: ControlErrorCode,
        error_code: &'static str,
        message: impl Into<String>,
    ) -> ControlError {
        let mut error = ControlError::new(code, message);
        error.envelope = Box::new(FlektorError::scoped(
            "sdk",
            error_code,
            ErrorPhase::Planning,
            error.message.clone(),
        ));
        error
    }

    /// Names two start failures that the private control API reports with a wider class.
    fn start_error(mut error: ControlError) -> ControlError {
        if error.code == ControlErrorCode::NotFound {
            return Self::sdk_error(
                ControlErrorCode::NotFound,
                "WORKFLOW_NOT_FOUND",
                "the workflow version is not registered in the scope",
            );
        }
        if error.envelope.code_str() == ErrorCode::IdempotencyConflict.as_str() {
            error.code = ControlErrorCode::Conflict;
        }
        error
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use serde_json::{Value, json};
    use tokio::join;

    use super::{MAX_RESULT_WAIT, WorkflowApiHost, api};
    use crate::engine_core::host::HostBuilder;
    use crate::engine_core::internal::FlektorRuntime;
    use crate::protocol_impl::control::{
        ControlError, ControlErrorCode, ControlHost, ControlRequestContext,
    };
    use crate::protocol_impl::embedded_host::{EmbeddedControlHost, EmbeddedControlOptions};
    use crate::protocol_impl::flektor_control_v1 as pb;
    use crate::transport_impl::FEATURE_DECISION_CATALOG_DIGEST;

    const RESULT_SESSIONS: u64 = 4;

    struct Fixture {
        host: Arc<EmbeddedControlHost>,
        token: String,
    }

    impl Fixture {
        /// Hosts an "order" workflow that ends at once and a "slow" one that does not end in time.
        async fn new() -> Self {
            let host = HostBuilder::in_memory().build().expect("Host");
            let mut runtime = FlektorRuntime::from_host(host).expect("runtime");
            runtime.serve().expect("serve");
            let token = "w".repeat(64);
            let mut options = EmbeddedControlOptions::default();
            options.sessions.max_result_sessions = RESULT_SESSIONS;
            let host = EmbeddedControlHost::from_runtime_with_options(
                token.clone(),
                runtime,
                None,
                options,
            )
            .expect("control Host");
            host.grant_test_organization(&token, "test-org");
            let fixture = Self { host, token };
            let end = json!({"id": "finish", "operation": "core.end", "input": {"done": true}});
            let wait =
                json!({"id": "wait", "operation": "core.delay", "input": {"durationMs": 60_000}});
            fixture
                .register(json!({
                    "apiVersion": "1.0.0",
                    "workflow": {"id": "order", "entry": ["finish"]},
                    "nodes": [end]
                }))
                .await;
            fixture
                .register(json!({
                    "apiVersion": "1.0.0",
                    "workflow": {"id": "slow", "entry": ["wait"]},
                    "nodes": [wait, end],
                    "edges": [{"from": "wait", "to": "finish"}]
                }))
                .await;
            fixture
        }

        fn context(&self) -> ControlRequestContext {
            ControlRequestContext {
                authorization: Some(format!("Bearer {}", self.token)),
            }
        }

        fn private_scope() -> Option<pb::Scope> {
            Some(pb::Scope {
                organization: "test-org".into(),
                project: "orders".into(),
                environment: "test".into(),
            })
        }

        fn scope() -> Option<api::WorkflowScope> {
            Some(api::WorkflowScope {
                organization: "test-org".into(),
                project: "orders".into(),
                environment: "test".into(),
            })
        }

        async fn register(&self, document: Value) {
            let id = document["workflow"]["id"].as_str().expect("id").to_owned();
            self.host
                .register_graph_workflow(
                    self.context(),
                    pb::RegisterGraphWorkflowRequest {
                        scope: Self::private_scope(),
                        request_id: format!("register-{id}"),
                        idempotency_key: format!("register-{id}"),
                        workflow_id: id,
                        workflow_version: "1.0.0".into(),
                        document_json: document.to_string().into_bytes(),
                        ..Default::default()
                    },
                )
                .await
                .expect("register");
        }

        async fn start(
            &self,
            workflow: &str,
            key: &str,
        ) -> Result<api::StartWorkflowResponse, ControlError> {
            self.host
                .start_workflow(
                    self.context(),
                    api::StartWorkflowRequest {
                        scope: Self::scope(),
                        workflow_id: workflow.into(),
                        workflow_version: "1.0.0".into(),
                        input_json: "{}".into(),
                        idempotency_key: key.into(),
                        execution_timeout_ms: None,
                    },
                )
                .await
        }

        async fn take(
            &self,
            execution: Option<api::WorkflowExecution>,
            wait_ms: u64,
        ) -> Result<api::TakeWorkflowResultResponse, ControlError> {
            self.host
                .take_workflow_result(
                    self.context(),
                    api::TakeWorkflowResultRequest {
                        scope: Self::scope(),
                        execution,
                        wait_ms,
                    },
                )
                .await
        }
    }

    #[tokio::test]
    async fn an_execution_that_this_host_did_not_accept_has_its_own_code() {
        // Arrange
        let fixture = Fixture::new().await;
        let private = fixture
            .host
            .start_execution(
                fixture.context(),
                pb::StartExecutionRequest {
                    scope: Fixture::private_scope(),
                    registered_workflow_id: "slow".into(),
                    registered_workflow_version: "1.0.0".into(),
                    input_json: b"{}".to_vec(),
                    idempotency_key: "elsewhere".into(),
                    feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
                    ..Default::default()
                },
            )
            .await
            .expect("private start")
            .execution
            .expect("execution");

        // Act
        let repeated = fixture.start("slow", "elsewhere").await.expect("repeat");
        let error = fixture
            .take(repeated.execution.clone(), 0)
            .await
            .expect_err("the result belongs to the other start");

        // Assert
        assert!(!repeated.created);
        assert_eq!(
            repeated.execution.expect("execution").execution_id,
            private.execution_id
        );
        assert_eq!(error.envelope.code_str(), "EXECUTION_RESULT_NOT_OWNED");
    }

    #[tokio::test]
    async fn a_start_is_refused_before_it_creates_an_execution_without_room_for_its_result() {
        // Arrange
        let fixture = Fixture::new().await;
        let first = fixture.start("order", "first").await.expect("first start");
        for index in 1..RESULT_SESSIONS {
            let key = format!("slow-{index}");
            fixture.start("slow", &key).await.expect("slow start");
        }

        // Act
        let refused = fixture.start("order", "second").await;
        let result = fixture
            .take(first.execution, 10_000)
            .await
            .expect("first result");
        let second = fixture.start("order", "second").await.expect("retry");

        // Assert
        assert_eq!(
            refused.expect_err("no room").code,
            ControlErrorCode::ResourceExhausted
        );
        assert!(!result.pending);
        assert!(second.created);
    }

    #[tokio::test]
    async fn only_one_request_waits_for_a_result() {
        // Arrange
        let fixture = Fixture::new().await;
        let started = fixture.start("slow", "slow").await.expect("start");

        // Act
        let (first, second) = join!(
            fixture.take(started.execution.clone(), 200),
            fixture.take(started.execution.clone(), 200)
        );
        let later = fixture.take(started.execution, 0).await.expect("later");

        // Assert
        assert!(first.expect("first request").pending);
        assert_eq!(
            second.expect_err("second request").envelope.code_str(),
            "EXECUTION_CONFLICT"
        );
        assert!(later.pending);
    }

    #[tokio::test]
    async fn every_operation_rejects_a_missing_and_an_invalid_credential() {
        // Arrange
        let fixture = Fixture::new().await;
        let execution = Some(api::WorkflowExecution {
            execution_id: "execution".into(),
            run_id: "run-0".into(),
        });

        for authorization in [None, Some("Bearer invalid".to_owned())] {
            let context = || ControlRequestContext {
                authorization: authorization.clone(),
            };

            // Act
            let errors = [
                fixture
                    .host
                    .negotiate(context(), api::NegotiateRequest::default())
                    .await
                    .err(),
                fixture
                    .host
                    .start_workflow(
                        context(),
                        api::StartWorkflowRequest {
                            scope: Fixture::scope(),
                            workflow_id: "order".into(),
                            workflow_version: "1.0.0".into(),
                            input_json: "{}".into(),
                            idempotency_key: "key".into(),
                            execution_timeout_ms: None,
                        },
                    )
                    .await
                    .err(),
                fixture
                    .host
                    .get_workflow_status(
                        context(),
                        api::GetWorkflowStatusRequest {
                            scope: Fixture::scope(),
                            execution: execution.clone(),
                        },
                    )
                    .await
                    .err(),
                fixture
                    .host
                    .take_workflow_result(
                        context(),
                        api::TakeWorkflowResultRequest {
                            scope: Fixture::scope(),
                            execution: execution.clone(),
                            wait_ms: u64::try_from(MAX_RESULT_WAIT.as_millis()).expect("wait"),
                        },
                    )
                    .await
                    .err(),
            ];

            // Assert
            for error in errors {
                assert_eq!(
                    error.expect("rejected").code,
                    ControlErrorCode::Unauthenticated
                );
            }
        }
    }
}
