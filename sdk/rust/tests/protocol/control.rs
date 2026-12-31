//! Integration tests for authenticated control operations.
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::{
    collections::BTreeMap,
    net::SocketAddr,
    sync::{Arc, Mutex},
};

use async_trait::async_trait;
use flektor_contracts::domain::state::FEATURE_DECISION_CATALOG_DIGEST;
use flektor_contracts::tls;
use flektor_host::protocol_impl::{
    control::{
        ControlDiscovery, ControlError, ControlErrorCode, ControlEventStream, ControlGrpcService,
        ControlHost, ControlRequestContext, control_router,
    },
    flektor_control_v1 as pb,
};
use flektor_runtime::composition::internal::{
    ControlScope, ExecutionControlRequest, ExecutionRef, FeatureDecisionSnapshot,
    FeatureDecisionType, ResolvedFeatureDecision,
};
use futures::stream;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request, transport::Server};

#[derive(Default)]
struct TestControlHost {
    receipts: Mutex<BTreeMap<String, pb::CommandReceipt>>,
}

fn require_bearer(context: &ControlRequestContext) -> Result<(), ControlError> {
    if context.authorization.as_deref() == Some("Bearer test-token") {
        Ok(())
    } else {
        Err(ControlError::new(
            ControlErrorCode::Unauthenticated,
            "bearer token required",
        ))
    }
}

fn reference() -> pb::ExecutionRef {
    pb::ExecutionRef {
        execution_id: "execution-1".into(),
        run_id: "run-1".into(),
    }
}

fn summary() -> pb::ExecutionSummary {
    pb::ExecutionSummary {
        execution: Some(reference()),
        workflow_id: "workflow".into(),
        workflow_version: "1.0.0".into(),
        status: "running".into(),
        revision: 7,
        generation: 0,
        started_at: "2026-08-12T00:00:00Z".into(),
        finished_at: String::new(),
        updated_at: "2026-08-12T00:00:00Z".into(),
        history_limit_warning: false,
    }
}

fn empty_feature_decision_snapshot_json() -> Vec<u8> {
    serde_json::to_vec(&FeatureDecisionSnapshot::empty()).expect("empty feature snapshot")
}

fn unsupported_feature_decision_snapshot_json() -> Vec<u8> {
    let mut snapshot = FeatureDecisionSnapshot::empty();
    snapshot.decisions.push(ResolvedFeatureDecision {
        key: "checkout.enabled".into(),
        value_type: FeatureDecisionType::Boolean,
        value: serde_json::json!(true),
        variant: None,
        reason: None,
        provider: None,
        source_revision: None,
    });
    snapshot.fingerprint = snapshot.compute_fingerprint().expect("fingerprint");
    serde_json::to_vec(&snapshot).expect("unsupported feature snapshot")
}

#[async_trait]
impl ControlHost for TestControlHost {
    async fn info(
        &self,
        context: ControlRequestContext,
        scope: ControlScope,
    ) -> Result<pb::ControlInfoResponse, ControlError> {
        require_bearer(&context)?;
        scope
            .validate()
            .map_err(|error| ControlError::invalid(error.to_string()))?;
        Ok(pb::ControlInfoResponse {
            protocol: "flektor.control.v1".into(),
            version: "v1".into(),
            status: "healthy".into(),
            capabilities: vec!["executions".into(), "replay".into()],
            required_actions: vec![
                "pause".into(),
                "resume".into(),
                "cancel".into(),
                "terminate".into(),
                "rerun_from".into(),
                "resume_saga".into(),
                "wake_wait".into(),
            ],
            max_page_size: 256,
            max_wake_payload_bytes: 1024,
            event_retention_seconds: 3600,
            plugin_packages: Vec::new(),
            panic_strategy: "unwind".into(),
            descriptor: None,
        })
    }

    async fn list_executions(
        &self,
        context: ControlRequestContext,
        request: pb::ListExecutionsRequest,
    ) -> Result<pb::ListExecutionsResponse, ControlError> {
        require_bearer(&context)?;
        assert!(request.scope.is_some());
        Ok(pb::ListExecutionsResponse {
            executions: vec![summary()],
            next_page_token: String::new(),
            read_at: "2026-08-12T00:00:00Z".into(),
        })
    }

    async fn start_execution(
        &self,
        context: ControlRequestContext,
        request: pb::StartExecutionRequest,
    ) -> Result<pb::StartExecutionResponse, ControlError> {
        require_bearer(&context)?;
        assert!(!request.workflow_json.is_empty());
        assert!(!request.input_json.is_empty());
        assert!(!request.feature_decision_snapshot_json.is_empty());
        Ok(pb::StartExecutionResponse {
            execution: Some(reference()),
            status: "submitted".into(),
            submitted_at: "2026-08-14T00:00:00Z".into(),
        })
    }

    async fn start_node_test(
        &self,
        context: ControlRequestContext,
        request: pb::StartNodeTestRequest,
    ) -> Result<pb::StartNodeTestResponse, ControlError> {
        require_bearer(&context)?;
        assert_eq!(request.node_id, "node:start");
        assert!(request.timeout_ms <= 120_000);
        Ok(pb::StartNodeTestResponse {
            execution: Some(reference()),
            status: "submitted".into(),
            submitted_at: "2026-08-14T00:00:00Z".into(),
        })
    }

    async fn get_execution(
        &self,
        context: ControlRequestContext,
        _scope: ControlScope,
        _execution: ExecutionRef,
    ) -> Result<pb::ExecutionDetail, ControlError> {
        require_bearer(&context)?;
        Ok(pb::ExecutionDetail {
            runtime_profile: None,
            summary: Some(summary()),
            redacted_view_json: br#"{"token":"[REDACTED]"}"#.to_vec(),
            output_json: None,
            definition: None,
        })
    }

    async fn get_pending_execution_status(
        &self,
        context: ControlRequestContext,
        _scope: ControlScope,
        _execution: ExecutionRef,
    ) -> Result<pb::PendingExecutionStatus, ControlError> {
        require_bearer(&context)?;
        Ok(pb::PendingExecutionStatus {
            execution: Some(reference()),
            revision: 7,
            gate: None,
            admission: "pending".into(),
            blocked_reason: "queue_paused".into(),
            queue: "vqueue:acme:prod:execution-1".into(),
        })
    }

    async fn hold_pending_gate(
        &self,
        context: ControlRequestContext,
        request: pb::HoldPendingGateRequest,
    ) -> Result<pb::PendingGateReceipt, ControlError> {
        require_bearer(&context)?;
        assert_eq!(request.gate_id, "maintenance");
        assert_eq!(request.expected_revision, 7);
        Ok(pb::PendingGateReceipt {
            gate: Some(pb::PendingGate {
                gate_id: request.gate_id,
                execution: request.execution,
                scope: request.scope,
                state: "held".into(),
                reason: request.reason,
                revision: 8,
                created_at: "2026-08-12T00:00:00Z".into(),
                released_at: String::new(),
            }),
            duplicate: false,
        })
    }

    async fn release_pending_gate(
        &self,
        context: ControlRequestContext,
        request: pb::ReleasePendingGateRequest,
    ) -> Result<pb::PendingGateReceipt, ControlError> {
        require_bearer(&context)?;
        assert_eq!(request.gate_id, "maintenance");
        assert_eq!(request.expected_revision, 8);
        Ok(pb::PendingGateReceipt {
            gate: Some(pb::PendingGate {
                gate_id: request.gate_id,
                execution: request.execution,
                scope: request.scope,
                state: "released".into(),
                reason: "operator maintenance".into(),
                revision: 9,
                created_at: "2026-08-12T00:00:00Z".into(),
                released_at: "2026-08-12T00:01:00Z".into(),
            }),
            duplicate: false,
        })
    }

    async fn list_timeline(
        &self,
        context: ControlRequestContext,
        _request: pb::ListTimelineRequest,
    ) -> Result<pb::ListTimelineResponse, ControlError> {
        require_bearer(&context)?;
        Ok(pb::ListTimelineResponse {
            entries: vec![],
            next_page_token: String::new(),
            available_from: 0,
        })
    }

    async fn watch_execution(
        &self,
        context: ControlRequestContext,
        request: pb::WatchExecutionRequest,
    ) -> Result<ControlEventStream, ControlError> {
        require_bearer(&context)?;
        if request.after_cursor == 99 {
            return Err(ControlError::new(
                ControlErrorCode::HistoryGap,
                "requested cursor was compacted",
            ));
        }
        Ok(Box::pin(stream::iter([Ok(pb::ExecutionEvent {
            cursor: request.after_cursor + 1,
            observed_at: "2026-08-12T00:00:00Z".into(),
            event: Some(pb::execution_event::Event::Terminal(pb::Terminal {
                status: "completed".into(),
            })),
        })])))
    }

    async fn register_source_binding(
        &self,
        _context: ControlRequestContext,
        _request: pb::RegisterSourceBindingRequest,
    ) -> Result<pb::RegisterSourceBindingResponse, ControlError> {
        Err(ControlError::invalid("source bindings are not supported"))
    }

    async fn publish_event(
        &self,
        context: ControlRequestContext,
        request: pb::PublishEventRequest,
    ) -> Result<pb::PublishEventResponse, ControlError> {
        require_bearer(&context)?;
        Ok(pb::PublishEventResponse {
            event_id: request.event_id,
            delivered_waits: 0,
            duplicate: false,
        })
    }

    async fn submit_control(
        &self,
        context: ControlRequestContext,
        request: ExecutionControlRequest,
    ) -> Result<pb::CommandReceipt, ControlError> {
        require_bearer(&context)?;
        if request.expected_revision != 7 {
            return Err(ControlError::new(
                ControlErrorCode::Conflict,
                "execution revision changed",
            ));
        }
        let _kernel = request
            .clone()
            .into_kernel()
            .map_err(|error| ControlError::invalid(error.to_string()))?;
        let mut receipts = self.receipts.lock().expect("receipts");
        if let Some(receipt) = receipts.get(&request.command_id) {
            let mut duplicate = receipt.clone();
            duplicate.status = pb::CommandStatus::Duplicate as i32;
            return Ok(duplicate);
        }
        let receipt = pb::CommandReceipt {
            command_id: request.command_id.clone(),
            status: pb::CommandStatus::Applied as i32,
            execution: Some(reference()),
            applied_revision: 8,
            actor: "test-operator".into(),
            reason: request.reason,
            received_at: "2026-08-12T00:00:00Z".into(),
            applied_at: "2026-08-12T00:00:00Z".into(),
            message: String::new(),
        };
        receipts.insert(request.command_id, receipt.clone());
        Ok(receipt)
    }

    async fn repin_execution(
        &self,
        context: ControlRequestContext,
        request: pb::RepinExecutionRequest,
    ) -> Result<pb::CommandReceipt, ControlError> {
        require_bearer(&context)?;
        if request.expected_revision != 7 {
            return Err(ControlError::new(
                ControlErrorCode::Conflict,
                "execution revision changed",
            ));
        }
        Ok(pb::CommandReceipt {
            command_id: request.command_id,
            status: pb::CommandStatus::Applied as i32,
            execution: request.execution,
            applied_revision: 8,
            actor: "test-operator".into(),
            reason: request.reason,
            received_at: "2026-08-12T00:00:00Z".into(),
            applied_at: "2026-08-12T00:00:00Z".into(),
            message: String::new(),
        })
    }

    async fn get_control_receipt(
        &self,
        context: ControlRequestContext,
        _scope: ControlScope,
        _execution: ExecutionRef,
        command_id: String,
    ) -> Result<pb::CommandReceipt, ControlError> {
        require_bearer(&context)?;
        self.receipts
            .lock()
            .expect("receipts")
            .get(&command_id)
            .cloned()
            .ok_or_else(|| ControlError::new(ControlErrorCode::NotFound, "receipt missing"))
    }

    async fn export_replay(
        &self,
        context: ControlRequestContext,
        _scope: ControlScope,
        _execution: ExecutionRef,
    ) -> Result<pb::ExportReplayResponse, ControlError> {
        require_bearer(&context)?;
        Ok(pb::ExportReplayResponse {
            replay_json: br#"{"header":{"source":"memory"},"token":"[REDACTED]"}"#.to_vec(),
            history_complete: true,
            exported_at: "2026-08-12T00:00:00Z".into(),
        })
    }
}

fn authenticated<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    request
        .metadata_mut()
        .insert("authorization", "Bearer test-token".parse().unwrap());
    request
}

fn scope() -> pb::Scope {
    pb::Scope {
        organization: "acme-org".into(),
        project: "acme".into(),
        environment: "prod".into(),
    }
}

fn action(index: usize) -> pb::control_action::Action {
    match index {
        0 => pb::control_action::Action::Pause(pb::Pause {}),
        1 => pb::control_action::Action::Resume(pb::Resume {}),
        2 => pb::control_action::Action::Cancel(pb::Cancel {}),
        3 => pb::control_action::Action::Terminate(pb::Terminate {}),
        4 => pb::control_action::Action::RerunFrom(pb::RerunFrom {
            node: "step".into(),
        }),
        5 => pb::control_action::Action::ResumeSaga(pb::ResumeSaga {}),
        _ => pb::control_action::Action::WakeWait(pb::WakeWait {
            node: "wait".into(),
            payload_json: b"{}".to_vec(),
        }),
    }
}

#[tokio::test]
async fn grpc_conformance_covers_scope_identity_actions_idempotency_and_stream_gaps() {
    // Arrange
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address: SocketAddr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        Server::builder()
            .add_service(pb::control_service_server::ControlServiceServer::new(
                ControlGrpcService::new(Arc::new(TestControlHost::default())),
            ))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    let mut client =
        pb::control_service_client::ControlServiceClient::connect(format!("http://{address}"))
            .await
            .unwrap();

    // Act
    let info = client
        .get_info(authenticated(pb::ControlInfoRequest {
            scope: Some(scope()),
        }))
        .await
        .unwrap()
        .into_inner();
    let listed = client
        .list_executions(authenticated(pb::ListExecutionsRequest {
            scope: Some(scope()),
            page_size: 1,
            page_token: String::new(),
            workflow_id: String::new(),
            statuses: vec![],
        }))
        .await
        .unwrap()
        .into_inner();
    let defaulted_snapshot = client
        .start_execution(authenticated(pb::StartExecutionRequest {
            collect_result: false,
            include_node_outputs: false,
            profile: None,
            scope: Some(scope()),
            request_id: "missing-snapshot".into(),
            feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
            feature_decision_snapshot_json: Vec::new(),
            workflow_json: br#"{"workflow":"remote"}"#.to_vec(),
            input_json: br"{}".to_vec(),
            registered_workflow_id: String::new(),
            registered_workflow_version: String::new(),
            registered_workflow_version_tag: String::new(),
            idempotency_key: String::new(),
            execution_id: String::new(),
            run_id: String::new(),
            timeout_ms: None,
        }))
        .await
        .unwrap()
        .into_inner();
    let missing_catalog_digest = client
        .start_execution(authenticated(pb::StartExecutionRequest {
            collect_result: false,
            include_node_outputs: false,
            profile: None,
            scope: Some(scope()),
            request_id: "missing-catalog-digest".into(),
            feature_decision_catalog_digest: String::new(),
            feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
            workflow_json: br#"{"workflow":"remote"}"#.to_vec(),
            input_json: br"{}".to_vec(),
            registered_workflow_id: String::new(),
            registered_workflow_version: String::new(),
            registered_workflow_version_tag: String::new(),
            idempotency_key: String::new(),
            execution_id: String::new(),
            run_id: String::new(),
            timeout_ms: None,
        }))
        .await
        .unwrap_err();
    let incompatible_catalog_digest = client
        .start_execution(authenticated(pb::StartExecutionRequest {
            collect_result: false,
            include_node_outputs: false,
            profile: None,
            scope: Some(scope()),
            request_id: "incompatible-catalog-digest".into(),
            feature_decision_catalog_digest:
                "sha256:0000000000000000000000000000000000000000000000000000000000000000".into(),
            feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
            workflow_json: br#"{"workflow":"remote"}"#.to_vec(),
            input_json: br"{}".to_vec(),
            registered_workflow_id: String::new(),
            registered_workflow_version: String::new(),
            registered_workflow_version_tag: String::new(),
            idempotency_key: String::new(),
            execution_id: String::new(),
            run_id: String::new(),
            timeout_ms: None,
        }))
        .await
        .unwrap_err();
    let incompatible_snapshot = client
        .start_execution(authenticated(pb::StartExecutionRequest {
            collect_result: false,
            include_node_outputs: false,
            profile: None,
            scope: Some(scope()),
            request_id: "incompatible-snapshot".into(),
            feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
            feature_decision_snapshot_json: unsupported_feature_decision_snapshot_json(),
            workflow_json: br#"{"workflow":"remote"}"#.to_vec(),
            input_json: br"{}".to_vec(),
            registered_workflow_id: String::new(),
            registered_workflow_version: String::new(),
            registered_workflow_version_tag: String::new(),
            idempotency_key: String::new(),
            execution_id: String::new(),
            run_id: String::new(),
            timeout_ms: None,
        }))
        .await
        .unwrap_err();
    let started = client
        .start_execution(authenticated(pb::StartExecutionRequest {
            collect_result: false,
            include_node_outputs: false,
            profile: None,
            scope: Some(scope()),
            request_id: "remote-run-1".into(),
            feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
            feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
            workflow_json: br#"{"workflow":"remote"}"#.to_vec(),
            input_json: br"{}".to_vec(),
            registered_workflow_id: String::new(),
            registered_workflow_version: String::new(),
            registered_workflow_version_tag: String::new(),
            idempotency_key: String::new(),
            execution_id: String::new(),
            run_id: String::new(),
            timeout_ms: None,
        }))
        .await
        .unwrap()
        .into_inner();
    let node_test = client
        .start_node_test(authenticated(pb::StartNodeTestRequest {
            scope: Some(scope()),
            request_id: "remote-node-test-1".into(),
            draft_id: "draft-1".into(),
            expected_revision: 7,
            node_id: "node:start".into(),
            event_json: br"{}".to_vec(),
            context_json: br"{}".to_vec(),
            config_override_json: Vec::new(),
            variables_json: br"{}".to_vec(),
            upstream_outputs_json: br"{}".to_vec(),
            timeout_ms: 30_000,
            use_node_policy: false,
        }))
        .await
        .unwrap()
        .into_inner();
    let detail = client
        .get_execution(authenticated(pb::GetExecutionRequest {
            scope: Some(scope()),
            execution: Some(reference()),
        }))
        .await
        .unwrap()
        .into_inner();
    let pending = client
        .get_pending_execution_status(authenticated(pb::GetPendingExecutionStatusRequest {
            scope: Some(scope()),
            execution: Some(reference()),
        }))
        .await
        .unwrap()
        .into_inner();
    let held = client
        .hold_pending_gate(authenticated(pb::HoldPendingGateRequest {
            scope: Some(scope()),
            execution: Some(reference()),
            gate_id: "maintenance".into(),
            reason: "operator maintenance".into(),
            expected_revision: 7,
            idempotency_key: "hold-1".into(),
        }))
        .await
        .unwrap()
        .into_inner();
    let released = client
        .release_pending_gate(authenticated(pb::ReleasePendingGateRequest {
            scope: Some(scope()),
            execution: Some(reference()),
            gate_id: "maintenance".into(),
            expected_revision: 8,
            idempotency_key: "release-1".into(),
        }))
        .await
        .unwrap()
        .into_inner();
    let contains_secret = String::from_utf8_lossy(&detail.redacted_view_json).contains("secret");
    let mut receipts = Vec::new();
    for index in 0..7 {
        let receipt = client
            .submit_control(authenticated(pb::SubmitControlRequest {
                scope: Some(scope()),
                execution: Some(reference()),
                command_id: format!("command-{index}"),
                expected_revision: 7,
                reason: "operator test".into(),
                action: Some(pb::ControlAction {
                    action: Some(action(index)),
                }),
            }))
            .await
            .unwrap()
            .into_inner();
        receipts.push(receipt);
    }
    let duplicate = client
        .submit_control(authenticated(pb::SubmitControlRequest {
            scope: Some(scope()),
            execution: Some(reference()),
            command_id: "command-0".into(),
            expected_revision: 7,
            reason: "operator test".into(),
            action: Some(pb::ControlAction {
                action: Some(action(0)),
            }),
        }))
        .await
        .unwrap()
        .into_inner();
    let repinned = client
        .repin_execution(authenticated(pb::RepinExecutionRequest {
            scope: Some(scope()),
            execution: Some(reference()),
            command_id: "repin-1".into(),
            expected_revision: 7,
            reason: "operator requested re-pin".into(),
        }))
        .await
        .unwrap()
        .into_inner();
    let conflict = client
        .submit_control(authenticated(pb::SubmitControlRequest {
            scope: Some(scope()),
            execution: Some(reference()),
            command_id: "conflict".into(),
            expected_revision: 6,
            reason: "operator test".into(),
            action: Some(pb::ControlAction {
                action: Some(action(0)),
            }),
        }))
        .await
        .unwrap_err();
    let missing_scope = client
        .get_info(authenticated(pb::ControlInfoRequest { scope: None }))
        .await
        .unwrap_err();
    let gap = client
        .watch_execution(authenticated(pb::WatchExecutionRequest {
            scope: Some(scope()),
            execution: Some(reference()),
            after_cursor: 99,
            node_ids: vec![],
            event_kinds: vec![],
        }))
        .await
        .unwrap_err();
    let invalid_kind = client
        .watch_execution(authenticated(pb::WatchExecutionRequest {
            scope: Some(scope()),
            execution: Some(reference()),
            after_cursor: 0,
            node_ids: vec![],
            event_kinds: vec!["not_an_event".into()],
        }))
        .await
        .unwrap_err();
    server.abort();

    // Assert
    assert_eq!(info.required_actions.len(), 7);
    assert_eq!(listed.executions.len(), 1);
    assert_eq!(defaulted_snapshot.status, "submitted");
    assert_eq!(missing_catalog_digest.code(), tonic::Code::InvalidArgument);
    assert_eq!(
        incompatible_catalog_digest.code(),
        tonic::Code::InvalidArgument
    );
    assert_eq!(incompatible_snapshot.code(), tonic::Code::InvalidArgument);
    assert_eq!(started.status, "submitted");
    assert_eq!(started.execution, Some(reference()));
    assert_eq!(node_test.status, "submitted");
    assert!(!contains_secret);
    assert_eq!(pending.admission, "pending");
    assert_eq!(pending.blocked_reason, "queue_paused");
    assert_eq!(
        held.gate.as_ref().map(|gate| gate.state.as_str()),
        Some("held")
    );
    assert_eq!(
        released.gate.as_ref().map(|gate| gate.state.as_str()),
        Some("released")
    );
    assert!(
        receipts
            .iter()
            .all(|receipt| receipt.status == pb::CommandStatus::Applied as i32)
    );
    assert_eq!(duplicate.status, pb::CommandStatus::Duplicate as i32);
    assert_eq!(repinned.command_id, "repin-1");
    assert_eq!(repinned.applied_revision, 8);
    assert_eq!(conflict.code(), tonic::Code::Aborted);
    assert_eq!(missing_scope.code(), tonic::Code::InvalidArgument);
    assert_eq!(gap.code(), tonic::Code::OutOfRange);
    assert_eq!(invalid_kind.code(), tonic::Code::InvalidArgument);
}

#[tokio::test]
async fn rest_adapter_exposes_discovery_and_bearer_protected_operations() {
    // Arrange
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let app = control_router(
        Arc::new(TestControlHost::default()),
        ControlDiscovery::new(format!("http://{address}"), "http://127.0.0.1:50051"),
    );
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    tls::initialize_tls_provider().expect("install the TLS provider");
    let http = reqwest::Client::new();

    // Act
    let discovery: ControlDiscovery = http
        .get(format!("http://{address}/.well-known/flektor/control/v1"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let info: pb::ControlInfoResponse = http
        .post(format!("http://{address}/control/v1/info"))
        .bearer_auth("test-token")
        .json(&pb::ControlInfoRequest {
            scope: Some(scope()),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let unauthenticated = http
        .post(format!("http://{address}/control/v1/info"))
        .json(&pb::ControlInfoRequest {
            scope: Some(scope()),
        })
        .send()
        .await
        .unwrap();
    let started: pb::StartExecutionResponse = http
        .post(format!("http://{address}/control/v1/execution/start"))
        .bearer_auth("test-token")
        .json(&pb::StartExecutionRequest {
            collect_result: false,
            include_node_outputs: false,
            profile: None,
            scope: Some(scope()),
            request_id: "remote-rest-1".into(),
            feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
            feature_decision_snapshot_json: empty_feature_decision_snapshot_json(),
            workflow_json: br#"{"workflow":"remote"}"#.to_vec(),
            input_json: br"{}".to_vec(),
            registered_workflow_id: String::new(),
            registered_workflow_version: String::new(),
            registered_workflow_version_tag: String::new(),
            idempotency_key: String::new(),
            execution_id: String::new(),
            run_id: String::new(),
            timeout_ms: None,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    server.abort();

    // Assert
    assert_eq!(discovery.protocol, "flektor.control.v1");
    assert_eq!(info.status, "healthy");
    assert_eq!(unauthenticated.status(), reqwest::StatusCode::UNAUTHORIZED);
    assert_eq!(started.status, "submitted");
}
