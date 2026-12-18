use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::task::JoinHandle as TaskJoinHandle;
use tonic::Status;
use wire::ActivateWorkloadResponse;

use async_trait::async_trait;
use chrono::{Duration as ChronoDuration, Utc};
use futures::{StreamExt, stream};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::time::timeout;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Channel, Endpoint, Server};

use super::{
    WorkerActivationClient, WorkerClientError, WorkerClientEvent, WorkerFrameCodec,
    WorkerNegotiationReason,
};
use crate::contracts::ports::{
    AcceptedTokens, Activation, ActivationCompletion, ActivationOutcome, ActivationReceipt,
    FlowControl, VerifiedIdentity, WorkerActivationReference, WorkerHello,
};
use crate::domain::context::{Principal, PrincipalKind};
use crate::domain::error::{CoreError, ErrorCode, ErrorPhase, FlektorError};
use crate::transport_impl::contract_bundle::CONTRACT_DIGEST;
use crate::transport_impl::engine_service::conversion::{
    contract_digest_mismatch, error_catalog_mismatch, error_envelope, validate_product_version,
    worker_command_from_proto, worker_hello_from_proto,
};
use crate::transport_impl::engine_service::flektor_engine_v1::engine_service_server::EngineServiceServer;
use crate::transport_impl::engine_service::flektor_engine_v1::worker_activation_frame::Payload;
use crate::transport_impl::engine_service::{
    DirectWorkerAdmission, EngineAuthenticator, EngineCapabilities, EngineDispatcher,
    EngineGrpcService, RequestMetadata, WorkerActivationAdmission, WorkerActivationBinding,
    WorkerActivationBroker, WorkerActivationCommand, WorkerActivationCommands,
    WorkerActivationEvent, WorkerActivationEvents, WorkerActivationStreamRequest,
    flektor_engine_v1 as wire,
};

fn hello() -> WorkerHello {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../resources/contract-fixtures/worker-protocol.json"
    ))
    .expect("worker corpus");
    let mut hello: WorkerHello =
        serde_json::from_value(fixture["frames"]["hello"].clone()).expect("canonical worker hello");
    hello.workflow_manifests = vec![json!({
        "id": "orders", "version": "1.0.0", "manifestDigest": "sha256:orders-v1"
    })];
    hello
}

#[test]
fn renewal_flag_preserves_the_existing_worker_capability_limit() {
    // Arrange
    const APPLICATION_CAPABILITY_LIMIT: usize = 128;
    let mut hello = hello();
    while hello.capabilities.len() < APPLICATION_CAPABILITY_LIMIT {
        hello
            .capabilities
            .insert(format!("application-{}", hello.capabilities.len()));
    }
    let expected = hello.capabilities.clone();
    hello
        .capabilities
        .insert("flektor.worker.credential-renewal.v1".into());

    // Act
    WorkerFrameCodec::validate_hello(&mut hello).expect("application limit unchanged");
    let decoded = worker_hello_from_proto(WorkerFrameCodec::hello(hello).expect("wire hello"))
        .expect("Host admission hello");

    // Assert
    assert_eq!(decoded.capabilities, expected);
    assert_eq!(decoded.capabilities.len(), APPLICATION_CAPABILITY_LIMIT);
}

#[test]
fn host_credential_renewal_frames_match_the_shared_wire_fixture() {
    // Arrange
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../resources/contract-fixtures/worker-protocol.json"
    ))
    .expect("worker corpus");
    let renewal = &fixture["frames"]["credentialRenewal"];
    let cancelled = &fixture["frames"]["credentialRenewalCancelled"];

    // Act
    let events = [renewal, cancelled].map(|value| {
        WorkerFrameCodec::event(wire::WorkerActivationFrame {
            payload: Some(Payload::CredentialRenewal(wire::WorkerCredentialRenewal {
                next_not_after_unix_ms: value["nextNotAfterUnixMs"].as_i64(),
                renew_after_ms: value["renewAfterMs"].as_u64().expect("delay"),
            })),
        })
        .expect("typed renewal event")
    });

    // Assert
    assert!(
        matches!(&events[0], WorkerClientEvent::CredentialRenewal { next_not_after: Some(deadline), renew_after } if deadline.timestamp_millis() == 1792764000000 && *renew_after == Duration::from_secs(30))
    );
    assert!(
        matches!(&events[1], WorkerClientEvent::CredentialRenewal { next_not_after: None, renew_after } if renew_after.is_zero())
    );
}

#[test]
fn worker_hello_preserves_deployment_build_capabilities_and_workflows() {
    // Arrange
    let hello = hello();

    // Act
    let decoded = worker_hello_from_proto(WorkerFrameCodec::hello(hello.clone()).expect("encode"))
        .expect("decode");

    // Assert
    assert_eq!(decoded, hello);
    assert_eq!(decoded.deployment.as_deref(), Some("orders"));
    assert_eq!(
        decoded.workflow_manifests[0]["manifestDigest"],
        "sha256:orders-v1"
    );
}

#[test]
fn worker_commands_preserve_receipts_completions_and_session_fences() {
    // Arrange
    let completion = ActivationCompletion {
        activation_id: "activation-1".into(),
        session_id: "session-1".into(),
        lease_token: "lease-1".into(),
        fence: 4,
        outcome: ActivationOutcome::Succeeded(b"completed".to_vec()),
    };
    let commands = [
        WorkerActivationCommand::Completion(completion.clone()),
        WorkerActivationCommand::FlowControl(FlowControl { available_slots: 0 }),
        WorkerActivationCommand::Heartbeat {
            worker_id: "worker-1".into(),
            worker_instance_id: "instance-1".into(),
            session_id: "session-1".into(),
            available_slots: 1,
            draining: true,
            active_leases: hello().reconnect_manifest,
            active_leases_digest: "digest".into(),
        },
        WorkerActivationCommand::Goodbye {
            worker_id: "worker-1".into(),
            worker_instance_id: "instance-1".into(),
            session_id: "session-1".into(),
            reason: "shutdown".into(),
        },
        WorkerActivationCommand::Cancel {
            activation_id: "activation-1".into(),
            lease_token: "lease-1".into(),
            fence: 4,
            reason: "cancelled".into(),
        },
    ];

    // Act
    let decoded: Vec<_> = commands
        .into_iter()
        .map(|command| {
            worker_command_from_proto(WorkerFrameCodec::command(command).expect("encode command"))
                .expect("decode command")
        })
        .collect();

    // Assert
    assert!(
        matches!(&decoded[0], WorkerActivationCommand::Completion(value) if value == &completion)
    );
    assert!(
        matches!(&decoded[1], WorkerActivationCommand::FlowControl(value) if value.available_slots == 0)
    );
    assert!(
        matches!(&decoded[2], WorkerActivationCommand::Heartbeat { session_id, draining, active_leases, .. }
        if session_id == "session-1" && *draining && active_leases[0].fence == 4)
    );
    assert!(
        matches!(&decoded[3], WorkerActivationCommand::Goodbye { session_id, .. } if session_id == "session-1")
    );
    assert!(matches!(
        &decoded[4],
        WorkerActivationCommand::Cancel { fence: 4, .. }
    ));
}

#[test]
fn typed_negotiation_rejections_preserve_identifiers_and_redact_diagnostics() {
    // Arrange
    let statuses = [
        (
            contract_digest_mismatch("mismatch", "expected-sentinel", "received-sentinel"),
            WorkerNegotiationReason::ContractDigestMismatch,
        ),
        (
            error_catalog_mismatch("expected-sentinel", "received-sentinel"),
            WorkerNegotiationReason::ErrorCatalogVersionMismatch,
        ),
        (
            validate_product_version("2.0.0", "1.0.0").expect_err("minor mismatch"),
            WorkerNegotiationReason::MinorVersionMismatch,
        ),
    ];

    let invalid = WorkerClientError::InvalidHandshake(Box::new(CoreError::InvalidCommand {
        reason: "private-sentinel".into(),
    }));

    // Act
    let rejections = statuses.map(|(status, reason)| (WorkerClientError::from(status), reason));

    // Assert
    for (error, reason) in rejections {
        let WorkerClientError::Negotiation(rejection) = &error else {
            panic!("typed rejection")
        };
        assert_eq!(rejection.reason, reason);
        assert!(!rejection.expected.is_empty());
        assert!(!rejection.received.is_empty());
        assert!(!format!("{error:?} {error}").contains("sentinel"));
        assert_eq!(
            reason.as_str(),
            match reason {
                WorkerNegotiationReason::ContractDigestMismatch => "CONTRACT_DIGEST_MISMATCH",
                WorkerNegotiationReason::ErrorCatalogVersionMismatch =>
                    "ERROR_CATALOG_VERSION_MISMATCH",
                WorkerNegotiationReason::MinorVersionMismatch => "MINOR_VERSION_MISMATCH",
            }
        );
    }
    assert!(!format!("{invalid:?} {invalid}").contains("private-sentinel"));
}

#[test]
fn invalid_activation_frames_and_command_fences_are_rejected() {
    // Arrange
    let activation = wire::Activation {
        activation_id: "activation-1".into(),
        idempotency_key: "activation-1".into(),
        delivery_attempt: 1,
        lease_token: "lease-1".into(),
        fence: 4,
        lease_expires_at_ms: 12_345,
        task: b"task".to_vec(),
    };

    let invalid = wire::Activation {
        fence: 0,
        ..activation.clone()
    };
    let invalid_completion = ActivationCompletion {
        activation_id: "activation-1".into(),
        session_id: "session-1".into(),
        lease_token: "lease-1".into(),
        fence: 0,
        outcome: ActivationOutcome::Succeeded(Vec::new()),
    };

    // Act
    let event = WorkerFrameCodec::event(wire::WorkerActivationFrame {
        payload: Some(Payload::Activation(activation)),
    })
    .expect("activation");
    let invalid_activation = WorkerFrameCodec::event(wire::WorkerActivationFrame {
        payload: Some(Payload::Activation(invalid)),
    });
    let missing_payload = WorkerFrameCodec::event(wire::WorkerActivationFrame { payload: None });
    let invalid_command =
        WorkerFrameCodec::command(WorkerActivationCommand::Completion(invalid_completion));

    // Assert
    assert!(
        matches!(event, WorkerClientEvent::Activation(value) if value.fence == 4 && value.task == b"task")
    );
    assert!(matches!(
        invalid_activation,
        Err(WorkerClientError::Protocol)
    ));
    assert!(matches!(missing_payload, Err(WorkerClientError::Protocol)));
    assert!(matches!(
        invalid_command,
        Err(WorkerClientError::InvalidCommand(_))
    ));
}

struct TestDispatcher;

#[async_trait]
impl EngineDispatcher for TestDispatcher {
    async fn invoke(&self, _operation: &str, request: &[u8]) -> Result<Vec<u8>, String> {
        Ok(request.to_vec())
    }

    async fn capabilities(&self) -> EngineCapabilities {
        EngineCapabilities {
            protocol: "flektor.engine.v1".into(),
            version: "1.0.0".into(),
            features: Vec::new(),
            operators: Vec::new(),
            control_nodes: Vec::new(),
            operations: Vec::new(),
            ports: Vec::new(),
            modules: Vec::new(),
        }
    }

    async fn activation_stream_with_commands(
        &self,
        _request: WorkerActivationStreamRequest,
        _commands: WorkerActivationCommands,
    ) -> Result<WorkerActivationEvents, String> {
        Ok(Box::pin(stream::iter([Ok(
            WorkerActivationEvent::FlowControl(FlowControl { available_slots: 2 }),
        )])))
    }
}

struct HeartbeatAckDispatcher;

#[async_trait]
impl EngineDispatcher for HeartbeatAckDispatcher {
    async fn invoke(&self, _operation: &str, request: &[u8]) -> Result<Vec<u8>, String> {
        Ok(request.to_vec())
    }

    async fn capabilities(&self) -> EngineCapabilities {
        EngineCapabilities {
            protocol: "flektor.engine.v1".into(),
            version: "1.0.0".into(),
            features: Vec::new(),
            operators: Vec::new(),
            control_nodes: Vec::new(),
            operations: Vec::new(),
            ports: Vec::new(),
            modules: Vec::new(),
        }
    }

    async fn activation_stream_with_commands(
        &self,
        request: WorkerActivationStreamRequest,
        commands: WorkerActivationCommands,
    ) -> Result<WorkerActivationEvents, String> {
        let initial_slots = request.hello.available_slots;
        let events = stream::unfold(
            (commands, Some(initial_slots)),
            |(mut commands, initial_slots)| async move {
                if let Some(available_slots) = initial_slots {
                    return Some((
                        Ok(WorkerActivationEvent::FlowControl(FlowControl {
                            available_slots,
                        })),
                        (commands, None),
                    ));
                }
                while let Some(command) = commands.next().await {
                    match command {
                        Ok(WorkerActivationCommand::Heartbeat {
                            available_slots, ..
                        }) => {
                            return Some((
                                Ok(WorkerActivationEvent::FlowControl(FlowControl {
                                    available_slots,
                                })),
                                (commands, None),
                            ));
                        }
                        Ok(_) => {}
                        Err(error) => return Some((Err(error.to_string()), (commands, None))),
                    }
                }
                None
            },
        );
        Ok(Box::pin(events))
    }
}

fn spawn_workload(
    channel: Channel,
    activation_id: String,
) -> TaskJoinHandle<Result<ActivateWorkloadResponse, Status>> {
    tokio::spawn(async move {
        let mut client = wire::engine_service_client::EngineServiceClient::new(channel);
        let mut request = tonic::Request::new(wire::ActivateWorkloadRequest {
            task: br#"{"workflowId":"orders","workflowVersion":"1.0.0"}"#.to_vec(),
            queue: "default".into(),
            worker_id: "worker-1".into(),
            deadline_ms: 0,
            request_id: activation_id.clone(),
            correlation_id: String::new(),
            idempotency_key: activation_id.clone(),
            attempt: 1,
            manifest_digest: "sha256:orders-v1".into(),
            required_capabilities: Vec::new(),
            required_ports: Vec::new(),
            activation_id,
        });
        request.metadata_mut().insert(
            "authorization",
            "Bearer worker-token-sentinel".parse().expect("token"),
        );
        client
            .activate_workload(request)
            .await
            .map(tonic::Response::into_inner)
    })
}

async fn receive_activation(client: &mut WorkerActivationClient) -> Activation {
    loop {
        match timeout(Duration::from_secs(2), client.receive())
            .await
            .expect("worker activation event timeout")
            .expect("worker activation event")
        {
            Some(WorkerClientEvent::Activation(activation)) => return activation,
            Some(WorkerClientEvent::FlowControl(_)) => {}
            Some(_) => {}
            None => panic!("worker stream closed before activation"),
        }
    }
}

async fn complete_activation(
    client: &WorkerActivationClient,
    activation: &Activation,
    session_id: &str,
) {
    client
        .send(WorkerActivationCommand::Completion(ActivationCompletion {
            activation_id: activation.activation_id.clone(),
            session_id: session_id.into(),
            lease_token: activation.lease_token.clone(),
            fence: activation.fence,
            outcome: ActivationOutcome::Succeeded(b"completed".to_vec()),
        }))
        .await
        .expect("worker completion send");
}

#[derive(Default)]
struct RecordingAdmission(Mutex<Vec<WorkerHello>>);

#[async_trait]
impl WorkerActivationAdmission for RecordingAdmission {
    async fn admit(&self, hello: &WorkerHello) -> Result<Option<WorkerActivationBinding>, String> {
        self.0.lock().expect("hello recording").push(hello.clone());
        DirectWorkerAdmission::new("default").admit(hello).await
    }
}

struct TokenAuthenticator {
    accepted_tokens: Arc<AcceptedTokens>,
    operations: Mutex<Vec<String>>,
}

impl Default for TokenAuthenticator {
    fn default() -> Self {
        Self {
            accepted_tokens: Arc::new(AcceptedTokens::new("worker-token-sentinel").expect("token")),
            operations: Mutex::new(Vec::new()),
        }
    }
}

#[async_trait]
impl EngineAuthenticator for TokenAuthenticator {
    fn accepted_token_window(&self) -> Option<Arc<AcceptedTokens>> {
        Some(Arc::clone(&self.accepted_tokens))
    }

    async fn authenticate(&self, request: &RequestMetadata) -> Result<VerifiedIdentity, String> {
        if !request
            .identity
            .token
            .as_deref()
            .is_some_and(|token| self.accepted_tokens.accepts(token, Utc::now()))
        {
            return Err("unauthenticated".into());
        }
        self.operations
            .lock()
            .expect("authenticated operations")
            .push(request.operation.clone());
        Ok(VerifiedIdentity {
            principal: Principal {
                subject: "worker-test".into(),
                kind: PrincipalKind::Service,
                on_behalf_of: None,
            },
            issuer: "test".into(),
            key_id: "test".into(),
            expires_at: Utc::now() + ChronoDuration::minutes(1),
        })
    }
}

#[tokio::test]
async fn worker_stream_receives_host_deadline_after_opening_and_cancels_it_on_promotion() {
    // Arrange
    let authenticator = Arc::new(TokenAuthenticator::default());
    let admission = Arc::new(RecordingAdmission::default());
    let service =
        EngineGrpcService::with_authenticator(Arc::new(TestDispatcher), authenticator.clone())
            .with_worker_admission(admission.clone())
            .with_contract_digest(CONTRACT_DIGEST)
            .expect("digest");
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("listener");
    let endpoint = format!("http://{}", listener.local_addr().expect("address"));
    let (shutdown, stop) = oneshot::channel();
    let server = tokio::spawn(
        Server::builder()
            .add_service(EngineServiceServer::new(service))
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                let _ = stop.await;
            }),
    );
    let mut worker_hello = hello();
    worker_hello.contract_digest = CONTRACT_DIGEST.into();
    worker_hello.reconnect_manifest.clear();
    worker_hello
        .capabilities
        .insert("flektor.worker.credential-renewal.v1".into());
    let mut client = WorkerActivationClient::connect(
        endpoint,
        Some("worker-token-sentinel".into()),
        worker_hello,
        Duration::from_secs(2),
    )
    .await
    .expect("client");
    loop {
        if let Some(WorkerClientEvent::CredentialRenewal { next_not_after, .. }) =
            client.receive().await.expect("initial frame")
        {
            assert!(next_not_after.is_none());
            break;
        }
    }
    let now = Utc::now();
    let deadline = now + ChronoDuration::minutes(1);

    // Act
    authenticator
        .accepted_tokens
        .replace(
            "worker-token-sentinel",
            Some("replacement-token-sentinel".into()),
            Some(deadline),
            now,
        )
        .expect("rotation");
    let announced = loop {
        let event = timeout(Duration::from_secs(2), client.receive())
            .await
            .expect("notice timeout")
            .expect("notice");
        if let Some(event @ WorkerClientEvent::CredentialRenewal { .. }) = event {
            break event;
        }
    };
    authenticator
        .accepted_tokens
        .replace("replacement-token-sentinel", None, None, now)
        .expect("promotion");
    let cancelled = client.receive().await.expect("cancelled notice");
    client.close();
    let _ = shutdown.send(());
    timeout(Duration::from_secs(2), server)
        .await
        .expect("shutdown")
        .expect("task")
        .expect("server");

    // Assert
    assert!(
        !admission.0.lock().expect("admitted hello")[0]
            .capabilities
            .contains("flektor.worker.credential-renewal.v1")
    );
    assert!(
        matches!(announced, WorkerClientEvent::CredentialRenewal { next_not_after: Some(value), renew_after } if value.timestamp_millis() == deadline.timestamp_millis() && renew_after < Duration::from_secs(30))
    );
    assert!(
        matches!(cancelled, Some(WorkerClientEvent::CredentialRenewal { next_not_after: None, renew_after }) if renew_after.is_zero())
    );
}

#[tokio::test]
async fn real_worker_stream_clamps_delayed_free_slot_snapshots_at_capacities_one_and_two() {
    for capacity in [1, 2] {
        let authenticator = Arc::new(TokenAuthenticator::default());
        let broker = Arc::new(WorkerActivationBroker::new());
        let service =
            EngineGrpcService::with_authenticator(Arc::new(HeartbeatAckDispatcher), authenticator)
                .with_worker_admission(Arc::new(DirectWorkerAdmission::new("default")))
                .with_worker_broker(Arc::clone(&broker))
                .with_contract_digest(CONTRACT_DIGEST)
                .expect("contract digest");
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("listener");
        let endpoint = format!("http://{}", listener.local_addr().expect("address"));
        let (shutdown, stop) = oneshot::channel();
        let server = tokio::spawn(
            Server::builder()
                .add_service(EngineServiceServer::new(service))
                .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                    let _ = stop.await;
                }),
        );
        let channel = Endpoint::from_shared(endpoint.clone())
            .expect("endpoint")
            .connect()
            .await
            .expect("engine channel");
        let mut worker_hello = hello();
        worker_hello.contract_digest = CONTRACT_DIGEST.into();
        worker_hello.available_slots = capacity;
        worker_hello.reconnect_manifest.clear();
        let mut worker = WorkerActivationClient::connect(
            endpoint,
            Some("worker-token-sentinel".into()),
            worker_hello.clone(),
            Duration::from_secs(2),
        )
        .await
        .expect("worker stream");

        let mut calls = Vec::new();
        let mut expected_ids = Vec::new();
        let mut active = Vec::new();
        for index in 1..=capacity {
            let activation_id = format!("credit-{capacity}-{index}");
            expected_ids.push(activation_id.clone());
            calls.push(spawn_workload(channel.clone(), activation_id));
            active.push(receive_activation(&mut worker).await);
        }
        let extra_id = format!("credit-{capacity}-extra");
        expected_ids.push(extra_id.clone());
        calls.push(spawn_workload(channel, extra_id));

        worker
            .send(WorkerActivationCommand::Heartbeat {
                worker_id: worker_hello.worker_id.clone(),
                worker_instance_id: worker_hello.worker_instance_id.clone(),
                session_id: worker_hello.session_id.clone(),
                available_slots: capacity,
                draining: false,
                active_leases: Vec::new(),
                active_leases_digest: String::new(),
            })
            .await
            .expect("send delayed worker snapshot");
        let acknowledgement = timeout(Duration::from_secs(2), worker.receive())
            .await
            .expect("snapshot acknowledgement timeout")
            .expect("snapshot acknowledgement")
            .expect("snapshot acknowledgement frame");
        assert!(matches!(
            acknowledgement,
            WorkerClientEvent::FlowControl(FlowControl { available_slots })
                if available_slots == capacity
        ));
        assert!(
            timeout(Duration::from_millis(50), worker.receive())
                .await
                .is_err()
        );

        complete_activation(&worker, &active[0], &worker_hello.session_id).await;
        let replacement = receive_activation(&mut worker).await;
        for activation in active.iter().skip(1) {
            complete_activation(&worker, activation, &worker_hello.session_id).await;
        }
        complete_activation(&worker, &replacement, &worker_hello.session_id).await;
        for (call, expected_id) in calls.into_iter().zip(expected_ids) {
            let response = timeout(Duration::from_secs(2), call)
                .await
                .expect("workload completion timeout")
                .expect("workload task")
                .expect("workload completion");
            assert_eq!(response.activation_id, expected_id);
            assert_eq!(response.result, b"completed");
        }

        worker.close();
        let _ = shutdown.send(());
        timeout(Duration::from_secs(2), server)
            .await
            .expect("server shutdown timeout")
            .expect("server task")
            .expect("server result");
    }
}

#[tokio::test]
async fn reconnect_manifest_moves_active_lease_across_real_worker_streams() {
    let authenticator = Arc::new(TokenAuthenticator::default());
    let broker = Arc::new(WorkerActivationBroker::new());
    let service =
        EngineGrpcService::with_authenticator(Arc::new(HeartbeatAckDispatcher), authenticator)
            .with_worker_admission(Arc::new(DirectWorkerAdmission::new("default")))
            .with_worker_broker(Arc::clone(&broker))
            .with_contract_digest(CONTRACT_DIGEST)
            .expect("contract digest");
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("listener");
    let endpoint = format!("http://{}", listener.local_addr().expect("address"));
    let channel = Endpoint::from_shared(endpoint.clone())
        .expect("endpoint")
        .connect()
        .await
        .expect("engine channel");
    let (shutdown, stop) = oneshot::channel();
    let server = tokio::spawn(
        Server::builder()
            .add_service(EngineServiceServer::new(service))
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                let _ = stop.await;
            }),
    );
    let mut first_hello = hello();
    first_hello.contract_digest = CONTRACT_DIGEST.into();
    first_hello.reconnect_manifest.clear();
    let mut first_worker = WorkerActivationClient::connect(
        endpoint.clone(),
        Some("worker-token-sentinel".into()),
        first_hello.clone(),
        Duration::from_secs(2),
    )
    .await
    .expect("initial worker session");
    let activation_call = spawn_workload(channel.clone(), "reconnect-active".into());
    let activation = receive_activation(&mut first_worker).await;

    let mut reconnect_hello = first_hello.clone();
    reconnect_hello.session_id = "session-reconnected".into();
    reconnect_hello.available_slots = 0;
    reconnect_hello.reconnect_manifest = vec![WorkerActivationReference {
        activation_id: activation.activation_id.clone(),
        lease_token: activation.lease_token.clone(),
        fence: activation.fence,
    }];
    let mut reconnected_worker = WorkerActivationClient::connect(
        endpoint,
        Some("worker-token-sentinel".into()),
        reconnect_hello.clone(),
        Duration::from_secs(2),
    )
    .await
    .expect("reconnected worker session");

    let initial_credit = timeout(Duration::from_secs(2), reconnected_worker.receive())
        .await
        .expect("reconnected flow-control timeout")
        .expect("reconnected flow control")
        .expect("reconnected flow-control frame");
    assert!(matches!(
        initial_credit,
        WorkerClientEvent::FlowControl(FlowControl { available_slots: 0 })
    ));
    reconnected_worker
        .send(WorkerActivationCommand::Heartbeat {
            worker_id: reconnect_hello.worker_id.clone(),
            worker_instance_id: reconnect_hello.worker_instance_id.clone(),
            session_id: reconnect_hello.session_id.clone(),
            available_slots: 0,
            draining: false,
            active_leases: reconnect_hello.reconnect_manifest.clone(),
            active_leases_digest: String::new(),
        })
        .await
        .expect("reconnected worker heartbeat");
    let heartbeat_ack = timeout(Duration::from_secs(2), reconnected_worker.receive())
        .await
        .expect("heartbeat acknowledgement timeout")
        .expect("heartbeat acknowledgement")
        .expect("heartbeat acknowledgement frame");
    assert!(matches!(
        heartbeat_ack,
        WorkerClientEvent::FlowControl(FlowControl { available_slots: 0 })
    ));

    complete_activation(
        &reconnected_worker,
        &activation,
        &reconnect_hello.session_id,
    )
    .await;
    let response = timeout(Duration::from_secs(2), activation_call)
        .await
        .expect("activation response timeout")
        .expect("activation task")
        .expect("activation response");
    assert_eq!(response.activation_id, "reconnect-active");
    assert_eq!(response.result, b"completed");

    first_worker.close();
    reconnected_worker.close();
    let _ = shutdown.send(());
    timeout(Duration::from_secs(2), server)
        .await
        .expect("server shutdown timeout")
        .expect("server task")
        .expect("server result");
}

#[tokio::test]
async fn authenticated_worker_client_announces_deployment_and_reports_typed_rejection() {
    // Arrange
    let admission = Arc::new(RecordingAdmission::default());
    let authenticator = Arc::new(TokenAuthenticator::default());
    let service =
        EngineGrpcService::with_authenticator(Arc::new(TestDispatcher), authenticator.clone())
            .with_worker_admission(admission.clone())
            .with_worker_broker(Arc::new(WorkerActivationBroker::new()))
            .with_contract_digest(CONTRACT_DIGEST)
            .expect("contract digest");
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("listener");
    let endpoint = format!("http://{}", listener.local_addr().expect("address"));
    let (shutdown, stop) = oneshot::channel();
    let server = tokio::spawn(
        Server::builder()
            .add_service(EngineServiceServer::new(service))
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                let _ = stop.await;
            }),
    );
    let mut worker_hello = hello();
    worker_hello.contract_digest = CONTRACT_DIGEST.into();
    worker_hello.reconnect_manifest.clear();

    // Act
    let mut client = WorkerActivationClient::connect(
        endpoint.clone(),
        Some("worker-token-sentinel".into()),
        worker_hello.clone(),
        Duration::from_secs(2),
    )
    .await
    .expect("worker client");
    let event = client
        .receive()
        .await
        .expect("next frame")
        .expect("flow control");
    client.close();
    let mut incompatible = worker_hello.clone();
    incompatible.contract_digest = "sha256:incompatible".into();
    let rejection = WorkerActivationClient::connect(
        endpoint,
        Some("worker-token-sentinel".into()),
        incompatible,
        Duration::from_secs(2),
    )
    .await;
    let _ = shutdown.send(());
    timeout(Duration::from_secs(2), server)
        .await
        .expect("server stopped")
        .expect("server task")
        .expect("server result");

    // Assert
    assert!(matches!(event, WorkerClientEvent::FlowControl(value) if value.available_slots == 2));
    assert_eq!(
        *admission.0.lock().expect("hello recording"),
        [worker_hello]
    );
    assert_eq!(
        authenticator
            .operations
            .lock()
            .expect("authenticated operations")
            .iter()
            .cloned()
            .collect::<BTreeSet<_>>(),
        BTreeSet::from(["Negotiate".into(), "WorkerActivation".into()])
    );
    assert!(
        matches!(rejection, Err(WorkerClientError::Negotiation(value)) if value.reason == WorkerNegotiationReason::ContractDigestMismatch && value.expected == CONTRACT_DIGEST && value.received == "sha256:incompatible")
    );
}

#[tokio::test]
async fn worker_client_rejects_invalid_connection_and_hello_before_io() {
    // Arrange
    let cases = [
        ("file:///private/tmp/socket", Duration::from_secs(1)),
        ("http://127.0.0.1:1", Duration::ZERO),
        ("http://user:secret@localhost", Duration::from_secs(1)),
    ];

    let mut invalid = hello();
    invalid.worker_id.clear();

    // Act
    let mut results = Vec::with_capacity(cases.len());
    for (endpoint, duration) in cases {
        results
            .push(WorkerActivationClient::connect(endpoint.into(), None, hello(), duration).await);
    }
    let result = WorkerActivationClient::connect(
        "http://127.0.0.1:1".into(),
        None,
        invalid,
        Duration::from_secs(1),
    )
    .await;

    // Assert
    assert!(
        results
            .into_iter()
            .all(|result| matches!(result, Err(WorkerClientError::InvalidConnection)))
    );
    assert!(matches!(
        result,
        Err(WorkerClientError::InvalidHandshake(_))
    ));
}

#[test]
fn receipt_and_remote_error_keep_fencing_and_semantic_classification() {
    // Arrange
    let receipt = ActivationReceipt {
        activation_id: "activation-1".into(),
        session_id: "session-1".into(),
        lease_token: "lease-1".into(),
        fence: 4,
        accepted: true,
        error: None,
    };
    let error = FlektorError::new(ErrorCode::Internal, ErrorPhase::NodeRun, "private-sentinel");

    // Act
    let receipt = WorkerFrameCodec::event(
        WorkerFrameCodec::command(WorkerActivationCommand::Receipt(receipt.clone()))
            .expect("receipt encoding"),
    )
    .expect("receipt event");
    let remote = WorkerFrameCodec::event(wire::WorkerActivationFrame {
        payload: Some(Payload::Error(error_envelope(error.clone()))),
    });

    // Assert
    assert!(
        matches!(receipt, WorkerClientEvent::Receipt(value) if value.fence == 4 && value.session_id == "session-1" && value.lease_token == "lease-1" && value.accepted)
    );
    let Err(WorkerClientError::Remote(envelope)) = remote else {
        panic!("typed execution error")
    };
    assert_eq!(envelope.code, error.code);
    assert_eq!(
        (envelope.retryable, envelope.terminal, envelope.pausable),
        (error.retryable, error.terminal, error.pausable)
    );
    let remote = WorkerClientError::Remote(envelope);
    assert!(!format!("{remote:?} {remote}").contains("private-sentinel"));
}

#[tokio::test]
async fn worker_handshake_deadline_cancels_a_stalled_peer() {
    // Arrange
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("listener");
    let endpoint = format!("http://{}", listener.local_addr().expect("address"));
    let (shutdown, stop) = oneshot::channel();
    let peer = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.expect("peer accepted");
        let _ = stop.await;
        drop(socket);
    });

    // Act
    let result =
        WorkerActivationClient::connect(endpoint, None, hello(), Duration::from_millis(30)).await;
    let _ = shutdown.send(());
    timeout(Duration::from_secs(1), peer)
        .await
        .expect("peer stops")
        .expect("peer task");

    // Assert
    assert!(matches!(result, Err(WorkerClientError::DeadlineExceeded)));
}

#[tokio::test]
async fn https_worker_connection_starts_tls_and_never_falls_back_to_plaintext() {
    // Arrange
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("listener");
    let endpoint = format!("https://{}", listener.local_addr().expect("address"));
    let peer = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("peer accepted");
        let mut initial = [0_u8; 5];
        socket
            .read_exact(&mut initial)
            .await
            .expect("TLS record header");
        socket
            .write_all(b"HTTP/1.1 200 OK\r\n\r\n")
            .await
            .expect("invalid TLS response");
        initial
    });

    // Act
    let result =
        WorkerActivationClient::connect(endpoint, None, hello(), Duration::from_secs(2)).await;
    let initial = timeout(Duration::from_secs(2), peer)
        .await
        .expect("peer stops")
        .expect("peer task");

    // Assert
    assert_eq!(initial[0], 0x16, "TLS handshake record");
    assert_eq!(initial[1], 0x03, "TLS record version");
    assert!(matches!(result, Err(WorkerClientError::Transport { .. })));
}
