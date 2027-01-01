use prost::Message;
use tokio::time::timeout as TimeTimeout;
use tonic::codegen::http::HeaderMap as CodegenHttpHeaderMap;
use tonic::codegen::http::HeaderValue as CodegenHttpHeaderValue;

use std::{
    collections::BTreeSet,
    fmt::Debug,
    iter,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};
use tonic::Request;
use tonic::metadata::MetadataMap;

use super::{
    MAX_CONCURRENT_WORKER_HANDSHAKES, NegotiationErrorInfo, TraceContextInput, empty_to_none,
    error_envelope, negotiate_contract_digest, nonzero, receive_worker_activation_hello,
    receive_worker_activation_hello_with_timeout,
};
use crate::contracts::ports::IdentityError;
use crate::contracts::ports::{AcceptedTokens, Reachability, StreamWorkerAdmission};
use crate::core_runtime::internal::ServerLimitsConfig;
use crate::engine_core::internal::{
    ActivationCompletion, ActivationOutcome, ErrorCode, ErrorOrigin, ErrorPhase, FlektorError,
    LimitSet, MAX_ACTIVATION_TASK_BYTES, Principal, PrincipalKind, RequestIdentityVerifier,
    VerifiedIdentity, WorkerHello, WorkerSelector,
};
use crate::engine_core::internal::{
    ActivationReceipt, CoreError, ProtocolCapability, ProtocolError,
};
use crate::transport_impl::ServeError;
use crate::transport_impl::contract_bundle::{COMPATIBLE_CONTRACT_DIGESTS, CONTRACT_DIGEST};
use crate::transport_impl::engine_service::{
    BrokerCommand, EngineAuthenticator, EngineCapabilities, EngineDispatcher,
    EngineDuplexStreamRequest, EngineGrpcService, EngineServerOptions, EngineStream,
    EngineStreamChunk, EngineStreamCommand, EngineStreamEvent, EngineStreamRequest,
    EngineTraceContext, EngineWireRequest, IdentityAuthenticator, MAX_STREAM_CHUNK_BYTES,
    RequestMetadata, WorkerActivationBroker, WorkerActivationCommand, WorkerActivationEvent,
    WorkerActivationStreamRequest, decode_manifest_list, decode_stream_command, error_from_proto,
    flektor_engine_v1, metadata_trace_context, next_stream_item, parse_capability, protocol_status,
    remaining_duration, semantic_error_envelope, stream_event_to_proto, trace_context,
    trace_context_with_identity, validate_listener, validate_product_version,
    validate_request_size_with_limit, validate_stream_chunk, validate_worker_contract_digest,
    worker_command_from_proto, worker_event_to_proto, worker_hello_from_proto, worker_stream_error,
};
use crate::transport_impl::flektor_engine_v1::StreamChunk;
use crate::transport_impl::flektor_engine_v1::engine_service_server::EngineService;
use crate::transport_impl::flektor_engine_v1::worker_activation_frame::Payload as WorkerFramePayload;
use futures::stream;
use serde_json::json;
use std::task::Poll;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[test]
fn product_version_accepts_patch_updates_only() {
    let arrange = (
        [("1.0.1", true), ("1.1.0", false), ("2.0.0", false)],
        ("not-semver", "1.0.0"),
    );
    let act = (
        arrange
            .0
            .iter()
            .map(|(version, _)| validate_product_version(version, "1.0.0").is_ok())
            .collect::<Vec<_>>(),
        validate_product_version(arrange.1.0, arrange.1.1),
    );
    let assert = (arrange.0, act);

    for ((_, expected), actual) in assert.0.iter().zip(&assert.1.0) {
        assert_eq!(actual, expected);
    }
    assert!(assert.1.1.is_err());
}

#[test]
fn worker_stream_errors_preserve_classification() {
    // Arrange
    let fencing = worker_stream_error(&CoreError::InvalidFencing);
    let protocol = worker_stream_error(&CoreError::InvalidCommand {
        reason: "bad completion".into(),
    });

    // Act
    let fencing_display = fencing.to_string();
    let protocol_display = protocol.to_string();

    // Assert
    assert_eq!(fencing.code, "worker_stream_fencing");
    assert!(fencing.retryable);
    assert!(!fencing.terminal);
    assert_eq!(protocol.code, "worker_stream_protocol");
    assert!(!protocol.retryable);
    assert!(protocol.terminal);
    assert_eq!(fencing.message, "invalid fencing token");
    assert_eq!(protocol.message, "invalid durable command: <redacted>");
    assert_eq!(fencing_display, "worker_stream_fencing: <redacted>");
    assert_eq!(protocol_display, "worker_stream_protocol: <redacted>");
}
fn assert_golden<T>(message: &T, expected: &str)
where
    T: Message + Default + PartialEq + Debug,
{
    let bytes = message.encode_to_vec();
    assert_eq!(hex::encode(&bytes), expected);
    assert_eq!(&T::decode(bytes.as_slice()).expect("decode"), message);
}

fn broker_hello(worker_id: &str, available_slots: u32) -> WorkerHello {
    WorkerHello {
        worker_id: worker_id.into(),
        build_id: "build-1".into(),
        deployment: None,
        worker_instance_id: format!("instance-{worker_id}"),
        session_id: format!("session-{worker_id}"),
        contract_digest: "sha256:contract".into(),
        capabilities: BTreeSet::from([
            "stream-activation-v1".into(),
            "durable-worker-activation-v1".into(),
            "text".into(),
        ]),
        available_slots,
        queues: BTreeSet::from(["default".into()]),
        protocol_min: 1,
        protocol_max: 1,
        operator_manifests: vec![json!({
            "kind": "text.normalize",
            "name": "text.normalize",
            "version": "1",
            "packageId": "flektor",
            "packageVersion": "1",
            "inputSchema": {},
            "outputSchema": {},
            "schemaVersion": "1.0.0"
        })],
        workflow_manifests: vec![],
        ports: BTreeSet::from(["stateStore".into()]),
        draining: false,
        reconnect_manifest: vec![],
    }
}

fn activation_request(deadline_ms: u64) -> flektor_engine_v1::ActivateWorkloadRequest {
    flektor_engine_v1::ActivateWorkloadRequest {
        activation_id: "idempotency-1".into(),
        task: br##"{"kind":"operator"}"##.to_vec(),
        queue: "default".into(),
        worker_id: String::new(),
        deadline_ms,
        request_id: "request-1".into(),
        correlation_id: "correlation-1".into(),
        idempotency_key: "idempotency-1".into(),
        attempt: 1,
        manifest_digest: String::new(),
        required_capabilities: vec!["text".into()],
        required_ports: vec!["stateStore".into()],
    }
}

fn unix_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock")
        .as_millis() as u64
}

#[tokio::test]
async fn broker_enforces_the_single_activation_task_limit_at_ingress() {
    let arrange = (WorkerActivationBroker::new(), activation_request(0));

    let act = {
        let mut request = arrange.1;
        request.task = vec![0; MAX_ACTIVATION_TASK_BYTES];
        let exact_limit = arrange.0.activate(request).await;

        let mut request = activation_request(0);
        request.task = vec![0; MAX_ACTIVATION_TASK_BYTES + 1];
        let over_limit = arrange.0.activate(request).await;
        (exact_limit, over_limit)
    };

    assert_eq!(
        act.0
            .expect_err("an exact-limit request has no worker")
            .code(),
        tonic::Code::Unavailable
    );
    assert_eq!(
        act.1
            .expect_err("an over-limit request must be rejected")
            .code(),
        tonic::Code::ResourceExhausted
    );
}

#[tokio::test]
async fn broker_selects_a_compatible_worker_by_load_and_id() {
    let mut arrange = {
        let broker = WorkerActivationBroker::new();
        let worker_b = broker
            .register("worker-b".into(), broker_hello("worker-b", 1))
            .await
            .expect("worker b registration");
        let worker_a = broker
            .register("worker-a".into(), broker_hello("worker-a", 2))
            .await
            .expect("worker a registration");
        (broker, worker_a, worker_b)
    };

    let act = {
        let request = activation_request(0);
        let broker_task = tokio::spawn({
            let broker = arrange.0.clone();
            async move { broker.activate(request).await }
        });
        let command = arrange.1.recv().await.expect("worker command");
        let activation = match command {
            BrokerCommand::Activation(value) => value,
            BrokerCommand::Cancel { .. } => panic!("unexpected cancellation"),
        };
        let _ = arrange
            .0
            .complete(ActivationCompletion {
                activation_id: activation.activation_id.clone(),
                session_id: "session-worker-a".into(),
                lease_token: activation.lease_token.clone(),
                fence: activation.fence,
                outcome: ActivationOutcome::Succeeded(b"{\"ok\":true}".to_vec()),
            })
            .await;
        let result = broker_task.await.expect("broker task").expect("activation");
        (activation, result)
    };

    let assert = {
        let selected_by_result = act.1.result;
        let selected_by_lease = act.1.lease_token == act.0.lease_token;
        (selected_by_result, selected_by_lease)
    };

    assert_eq!(assert.0, b"{\"ok\":true}".to_vec());
    assert!(assert.1);
}

#[tokio::test]
async fn broker_rejects_workers_without_capacity_or_required_ports() {
    let mut arrange = {
        let broker = WorkerActivationBroker::new();
        let receiver = broker
            .register("worker-a".into(), broker_hello("worker-a", 1))
            .await
            .expect("worker registration");
        (broker, receiver)
    };

    let act = {
        arrange
            .0
            .heartbeat(
                "worker-a",
                "instance-worker-a",
                "session-worker-a",
                0,
                false,
                &[],
            )
            .await
            .expect("heartbeat");
        let mut request = activation_request(0);
        request.required_ports = vec!["blobStorePort".into()];
        arrange.0.activate(request).await
    };

    let assert = {
        let status = act.expect_err("incompatible worker must be rejected");
        let pending_command = arrange.1.try_recv();
        (status.code(), pending_command)
    };

    assert_eq!(assert.0, tonic::Code::Unavailable);
    assert!(assert.1.is_err());
}

#[tokio::test]
async fn broker_sends_cancel_when_activation_deadline_expires() {
    let mut arrange = {
        let broker = WorkerActivationBroker::new();
        let receiver = broker
            .register("worker-a".into(), broker_hello("worker-a", 1))
            .await
            .expect("worker registration");
        (broker, receiver)
    };

    let act = {
        let broker_task = tokio::spawn({
            let broker = arrange.0.clone();
            async move {
                broker
                    .activate(activation_request(unix_millis() + 25))
                    .await
            }
        });
        let activation = match arrange.1.recv().await.expect("activation command") {
            BrokerCommand::Activation(value) => value,
            BrokerCommand::Cancel { .. } => panic!("unexpected cancellation"),
        };
        let cancel = arrange.1.recv().await.expect("cancel command");
        let result = broker_task.await.expect("broker task");
        (activation, cancel, result)
    };

    let assert = match act.1 {
        BrokerCommand::Cancel {
            lease_token, fence, ..
        } => (lease_token, fence, act.0.lease_token.clone(), act.0.fence),
        BrokerCommand::Activation(_) => panic!("activation expected to be cancelled"),
    };

    assert_eq!(
        act.2.expect_err("deadline must fail").code(),
        tonic::Code::DeadlineExceeded
    );
    assert_eq!(assert.0, assert.2);
    assert_eq!(assert.1, assert.3);
}

#[tokio::test]
async fn broker_sends_cancel_when_activation_request_is_dropped() {
    let mut arrange = {
        let broker = WorkerActivationBroker::new();
        let receiver = broker
            .register("worker-a".into(), broker_hello("worker-a", 1))
            .await
            .expect("worker registration");
        (broker, receiver)
    };

    let act = {
        let task = tokio::spawn({
            let broker = arrange.0.clone();
            async move { broker.activate(activation_request(0)).await }
        });
        let activation = match arrange.1.recv().await.expect("activation command") {
            BrokerCommand::Activation(value) => value,
            BrokerCommand::Cancel { .. } => panic!("unexpected cancellation"),
        };
        task.abort();
        let cancel = TimeTimeout(Duration::from_secs(1), arrange.1.recv())
            .await
            .expect("cancellation timeout")
            .expect("cancel command");
        (activation, cancel)
    };

    let assert = match act.1 {
        BrokerCommand::Cancel {
            lease_token, fence, ..
        } => (lease_token, fence),
        BrokerCommand::Activation(_) => panic!("cancel command expected"),
    };

    assert_eq!(assert.0, act.0.lease_token);
    assert_eq!(assert.1, act.0.fence);
}

#[test]
fn trace_context_uses_metadata_when_the_message_is_empty() {
    let arrange = EngineTraceContext {
        traceparent: Some("00-metadata-parent-metadata-span-01".into()),
        tracestate: Some("vendor=metadata".into()),
        baggage: Some("tenant=acme".into()),
        random_seed: None,
        idempotency_key: None,
        request_fingerprint: None,
        principal_subject: None,
        principal_kind: None,
        principal_on_behalf_of: None,
        identity_token: Some("signed-token".into()),
        invocation_target: None,
    };

    let act = trace_context(
        String::new(),
        String::new(),
        String::new(),
        None,
        None,
        None,
        &arrange,
    )
    .expect("metadata context");
    let assert = (act.baggage, act.identity_token);

    assert_eq!(assert.0, Some("tenant=acme".into()));
    assert_eq!(assert.1, Some("signed-token".into()));
}

#[test]
fn trace_context_preserves_message_fields_without_metadata() {
    let arrange = EngineTraceContext::default();
    let act = trace_context(
        "message-parent".into(),
        "message-state".into(),
        "message-baggage".into(),
        None,
        None,
        None,
        &arrange,
    )
    .expect("message context");
    let assert = (act.traceparent, act.tracestate, act.baggage);

    assert_eq!(assert.0.as_deref(), Some("message-parent"));
    assert_eq!(assert.1.as_deref(), Some("message-state"));
    assert_eq!(assert.2.as_deref(), Some("message-baggage"));
}

#[test]
fn trace_context_prefers_message_values_per_field() {
    let arrange = EngineTraceContext {
        traceparent: Some("metadata-parent".into()),
        tracestate: Some("metadata-state".into()),
        baggage: Some("metadata-baggage".into()),
        random_seed: None,
        idempotency_key: None,
        request_fingerprint: None,
        principal_subject: None,
        principal_kind: None,
        principal_on_behalf_of: None,
        identity_token: None,
        invocation_target: None,
    };

    let act = trace_context(
        "message-parent".into(),
        String::new(),
        "message-baggage".into(),
        None,
        None,
        None,
        &arrange,
    )
    .expect("merged context");
    let assert = (act.traceparent, act.tracestate, act.baggage);

    assert_eq!(assert.0.as_deref(), Some("message-parent"));
    assert_eq!(assert.1.as_deref(), Some("metadata-state"));
    assert_eq!(assert.2.as_deref(), Some("message-baggage"));
}

#[test]
fn trace_context_carries_idempotency_identity() {
    let arrange = EngineTraceContext::default();
    let act = trace_context(
        String::new(),
        String::new(),
        String::new(),
        None,
        Some("request-42".into()),
        Some("sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into()),
        &arrange,
    )
    .expect("identity context");
    let assert = (act.idempotency_key, act.request_fingerprint);

    assert_eq!(assert.0.as_deref(), Some("request-42"));
    assert!(assert.1.is_some());
}

#[test]
fn trace_context_carries_the_canonical_invocation_target() {
    let arrange = EngineTraceContext::default();
    let act = trace_context_with_identity(TraceContextInput {
        traceparent: String::new(),
        tracestate: String::new(),
        baggage: String::new(),
        random_seed: None,
        idempotency_key: None,
        request_fingerprint: None,
        principal_subject: None,
        principal_kind: None,
        principal_on_behalf_of: None,
        identity_token: None,
        invocation_target: Some("workflow:checkout@1.2.0".into()),
        metadata: &arrange,
    })
    .expect("target context");
    let assert = act.invocation_target;

    assert_eq!(assert.as_deref(), Some("workflow:checkout@1.2.0"));
}

#[test]
fn trace_context_carries_principal_and_typed_baggage() {
    let arrange = EngineTraceContext::default();
    let act = trace_context_with_identity(TraceContextInput {
        traceparent: String::new(),
        tracestate: String::new(),
        baggage: "tenant=acme,region=ar".into(),
        random_seed: None,
        idempotency_key: None,
        request_fingerprint: None,
        principal_subject: Some("user-42".into()),
        principal_kind: Some("user".into()),
        principal_on_behalf_of: Some("admin-7".into()),
        identity_token: None,
        invocation_target: None,
        metadata: &arrange,
    })
    .expect("identity context");

    let assert = {
        let identity = act.unverified_identity();
        let (baggage, dropped) = act.baggage_values();
        (
            identity.subject,
            identity.on_behalf_of,
            dropped,
            baggage.get("tenant").map(str::to_owned),
            baggage.get("region").map(str::to_owned),
        )
    };

    assert_eq!(assert.0.as_deref(), Some("user-42"));
    assert_eq!(assert.1.as_deref(), Some("admin-7"));
    assert!(assert.2.is_empty());
    assert_eq!(assert.3.as_deref(), Some("acme"));
    assert_eq!(assert.4.as_deref(), Some("ar"));
}

#[test]
fn trace_context_is_none_without_a_message_or_metadata_value() {
    let arrange = EngineTraceContext::default();
    let act = trace_context(
        String::new(),
        String::new(),
        String::new(),
        None,
        None,
        None,
        &arrange,
    );
    let assert = act.is_none();

    assert!(assert);
}

#[test]
fn identity_fields_are_unverified_until_the_host_authenticator_accepts_them() {
    let arrange = EngineTraceContext {
        principal_subject: Some("forged-user".into()),
        principal_kind: Some("user".into()),
        identity_token: Some("forged-token".into()),
        ..Default::default()
    };

    let act = arrange.unverified_identity();
    let assert = (act.subject, act.token);

    assert_eq!(assert.0.as_deref(), Some("forged-user"));
    assert_eq!(assert.1.as_deref(), Some("forged-token"));
}

#[test]
fn non_loopback_listener_requires_authentication() {
    let arrange = (
        "127.0.0.1:4000".parse().unwrap(),
        "0.0.0.0:4000".parse().unwrap(),
    );
    let act = (
        validate_listener(arrange.0, false),
        validate_listener(arrange.1, false),
        validate_listener(arrange.1, true),
    );
    let assert = (act.0.is_ok(), act.1.is_err(), act.2.is_ok());

    assert!(assert.0);
    assert!(assert.1);
    assert!(assert.2);
}

#[test]
fn non_loopback_error_names_the_external_tls_requirement() {
    // Arrange
    let address = "0.0.0.0:4000".parse().expect("listener address");

    // Act
    let error = validate_listener(address, false).expect_err("authentication is required");
    let message = error.to_string();

    // Assert
    assert!(message.contains("TLS terminated by an external component"));
}

#[test]
fn metadata_trace_context_discards_blank_and_non_ascii_values() {
    let mut headers = CodegenHttpHeaderMap::new();
    headers.insert("traceparent", CodegenHttpHeaderValue::from_static("   "));
    headers.insert(
        "tracestate",
        CodegenHttpHeaderValue::from_static("vendor=1"),
    );
    headers.insert(
        "baggage",
        CodegenHttpHeaderValue::from_bytes(b"\xff").expect("HTTP permits opaque metadata bytes"),
    );
    let arrange = MetadataMap::from_headers(headers);
    let act = metadata_trace_context(&arrange);
    let assert = (act.traceparent, act.tracestate, act.baggage);

    assert_eq!(assert.0, None);
    assert_eq!(assert.1.as_deref(), Some("vendor=1"));
    assert_eq!(assert.2, None);
}

#[test]
fn metadata_trace_context_accepts_bearer_authorization_as_identity_token() {
    let mut arrange = MetadataMap::new();
    arrange.insert(
        "authorization",
        "Bearer internal-engine-token".parse().unwrap(),
    );

    let act = metadata_trace_context(&arrange);

    assert_eq!(act.identity_token.as_deref(), Some("internal-engine-token"));
}

#[test]
fn protobuf_messages_have_stable_wire_goldens() {
    let arrange = ();
    let act = {
        let mut checked = 0;
        assert_golden(
            &flektor_engine_v1::InvokeRequest {
                operation: "Echo".into(),
                request: vec![1, 2],
                ..Default::default()
            },
            "0a044563686f12020102",
        );
        checked += 1;
        assert_golden(
            &flektor_engine_v1::InvokeResponse {
                outcome: Some(flektor_engine_v1::invoke_response::Outcome::Response(vec![
                    3,
                ])),
            },
            "0a0103",
        );
        checked += 1;
        assert_golden(
            &flektor_engine_v1::WireRequest {
                request_id: "one".into(),
                operation: "Echo".into(),
                request: vec![4],
                ..Default::default()
            },
            "0a036f6e6512044563686f1a0104",
        );
        checked += 1;
        assert_golden(
            &flektor_engine_v1::WireResult {
                request_id: "one".into(),
                outcome: Some(flektor_engine_v1::wire_result::Outcome::Response(vec![4])),
            },
            "0a036f6e65120104",
        );
        assert_golden(
            &flektor_engine_v1::InvokeBatchRequest {
                requests: vec![flektor_engine_v1::WireRequest {
                    request_id: "one".into(),
                    operation: "Echo".into(),
                    request: vec![4],
                    ..Default::default()
                }],
            },
            "0a0e0a036f6e6512044563686f1a0104",
        );
        assert_golden(
            &flektor_engine_v1::InvokeBatchResponse {
                results: vec![flektor_engine_v1::WireResult {
                    request_id: "one".into(),
                    outcome: Some(flektor_engine_v1::wire_result::Outcome::Response(vec![4])),
                }],
            },
            "0a080a036f6e65120104",
        );
        assert_golden(
            &flektor_engine_v1::StreamRequest {
                operation: "Echo".into(),
                request: vec![4],
                stream_id: "s".into(),
                ..Default::default()
            },
            "0a044563686f1201041a0173",
        );
        assert_golden(
            &StreamChunk {
                sequence: 7,
                outcome: Some(flektor_engine_v1::stream_chunk::Outcome::Payload(vec![4])),
                r#final: true,
                stream_id: "s".into(),
                checksum: "x".into(),
            },
            "080712010418012201732a0178",
        );
        assert_golden(&flektor_engine_v1::CapabilitiesRequest {}, "");
        assert_golden(&flektor_engine_v1::HealthRequest {}, "");
        assert_golden(
            &flektor_engine_v1::HealthResponse {
                status: "ok".into(),
                version: "1".into(),
                message: "m".into(),
            },
            "0a026f6b1201311a016d",
        );
        checked += 1;
        assert_golden(
            &flektor_engine_v1::EngineCapabilities {
                protocol: "p".into(),
                version: "v".into(),
                features: vec!["f".into()],
                operators: vec!["r".into()],
                operations: vec!["o".into()],
                ports: vec!["t".into()],
                modules: vec!["m".into()],
            },
            "0a01701201761a01662201722a016f3201743a016d",
        );
        checked += 1;
        checked
    };
    let assert = (arrange, act);

    assert_eq!(assert.1, 5);
}

#[test]
fn stream_sequence_may_start_at_any_value_but_must_be_contiguous() {
    let arrange = (
        EngineStreamChunk {
            stream_id: Some("stream".into()),
            sequence: 7,
            payload: vec![1],
            final_chunk: false,
            checksum: None,
            error: None,
        },
        EngineStreamChunk {
            stream_id: Some("stream".into()),
            sequence: 9,
            payload: vec![1],
            final_chunk: true,
            checksum: None,
            error: None,
        },
    );
    let act = {
        let (_, next) = validate_stream_chunk(arrange.0, None).expect("first chunk");
        let error = validate_stream_chunk(arrange.1, Some(next)).expect_err("gap must be rejected");
        (next, error)
    };
    let assert = (act.0, act.1.code());

    assert_eq!(assert.0, 8);
    assert_eq!(assert.1, tonic::Code::Internal);
}

#[test]
fn stream_chunk_limit_is_enforced_before_encoding() {
    let arrange = EngineStreamChunk {
        stream_id: None,
        sequence: 0,
        payload: vec![0; MAX_STREAM_CHUNK_BYTES + 1],
        final_chunk: true,
        checksum: None,
        error: None,
    };

    let act = validate_stream_chunk(arrange, None);
    let assert = act.expect_err("oversized chunk must be rejected");

    assert_eq!(assert.code(), tonic::Code::Internal);
}

#[test]
fn stream_checksum_is_verified_when_present() {
    let arrange = {
        let valid_chunk = EngineStreamChunk {
            stream_id: None,
            sequence: 0,
            payload: b"payload".to_vec(),
            final_chunk: true,
            checksum: Some(
                "sha256:239f59ed55e737c77147cf55ad0c1b030b6d7ee748a7426952f9b852d5a935e5".into(),
            ),
            error: None,
        };
        let invalid_chunk = EngineStreamChunk {
            checksum: Some("sha256:deadbeef".into()),
            ..valid_chunk.clone()
        };
        (valid_chunk, invalid_chunk)
    };
    let act = (
        validate_stream_chunk(arrange.0, None),
        validate_stream_chunk(arrange.1, None),
    );
    let assert = (
        act.0.is_ok(),
        act.1.expect_err("a corrupted checksum must be rejected"),
    );

    assert!(assert.0);
    assert_eq!(assert.1.code(), tonic::Code::Internal);
}

#[test]
fn stream_finality_and_error_payloads_are_validated() {
    let arrange = {
        let error_chunk = EngineStreamChunk {
            stream_id: None,
            sequence: 0,
            payload: vec![1],
            final_chunk: false,
            checksum: None,
            error: Some("dispatcher failed".into()),
        };
        let final_chunk = EngineStreamChunk {
            final_chunk: true,
            error: None,
            ..error_chunk.clone()
        };
        (error_chunk, final_chunk)
    };
    let act = (
        validate_stream_chunk(arrange.0, None)
            .expect("stream errors must cross the wire as an ErrorEnvelope"),
        validate_stream_chunk(arrange.1, None).expect("final chunk"),
    );
    let assert = (
        act.0.0.r#final,
        matches!(
            &act.0.0.outcome,
            Some(flektor_engine_v1::stream_chunk::Outcome::Error(envelope))
                if envelope.code == "INTERNAL" && envelope.message == "dispatcher failed"
        ),
        act.1.0.r#final,
    );

    assert!(assert.0);
    assert!(assert.1);
    assert!(assert.2);
}

#[test]
fn shared_worker_protocol_fixture_covers_the_fenced_lifecycle() {
    // Arrange
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../resources/contract-fixtures/worker-protocol.json"
    ))
    .expect("worker protocol fixture is valid JSON");
    let frames = &fixture["frames"];

    // Act
    let lifecycle = fixture["lifecycle"]
        .as_array()
        .expect("lifecycle is an array");
    let activation_fence = frames["activation"]["fence"]
        .as_i64()
        .expect("activation fence is numeric");
    let stale_fence = frames["staleStream"]["fence"]
        .as_i64()
        .expect("stale fence is numeric");

    // Assert
    assert_eq!(
        lifecycle,
        &[
            "hello",
            "activation",
            "receipt",
            "flowControl",
            "heartbeat",
            "completion",
            "goodbye"
        ]
    );
    assert_eq!(
        frames["hello"]["reconnectManifest"][0],
        fixture["reconnect"]["retainedLease"]
    );
    assert_eq!(frames["activation"]["task"], "dGFzaw==");
    assert_eq!(frames["receipt"]["accepted"], true);
    assert_eq!(frames["flowControl"]["availableSlots"], 1);
    assert_eq!(frames["completion"]["fence"], activation_fence);
    assert_eq!(
        frames["heartbeat"]["activeLeases"][0]["fence"],
        activation_fence
    );
    assert_eq!(frames["cancel"]["fence"], activation_fence);
    assert!(stale_fence < activation_fence);
    assert_eq!(frames["goodbye"]["reason"], "closed");
}

#[test]
fn worker_frames_round_trip_hello_commands_and_events() {
    // Arrange
    let arrange = (
        flektor_engine_v1::WorkerActivationFrame {
            payload: Some(WorkerFramePayload::Hello(flektor_engine_v1::WorkerHello {
                worker_id: "worker-1".into(),
                build_id: "build-1".into(),
                deployment: None,
                worker_instance_id: "instance-worker-1".into(),
                session_id: "session-worker-1".into(),
                contract_digest: "sha256:contract".into(),
                capabilities: vec![
                    "stream-activation-v1".into(),
                    "durable-worker-activation-v1".into(),
                ],
                available_slots: 2,
                queues: vec!["payments".into()],
                protocol_min: 1,
                protocol_max: 1,
                operator_manifests_json: vec![],
                workflow_manifests_json: vec![],
                ports: vec![],
                draining: false,
                reconnect_manifest: vec![],
            })),
        },
        flektor_engine_v1::WorkerActivationFrame {
            payload: Some(WorkerFramePayload::Completion(
                flektor_engine_v1::ActivationCompletion {
                    activation_id: "activation-1".into(),
                    session_id: "session-worker-1".into(),
                    lease_token: "lease-1".into(),
                    fence: 9,
                    result: vec![1, 2],
                    error: None,
                },
            )),
        },
        WorkerActivationEvent::Receipt(ActivationReceipt {
            activation_id: "activation-1".into(),
            session_id: "session-worker-1".into(),
            lease_token: "lease-1".into(),
            fence: 9,
            accepted: false,
            error: Some(Box::new(FlektorError::new(
                ErrorCode::FencingTokenStale,
                ErrorPhase::Dispatch,
                "stale fence",
            ))),
        }),
    );

    // Act
    let act = (
        worker_hello_from_proto(arrange.0).expect("hello converts"),
        worker_command_from_proto(arrange.1).expect("completion converts"),
        worker_event_to_proto(arrange.2),
    );

    // Assert
    let assert = (
        act.0.supports_stream_activation(),
        act.0.queues,
        matches!(
            act.1,
            WorkerActivationCommand::Completion(ActivationCompletion {
                fence: 9,
                ref lease_token,
                ..
            }) if lease_token == "lease-1"
        ),
        matches!(
            act.2.payload,
            Some(WorkerFramePayload::Receipt(flektor_engine_v1::ActivationReceipt {
                ref lease_token,
                accepted: false,
                error: Some(_),
                ..
            })) if lease_token == "lease-1"
        ),
    );

    assert!(assert.0);
    assert!(act.0.deployment.is_none());
    assert_eq!(assert.1, BTreeSet::from(["payments".into()]));
    assert!(assert.2);
    assert!(assert.3);
}

#[test]
fn worker_frames_reject_invalid_initial_and_duplicate_hello_values() {
    let arrange = (
        flektor_engine_v1::WorkerActivationFrame {
            payload: Some(WorkerFramePayload::FlowControl(
                flektor_engine_v1::FlowControl { available_slots: 1 },
            )),
        },
        flektor_engine_v1::WorkerActivationFrame {
            payload: Some(WorkerFramePayload::Hello(flektor_engine_v1::WorkerHello {
                worker_id: "worker-1".into(),
                build_id: "build-1".into(),
                deployment: None,
                worker_instance_id: String::new(),
                session_id: String::new(),
                contract_digest: String::new(),
                capabilities: vec!["stream-activation-v1".into(); 2],
                available_slots: 1,
                queues: vec![],
                protocol_min: 1,
                protocol_max: 1,
                operator_manifests_json: vec![],
                workflow_manifests_json: vec![],
                ports: vec![],
                draining: false,
                reconnect_manifest: vec![],
            })),
        },
    );
    let act = (
        worker_hello_from_proto(arrange.0),
        worker_hello_from_proto(arrange.1),
    );
    let assert = (
        act.0
            .expect_err("flow control cannot open a worker stream")
            .code(),
        act.1
            .expect_err("duplicate capabilities must be rejected")
            .code(),
    );

    assert_eq!(assert.0, tonic::Code::InvalidArgument);
    assert_eq!(assert.1, tonic::Code::InvalidArgument);
}

#[test]
fn durable_worker_hello_requires_the_engine_contract_digest() {
    let arrange = broker_hello("worker-1", 1);

    let act = (
        validate_worker_contract_digest(&arrange, None),
        validate_worker_contract_digest(&arrange, Some("sha256:other")),
        validate_worker_contract_digest(&arrange, Some("SHA256:CONTRACT")),
    );

    assert_eq!(
        act.0.expect_err("engine digest is required").code(),
        tonic::Code::FailedPrecondition
    );
    assert_eq!(
        act.1.expect_err("different digest is rejected").code(),
        tonic::Code::FailedPrecondition
    );
    assert!(act.2.is_ok());
}

#[test]
fn contract_negotiation_accepts_own_and_listed_digests_only() {
    // Arrange
    let current = format!("sha256:{}", "a".repeat(64));
    let listed = format!("sha256:{}", "b".repeat(64));
    let unlisted = format!("sha256:{}", "c".repeat(64));
    let compatible = [listed.as_str()];

    // Act
    let own_result = negotiate_contract_digest(&current, &current, &[]);
    let listed_result = negotiate_contract_digest(&listed, &current, &compatible);
    let unlisted_result = negotiate_contract_digest(&unlisted, &current, &compatible);

    // Assert
    assert_eq!(own_result, Some(current.as_str()));
    assert_eq!(listed_result, Some(listed.as_str()));
    assert_eq!(unlisted_result, None);
}

fn unrelated_contract_digest() -> String {
    format!("sha256:{}", "c".repeat(64))
}

fn custom_contract_digest() -> String {
    format!("sha256:{}", "a".repeat(64))
}

fn negotiate_request(contract_digest: &str) -> flektor_engine_v1::NegotiateRequest {
    flektor_engine_v1::NegotiateRequest {
        client_min_version: 1,
        client_max_version: 1,
        capabilities: Vec::new(),
        handshake: true,
        contract_digest: contract_digest.into(),
        product_version: "1.0.0".into(),
        error_contract_version: "1.0.0".into(),
    }
}

async fn negotiate_with_host(
    host_digest: &str,
    request: flektor_engine_v1::NegotiateRequest,
) -> Result<String, tonic::Status> {
    EngineGrpcService::new(Arc::new(TestDispatcher))
        .with_contract_digest(host_digest)
        .expect("valid Host digest")
        .negotiate(Request::new(request))
        .await
        .map(|response| response.into_inner().contract_digest)
}

fn negotiation_reason(status: &tonic::Status) -> String {
    NegotiationErrorInfo::from_status(status)
        .expect("typed negotiation error")
        .reason
}

#[tokio::test]
async fn built_in_host_negotiates_own_and_listed_digests_and_rejects_unrelated_peers() {
    // Arrange
    let accepted = iter::once(CONTRACT_DIGEST).chain(COMPATIBLE_CONTRACT_DIGESTS.to_vec());
    let unrelated = unrelated_contract_digest();

    for peer in accepted {
        // Act
        let negotiated = negotiate_with_host(CONTRACT_DIGEST, negotiate_request(peer)).await;

        // Assert
        assert_eq!(negotiated.expect("own or listed digest"), peer);
    }

    // Act
    let status = negotiate_with_host(CONTRACT_DIGEST, negotiate_request(&unrelated))
        .await
        .expect_err("unrelated digest");

    // Assert
    assert_eq!(status.code(), tonic::Code::FailedPrecondition);
    assert_eq!(negotiation_reason(&status), "CONTRACT_DIGEST_MISMATCH");
}

#[tokio::test]
async fn built_in_host_negotiates_the_digest_of_0_1_1_peers() {
    // Arrange
    const RELEASE_0_1_1_DIGEST: &str =
        "sha256:acf8d8bee9ce5df67650af10f56f340ef6220c6c3669be0e919511ef8fb6d1b4";

    // Act
    let negotiated =
        negotiate_with_host(CONTRACT_DIGEST, negotiate_request(RELEASE_0_1_1_DIGEST)).await;

    // Assert
    assert!(COMPATIBLE_CONTRACT_DIGESTS.contains(&RELEASE_0_1_1_DIGEST));
    assert_eq!(negotiated.expect("0.1.1 digest"), RELEASE_0_1_1_DIGEST);
}

#[tokio::test]
async fn release_compatibility_fixture_covers_both_directions_workers_and_minor_rejection() {
    // Arrange
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../resources/contract-fixtures/release-compatibility-0.2.0.json"
    ))
    .expect("release compatibility fixture is valid JSON");
    assert_eq!(fixture["host"]["contractDigest"], CONTRACT_DIGEST);

    // Act and assert
    let previous_host = &fixture["previousHost"];
    let current_client = &fixture["currentClient"];
    assert_eq!(current_client["expected"].as_str(), Some("accepted"));
    assert_eq!(
        previous_host["contractVersion"], current_client["contractVersion"],
        "the previous Host and current client retain the same contract version"
    );
    let reverse_negotiated = negotiate_with_host(
        previous_host["contractDigest"]
            .as_str()
            .expect("previous Host digest is present"),
        negotiate_request(
            current_client["contractDigest"]
                .as_str()
                .expect("current client digest is present"),
        ),
    )
    .await
    .expect("current client should negotiate with the previous Host");
    assert_eq!(
        reverse_negotiated,
        current_client["contractDigest"]
            .as_str()
            .expect("current client digest is present")
    );
    let clients = fixture["previousClients"]
        .as_array()
        .expect("previous clients are an array");

    // Act and assert
    for client in clients {
        let sdk = client["sdk"].as_str().expect("SDK name is present");
        let package_version = client["packageVersion"]
            .as_str()
            .expect("SDK package version is present");
        let digest = client["contractDigest"]
            .as_str()
            .expect("client contract digest is present");
        let mut request = negotiate_request(digest);
        request.product_version = client["contractVersion"]
            .as_str()
            .expect("client contract version is present")
            .into();
        let negotiated = negotiate_with_host(CONTRACT_DIGEST, request)
            .await
            .unwrap_or_else(|error| {
                panic!("{sdk} {package_version} client should negotiate: {error}")
            });
        assert_eq!(client["expected"].as_str(), Some("accepted"));
        assert_eq!(
            negotiated, digest,
            "{sdk} client keeps its own compatible digest"
        );
    }

    for previous_worker in fixture["previousDurableWorkers"]
        .as_array()
        .expect("previous workers are an array")
    {
        let package_version = previous_worker["packageVersion"]
            .as_str()
            .expect("worker package version is present");
        assert_eq!(
            previous_worker["durableActivation"].as_bool(),
            Some(true),
            "worker {package_version} is checking durable activation"
        );
        let worker_id = format!("worker-release-{}", package_version.replace('.', "-"));
        let mut worker = broker_hello(&worker_id, 1);
        worker.contract_digest = previous_worker["contractDigest"]
            .as_str()
            .expect("previous worker digest is present")
            .into();
        let worker_error = validate_worker_contract_digest(&worker, Some(CONTRACT_DIGEST))
            .expect_err("durable activation requires the exact Host digest");
        assert_eq!(
            previous_worker["expected"].as_str(),
            Some("rejected"),
            "worker {package_version} remains explicitly incompatible"
        );
        assert_eq!(
            negotiation_reason(&worker_error),
            previous_worker["reason"]
                .as_str()
                .expect("worker rejection reason is present")
        );
    }

    let minor = &fixture["incompatibleMinor"];
    let minor_error = validate_product_version(
        minor["clientContractVersion"]
            .as_str()
            .expect("incompatible client version is present"),
        minor["hostContractVersion"]
            .as_str()
            .expect("Host contract version is present"),
    )
    .expect_err("an incompatible contract minor must be rejected");
    assert_eq!(
        negotiation_reason(&minor_error),
        minor["reason"]
            .as_str()
            .expect("minor rejection reason is present")
    );
}

#[tokio::test]
async fn custom_digest_host_negotiates_only_its_own_digest() {
    // Arrange
    let host = custom_contract_digest();
    let unrelated = unrelated_contract_digest();
    let rejected = [unrelated.as_str(), CONTRACT_DIGEST]
        .into_iter()
        .chain(COMPATIBLE_CONTRACT_DIGESTS.to_vec());

    // Act
    let own = negotiate_with_host(&host, negotiate_request(&host)).await;

    // Assert
    assert_eq!(own.expect("own digest"), host);
    for peer in rejected {
        let status = negotiate_with_host(&host, negotiate_request(peer))
            .await
            .expect_err("only exact equality applies");
        assert_eq!(negotiation_reason(&status), "CONTRACT_DIGEST_MISMATCH");
    }
}

#[tokio::test]
async fn accepted_digests_still_require_matching_product_and_error_catalog_versions() {
    // Arrange
    let custom = custom_contract_digest();
    let peers = iter::once((CONTRACT_DIGEST, CONTRACT_DIGEST))
        .chain(
            COMPATIBLE_CONTRACT_DIGESTS
                .iter()
                .map(|listed| (CONTRACT_DIGEST, *listed)),
        )
        .chain(iter::once((custom.as_str(), custom.as_str())));

    for (host, peer) in peers {
        let mut other_product = negotiate_request(peer);
        other_product.product_version = "1.1.0".into();
        let mut other_catalog = negotiate_request(peer);
        other_catalog.error_contract_version = "2.0.0".into();

        // Act
        let product = negotiate_with_host(host, other_product)
            .await
            .expect_err("product minor mismatch");
        let catalog = negotiate_with_host(host, other_catalog)
            .await
            .expect_err("error catalog mismatch");

        // Assert
        assert_eq!(negotiation_reason(&product), "MINOR_VERSION_MISMATCH");
        assert_eq!(
            negotiation_reason(&catalog),
            "ERROR_CATALOG_VERSION_MISMATCH"
        );
    }
}

#[test]
fn durable_activation_stream_rejects_a_listed_digest() {
    for listed in COMPATIBLE_CONTRACT_DIGESTS {
        // Arrange
        let mut hello = broker_hello("worker-listed", 1);
        hello.contract_digest = (*listed).into();

        // Act
        let status = validate_worker_contract_digest(&hello, Some(CONTRACT_DIGEST))
            .expect_err("the activation stream applies exact equality");

        // Assert
        assert_eq!(negotiation_reason(&status), "CONTRACT_DIGEST_MISMATCH");
    }
}

#[test]
fn activation_error_round_trip_preserves_typed_fields() {
    // Arrange
    let error = FlektorError::new(
        ErrorCode::FencingTokenStale,
        ErrorPhase::Dispatch,
        "stale activation fence",
    )
    .with_node("worker-node")
    .with_details(vec![json!({"fence": 7})])
    .with_correlation_id("corr-1");

    // Act
    let decoded = error_from_proto(error_envelope(error.clone())).expect("typed error");

    // Assert
    assert_eq!(decoded, error);
}

#[test]
fn activation_boundaries_reject_contradictory_and_unknown_current_errors() {
    // Arrange
    let error = error_envelope(FlektorError::new(
        ErrorCode::FencingTokenStale,
        ErrorPhase::Dispatch,
        "stale",
    ));
    let contradictory = flektor_engine_v1::WorkerActivationFrame {
        payload: Some(WorkerFramePayload::Completion(
            flektor_engine_v1::ActivationCompletion {
                activation_id: "activation-1".into(),
                session_id: "session-1".into(),
                lease_token: "lease-1".into(),
                fence: 1,
                result: vec![1],
                error: Some(error.clone()),
            },
        )),
    };
    let unknown = flektor_engine_v1::ErrorEnvelope {
        code: "FUTURE_CODE".into(),
        phase: "dispatch".into(),
        message: "future".into(),
        retryable: false,
        terminal: true,
        node: None,
        typed_details_json: "[]".into(),
        error_contract_version: "0.9.0".into(),
        correlation_id: None,
        scope: "engine".into(),
        category: "unknown".into(),
        pausable: Some(false),
        origin_namespace: None,
        origin_code: None,
    };
    let mut invalid_scope = error.clone();
    invalid_scope.scope = "connector".into();
    let mut missing_category = error.clone();
    missing_category.category.clear();
    let mut missing_pausable = error;
    missing_pausable.pausable = None;

    // Act
    let contradictory_result = worker_command_from_proto(contradictory);
    let unknown_result = error_from_proto(unknown);
    let invalid_scope_result = error_from_proto(invalid_scope);
    let missing_category_result = error_from_proto(missing_category);
    let missing_pausable_result = error_from_proto(missing_pausable);

    // Assert
    assert!(contradictory_result.is_err());
    assert!(unknown_result.is_err());
    assert!(invalid_scope_result.is_err());
    assert!(missing_category_result.is_err());
    assert!(missing_pausable_result.is_err());
}

#[test]
fn unknown_activation_error_preserves_identity_and_uses_safe_classification() {
    // Arrange
    let future = flektor_engine_v1::ErrorEnvelope {
        code: "FUTURE_CODE".into(),
        phase: "future_phase".into(),
        message: "future failure".into(),
        retryable: false,
        terminal: false,
        node: Some("node-1".into()),
        typed_details_json: "{\"future\":true}".into(),
        error_contract_version: "1.0.0".into(),
        correlation_id: Some("corr-2".into()),
        scope: "engine".into(),
        category: "unknown".into(),
        pausable: Some(false),
        origin_namespace: None,
        origin_code: None,
    };

    // Act
    let decoded = error_from_proto(future).expect("compatible newer error");

    // Assert
    assert_eq!(decoded.code, ErrorCode::Internal);
    assert_eq!(decoded.phase, ErrorPhase::Dispatch);
    assert_eq!(decoded.node.as_deref(), Some("node-1"));
    assert_eq!(decoded.correlation_id.as_deref(), Some("corr-2"));
    assert_eq!(decoded.scope, "engine");
    assert_eq!(decoded.code_str(), "FUTURE_CODE");
    assert_eq!(decoded.category, "unknown");
    assert!(!decoded.retryable && !decoded.terminal && !decoded.pausable);
    assert_eq!(decoded.details["future"], true);
    let encoded = error_envelope(decoded);
    assert_eq!(encoded.code, "FUTURE_CODE");
}

#[test]
fn sdk_operation_errors_cannot_become_durable_worker_results() {
    // Arrange
    let sdk_error: FlektorError = serde_json::from_value(json!({
        "scope": "sdk",
        "code": "INTERNAL",
        "category": "internal",
        "phase": "dispatch",
        "message": "worker transport failed",
        "retryable": false,
        "terminal": true,
        "pausable": false,
        "contractVersion": "1.0.0"
    }))
    .expect("catalogued sdk error");
    let completion = flektor_engine_v1::WorkerActivationFrame {
        payload: Some(WorkerFramePayload::Completion(
            flektor_engine_v1::ActivationCompletion {
                activation_id: "activation-1".into(),
                session_id: "session-1".into(),
                lease_token: "lease-1".into(),
                fence: 1,
                result: Vec::new(),
                error: Some(error_envelope(sdk_error)),
            },
        )),
    };

    // Act
    let result = worker_command_from_proto(completion);

    // Assert
    assert!(result.is_err());
}

#[test]
fn error_envelope_roundtrip_preserves_origin_and_rejects_catalog_mismatch() {
    // Arrange
    let provider_error = FlektorError::new(
        ErrorCode::Internal,
        ErrorPhase::NodeRun,
        "provider failed safely",
    )
    .with_origin(ErrorOrigin {
        namespace: "connector.sql".into(),
        code: "FLEKTOR.SQL.CONNECTION_TIMEOUT".into(),
    });
    let wire = error_envelope(provider_error.clone());
    let mut contradictory = wire.clone();
    contradictory.category = "validation".into();

    // Act
    let decoded = error_from_proto(wire).expect("complete error envelope");
    let rejected = error_from_proto(contradictory);

    // Assert
    assert_eq!(decoded, provider_error);
    assert!(rejected.is_err());
}

#[test]
fn duplex_stream_commands_and_events_have_stable_wire_mapping() {
    let arrange = (
        flektor_engine_v1::StreamCommand {
            command: Some(flektor_engine_v1::stream_command::Command::Ack(Box::new(
                flektor_engine_v1::StreamAck { sequence: 7 },
            ))),
        },
        EngineStreamEvent::Item(EngineStreamChunk {
            stream_id: Some("stream-1".into()),
            sequence: 7,
            payload: b"payload".to_vec(),
            final_chunk: true,
            checksum: Some("sha256:abc".into()),
            error: None,
        }),
    );
    let act = {
        let command = decode_stream_command(arrange.0).expect("ack command");
        let event = stream_event_to_proto(arrange.1);
        let Some(flektor_engine_v1::stream_event::Event::Item(item)) = event.event else {
            panic!("expected stream item");
        };
        (command, item)
    };
    let assert = (
        matches!(act.0, EngineStreamCommand::Ack(7)),
        act.1.stream_id,
        act.1.sequence,
        act.1.r#final,
        act.1.payload,
    );

    assert!(assert.0);
    assert_eq!(assert.1, "stream-1");
    assert_eq!(assert.2, 7);
    assert!(assert.3);
    assert_eq!(assert.4, b"payload");
}

struct TestDispatcher;

#[async_trait::async_trait]
impl EngineDispatcher for TestDispatcher {
    async fn invoke(&self, _operation: &str, request: &[u8]) -> Result<Vec<u8>, String> {
        Ok(request.to_vec())
    }

    async fn capabilities(&self) -> EngineCapabilities {
        EngineCapabilities {
            protocol: "flektor.engine.v1".into(),
            version: "1.0.0".into(),
            features: vec!["test".into()],
            operators: vec!["echo".into()],
            control_nodes: Vec::new(),
            operations: vec!["invoke".into()],
            ports: vec!["state".into()],
            modules: vec!["test".into()],
        }
    }
}

struct PendingStreamDispatcher(TestDispatcher);

#[async_trait::async_trait]
impl EngineDispatcher for PendingStreamDispatcher {
    async fn invoke(&self, operation: &str, request: &[u8]) -> Result<Vec<u8>, String> {
        self.0.invoke(operation, request).await
    }

    async fn stream(&self, _request: EngineStreamRequest) -> Result<EngineStream, String> {
        Ok(Box::pin(stream::pending()))
    }

    async fn capabilities(&self) -> EngineCapabilities {
        self.0.capabilities().await
    }
}

#[tokio::test]
async fn configured_server_stream_limit_rejects_an_excess_worker_stream() {
    // Arrange
    let service = EngineGrpcService::new(Arc::new(PendingStreamDispatcher(TestDispatcher)))
        .with_server_limits(ServerLimitsConfig {
            max_concurrent_streams: 1,
            ..ServerLimitsConfig::default()
        });
    let request = || {
        Request::new(flektor_engine_v1::StreamRequest {
            operation: "operation".into(),
            ..Default::default()
        })
    };

    // Act
    let first = service.stream(request()).await.expect("first stream");
    let second = service.stream(request()).await;

    // Assert
    assert!(matches!(
        second,
        Err(status) if status.code() == tonic::Code::ResourceExhausted
    ));
    drop(first);
}

struct RejectingVerifier;

#[async_trait::async_trait]
impl RequestIdentityVerifier for RejectingVerifier {
    async fn verify(
        &self,
        _token: &str,
        _expected_audience: &str,
        _now: chrono::DateTime<chrono::Utc>,
    ) -> Result<VerifiedIdentity, IdentityError> {
        Err(IdentityError::MissingToken)
    }
}

struct AcceptingAuthenticator;

#[async_trait::async_trait]
impl EngineAuthenticator for AcceptingAuthenticator {
    async fn authenticate(&self, _request: &RequestMetadata) -> Result<VerifiedIdentity, String> {
        Ok(VerifiedIdentity {
            principal: Principal {
                subject: "subject-1".into(),
                kind: PrincipalKind::Service,
                on_behalf_of: Some("operator-1".into()),
            },
            issuer: "issuer".into(),
            key_id: "key".into(),
            expires_at: chrono::Utc::now(),
        })
    }
}

struct RejectingEngineAuthenticator;

#[async_trait::async_trait]
impl EngineAuthenticator for RejectingEngineAuthenticator {
    async fn authenticate(&self, _request: &RequestMetadata) -> Result<VerifiedIdentity, String> {
        Err("rejected".into())
    }
}

#[tokio::test]
async fn worker_activation_authenticates_before_polling_the_hello_frame() {
    let service = EngineGrpcService::with_authenticator(
        Arc::new(TestDispatcher),
        Arc::new(RejectingEngineAuthenticator),
    );
    let polled = Arc::new(AtomicUsize::new(0));
    let poll_counter = Arc::clone(&polled);
    let mut inbound = Box::pin(stream::poll_fn(move |_context| {
        poll_counter.fetch_add(1, Ordering::Relaxed);
        Poll::Pending
    }));

    let result = receive_worker_activation_hello(&service, &MetadataMap::new(), &mut inbound).await;

    assert_eq!(
        result
            .expect_err("authentication must reject before waiting for hello")
            .code(),
        tonic::Code::Unauthenticated
    );
    assert_eq!(polled.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn worker_activation_rejects_a_hello_frame_after_its_deadline() {
    let service = EngineGrpcService::with_authenticator(
        Arc::new(TestDispatcher),
        Arc::new(AcceptingAuthenticator),
    );
    let polled = Arc::new(AtomicUsize::new(0));
    let poll_counter = Arc::clone(&polled);
    let mut inbound = Box::pin(stream::poll_fn(move |_context| {
        poll_counter.fetch_add(1, Ordering::Relaxed);
        Poll::Pending
    }));

    let result = receive_worker_activation_hello_with_timeout(
        &service,
        &MetadataMap::new(),
        &mut inbound,
        Duration::from_millis(1),
    )
    .await;

    assert_eq!(
        result
            .expect_err("missing hello must hit the handshake deadline")
            .code(),
        tonic::Code::DeadlineExceeded
    );
    assert!(polled.load(Ordering::Relaxed) > 0);
}

#[tokio::test]
async fn worker_activation_caps_concurrent_unauthenticated_handshakes() {
    let service = EngineGrpcService::with_authenticator(
        Arc::new(TestDispatcher),
        Arc::new(AcceptingAuthenticator),
    );
    let _held_permits = Arc::clone(&service.worker_handshake_limiter)
        .acquire_many_owned(
            u32::try_from(MAX_CONCURRENT_WORKER_HANDSHAKES).expect("handshake limit fits u32"),
        )
        .await
        .expect("all handshake slots are available");
    let polled = Arc::new(AtomicUsize::new(0));
    let poll_counter = Arc::clone(&polled);
    let mut inbound = Box::pin(stream::poll_fn(move |_context| {
        poll_counter.fetch_add(1, Ordering::Relaxed);
        Poll::Pending
    }));

    let result = receive_worker_activation_hello(&service, &MetadataMap::new(), &mut inbound).await;

    assert_eq!(
        result
            .expect_err("concurrency limit must reject before authentication and hello polling")
            .code(),
        tonic::Code::ResourceExhausted
    );
    assert_eq!(polled.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn engine_service_boundaries_and_dispatcher_defaults_preserve_contracts() {
    // Arrange
    let dispatcher = Arc::new(TestDispatcher);
    let digest = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let service = EngineGrpcService::new(dispatcher.clone())
        .with_contract_digest(digest)
        .expect("contract digest")
        .with_limits(LimitSet::default())
        .expect("limits");
    let authenticated =
        EngineGrpcService::with_authenticator(dispatcher.clone(), Arc::new(AcceptingAuthenticator));

    // Act
    let invoke = service
        .invoke(Request::new(flektor_engine_v1::InvokeRequest {
            operation: "Echo".into(),
            request: b"payload".to_vec(),
            ..Default::default()
        }))
        .await
        .expect("invoke");
    let batch = dispatcher
        .invoke_batch(vec![EngineWireRequest {
            request_id: "request-1".into(),
            operation: "Echo".into(),
            request: b"batch".to_vec(),
            deadline_ms: None,
            trace_context: None,
        }])
        .await;
    let expired_batch = dispatcher
        .invoke_batch(vec![EngineWireRequest {
            request_id: "request-2".into(),
            operation: "Echo".into(),
            request: b"expired".to_vec(),
            deadline_ms: Some(unix_millis().saturating_sub(1)),
            trace_context: None,
        }])
        .await;
    let capabilities = service
        .capabilities(Request::new(flektor_engine_v1::CapabilitiesRequest {}))
        .await
        .expect("capabilities")
        .into_inner();
    let health = service
        .health(Request::new(flektor_engine_v1::HealthRequest {}))
        .await
        .expect("health")
        .into_inner();
    let duplicate_batch = service
        .invoke_batch(Request::new(flektor_engine_v1::InvokeBatchRequest {
            requests: vec![
                flektor_engine_v1::WireRequest {
                    request_id: "same".into(),
                    ..Default::default()
                },
                flektor_engine_v1::WireRequest {
                    request_id: "same".into(),
                    ..Default::default()
                },
            ],
        }))
        .await;
    let activation = service
        .activate_workload(Request::new(activation_request(0)))
        .await;
    let negotiation = service
        .negotiate(Request::new(flektor_engine_v1::NegotiateRequest {
            handshake: false,
            ..Default::default()
        }))
        .await;
    let unauthenticated_context = service
        .authenticate_context(
            "Invoke",
            Some(EngineTraceContext {
                identity_token: Some("token".into()),
                ..Default::default()
            }),
        )
        .await
        .expect("anonymous service context");
    let authenticated_context = authenticated
        .authenticate_context(
            "Invoke",
            Some(EngineTraceContext {
                identity_token: Some("token".into()),
                ..Default::default()
            }),
        )
        .await
        .expect("verified service context");
    let unknown_kind = service
        .authenticate_context(
            "Invoke",
            Some(EngineTraceContext {
                principal_kind: Some("unknown".into()),
                ..Default::default()
            }),
        )
        .await;
    let identity_error = IdentityAuthenticator::new(Arc::new(RejectingVerifier), "engine")
        .authenticate(&RequestMetadata {
            operation: "Invoke".into(),
            identity: Default::default(),
        })
        .await;
    let bad_digest = EngineGrpcService::new(dispatcher.clone()).with_contract_digest("bad");
    let parsed_capability = parse_capability("streaming");
    let unknown_capability = parse_capability("unknown");
    let options = EngineServerOptions::new(dispatcher)
        .with_authenticator(None)
        .with_contract_digest(digest)
        .with_limits(LimitSet::default());

    // Assert
    assert!(matches!(
        invoke.into_inner().outcome,
        Some(flektor_engine_v1::invoke_response::Outcome::Response(payload))
            if payload == b"payload"
    ));
    assert_eq!(batch[0].response.as_deref(), Some(b"batch".as_slice()));
    assert_eq!(
        expired_batch[0].error.as_deref(),
        Some("engine request deadline exceeded")
    );
    assert_eq!(capabilities.protocol, "flektor.engine.v1");
    assert_eq!(health.status, "healthy");
    assert_eq!(
        duplicate_batch.expect_err("duplicate IDs").code(),
        tonic::Code::InvalidArgument
    );
    assert_eq!(
        activation.expect_err("no worker").code(),
        tonic::Code::Unavailable
    );
    assert_eq!(
        negotiation.expect_err("handshake required").code(),
        tonic::Code::InvalidArgument
    );
    assert!(unauthenticated_context.is_none());
    assert_eq!(
        authenticated_context
            .expect("identity context")
            .principal_subject
            .as_deref(),
        Some("subject-1")
    );
    assert_eq!(
        unknown_kind.expect_err("unknown principal kind").code(),
        tonic::Code::InvalidArgument
    );
    assert!(identity_error.is_err());
    assert!(bad_digest.is_err());
    assert!(parsed_capability.is_some());
    assert!(unknown_capability.is_none());
    assert_eq!(options.contract_digest.as_deref(), Some(digest));
}

struct CountingIdentityVerifier(Arc<AtomicUsize>);

#[async_trait::async_trait]
impl RequestIdentityVerifier for CountingIdentityVerifier {
    async fn verify(
        &self,
        _token: &str,
        _expected_audience: &str,
        _now: chrono::DateTime<chrono::Utc>,
    ) -> Result<VerifiedIdentity, IdentityError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Err(IdentityError::MissingToken)
    }
}

#[tokio::test]
async fn engine_token_window_rejects_admin_credential_before_identity_verification() {
    // Arrange
    let now = chrono::Utc::now();
    let accepted_tokens = Arc::new(AcceptedTokens::new("engine-current").expect("token window"));
    accepted_tokens
        .replace(
            "engine-current",
            Some("engine-next".into()),
            Some(now + chrono::Duration::minutes(15)),
            now,
        )
        .expect("valid overlap");
    let verifier_calls = Arc::new(AtomicUsize::new(0));
    let verifier = Arc::new(CountingIdentityVerifier(Arc::clone(&verifier_calls)));
    let authenticator = Arc::new(
        IdentityAuthenticator::new(verifier, "engine")
            .with_accepted_tokens(Arc::clone(&accepted_tokens)),
    );
    let service = EngineGrpcService::with_authenticator(Arc::new(TestDispatcher), authenticator);

    // Act
    let next_token_result = service
        .authenticate_context(
            "Invoke",
            Some(EngineTraceContext {
                identity_token: Some("engine-next".into()),
                ..EngineTraceContext::default()
            }),
        )
        .await;
    let rejected_token_result = service
        .authenticate_context(
            "Invoke",
            Some(EngineTraceContext {
                identity_token: Some("admin-token".into()),
                ..EngineTraceContext::default()
            }),
        )
        .await;

    // Assert
    assert!(matches!(
        next_token_result,
        Err(status) if status.code() == tonic::Code::Unauthenticated
    ));
    assert!(matches!(
        rejected_token_result,
        Err(status) if status.code() == tonic::Code::Unauthenticated
    ));
    assert_eq!(verifier_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn stream_conversion_and_deadline_helpers_cover_all_wire_shapes() {
    // Arrange
    let input = vec![
        flektor_engine_v1::StreamCommand {
            command: Some(flektor_engine_v1::stream_command::Command::Input(Box::new(
                flektor_engine_v1::StreamInput {
                    payload: b"input".to_vec(),
                    content_type: "text/plain".into(),
                },
            ))),
        },
        flektor_engine_v1::StreamCommand {
            command: Some(flektor_engine_v1::stream_command::Command::Credit(
                Box::new(flektor_engine_v1::StreamCredit { amount: 2 }),
            )),
        },
        flektor_engine_v1::StreamCommand {
            command: Some(flektor_engine_v1::stream_command::Command::CloseSend(
                Box::new(()),
            )),
        },
        flektor_engine_v1::StreamCommand {
            command: Some(flektor_engine_v1::stream_command::Command::Cancel(
                Box::new(flektor_engine_v1::StreamCancel {
                    reason: "cancelled".into(),
                }),
            )),
        },
    ];
    let item = EngineStreamEvent::Item(EngineStreamChunk {
        stream_id: None,
        sequence: 4,
        payload: b"item".to_vec(),
        final_chunk: false,
        checksum: None,
        error: None,
    });
    let error_item = EngineStreamEvent::Item(EngineStreamChunk {
        error: Some("failed".into()),
        ..EngineStreamChunk {
            stream_id: None,
            sequence: 5,
            payload: Vec::new(),
            final_chunk: true,
            checksum: None,
            error: None,
        }
    });
    let mut stream: EngineStream = Box::pin(stream::iter(vec![Ok(EngineStreamChunk {
        stream_id: None,
        sequence: 1,
        payload: b"next".to_vec(),
        final_chunk: true,
        checksum: None,
        error: None,
    })]));

    // Act
    let decoded = input
        .into_iter()
        .map(decode_stream_command)
        .collect::<Result<Vec<_>, _>>()
        .expect("stream commands");
    let completed = stream_event_to_proto(EngineStreamEvent::Completed { cursor: 9 });
    let opened = stream_event_to_proto(EngineStreamEvent::Opened {
        stream_id: "stream".into(),
        cursor: 3,
    });
    let item_wire = stream_event_to_proto(item);
    let error_wire = stream_event_to_proto(error_item);
    let next = next_stream_item(&mut stream, None)
        .await
        .expect("next item")
        .expect("item")
        .expect("successful item");
    let deadline = next_stream_item(&mut stream, Some(unix_millis().saturating_sub(1))).await;
    let invalid_credit = decode_stream_command(flektor_engine_v1::StreamCommand {
        command: Some(flektor_engine_v1::stream_command::Command::Credit(
            Box::new(flektor_engine_v1::StreamCredit { amount: 0 }),
        )),
    });
    let empty_command = decode_stream_command(flektor_engine_v1::StreamCommand::default());

    // Assert
    assert!(matches!(decoded[0], EngineStreamCommand::Input { .. }));
    assert!(matches!(decoded[1], EngineStreamCommand::Credit(2)));
    assert!(matches!(decoded[2], EngineStreamCommand::CloseSend));
    assert!(matches!(decoded[3], EngineStreamCommand::Cancel(ref reason) if reason == "cancelled"));
    assert!(matches!(
        completed.event,
        Some(flektor_engine_v1::stream_event::Event::Completed(_))
    ));
    assert!(matches!(
        opened.event,
        Some(flektor_engine_v1::stream_event::Event::Opened(_))
    ));
    assert!(matches!(
        item_wire.event,
        Some(flektor_engine_v1::stream_event::Event::Item(_))
    ));
    assert!(matches!(
        error_wire.event,
        Some(flektor_engine_v1::stream_event::Event::Error(_))
    ));
    assert_eq!(next.sequence, 1);
    assert_eq!(
        deadline.expect_err("expired deadline").code(),
        tonic::Code::DeadlineExceeded
    );
    assert!(invalid_credit.is_err());
    assert!(empty_command.is_err());
}

#[tokio::test]
async fn dispatcher_defaults_and_transport_guards_cover_remaining_contracts() {
    // Arrange
    let dispatcher = Arc::new(TestDispatcher);
    let trace = EngineTraceContext {
        identity_token: Some("secret-token".into()),
        principal_subject: Some("subject".into()),
        ..Default::default()
    };
    let activation_request = WorkerActivationStreamRequest {
        hello: broker_hello("worker", 1),
        queue: "default".into(),
        selector: WorkerSelector::default(),
        admission: StreamWorkerAdmission {
            worker_id: "worker".into(),
            build_id: "build-1".into(),
            queues: BTreeSet::from(["default".into()]),
            available_slots: 1,
            reachability: Reachability::Reachable,
        },
        trace_context: None,
    };
    let stream_request = EngineStreamRequest {
        stream_id: None,
        operation: "stream".into(),
        request: Vec::new(),
        deadline_ms: None,
        trace_context: None,
    };
    let duplex_request = EngineDuplexStreamRequest {
        stream_id: None,
        operation: "duplex".into(),
        request: Vec::new(),
        after_cursor: 0,
        initial_credit: 1,
        durable: false,
        deadline_ms: None,
        trace_context: None,
    };
    let debug_trace = format!("{trace:?}");
    let debug_identity = format!("{:?}", trace.unverified_identity());

    // Act
    let invoked = dispatcher
        .invoke_with_context("Echo", b"payload", Some(trace.clone()))
        .await;
    let stream_error = dispatcher.stream(stream_request).await;
    let duplex_error = dispatcher
        .duplex_stream(duplex_request, Box::pin(stream::empty()))
        .await;
    let activation_error = dispatcher
        .activation_stream(activation_request.clone())
        .await;
    let activation_commands_error = dispatcher
        .activation_stream_with_commands(activation_request, Box::pin(stream::empty()))
        .await;
    let capabilities = dispatcher.capabilities().await;
    let protocol_capabilities = dispatcher.protocol_capabilities().await;
    let protocol_range = dispatcher.protocol_range();
    let health = dispatcher.health().await;
    let options = EngineServerOptions::new(dispatcher.clone())
        .with_authenticator(None)
        .with_worker_broker(Arc::new(WorkerActivationBroker::new()))
        .with_contract_digest("digest")
        .with_limits(LimitSet::default());
    let service = EngineGrpcService::with_authenticator_and_limits(
        dispatcher.clone(),
        Arc::new(AcceptingAuthenticator),
        LimitSet::default(),
    );
    let loopback = validate_listener("127.0.0.1:0".parse().expect("loopback"), false);
    let remote = validate_listener("0.0.0.0:0".parse().expect("remote"), false);
    let manifest_empty = decode_manifest_list(&[]);
    let manifest_array = decode_manifest_list(br#"[]"#);
    let manifest_invalid = decode_manifest_list(br#"{}"#);
    let request_ok = validate_request_size_with_limit(b"abc", 3);
    let request_error = validate_request_size_with_limit(b"abcd", 3);
    let chunk_ok = validate_stream_chunk(
        EngineStreamChunk {
            stream_id: None,
            sequence: 1,
            payload: b"abc".to_vec(),
            final_chunk: true,
            checksum: None,
            error: None,
        },
        None,
    );
    let chunk_error = validate_stream_chunk(
        EngineStreamChunk {
            stream_id: None,
            sequence: 2,
            payload: b"abc".to_vec(),
            final_chunk: true,
            checksum: None,
            error: None,
        },
        Some(1),
    );
    let remaining = remaining_duration(unix_millis() + 1_000);
    let expired = remaining_duration(0);
    let semantic = semantic_error_envelope("semantic".into(), ErrorPhase::Dispatch);
    let protocol = protocol_status(&ProtocolError::ResumeConflict);
    let zero = nonzero(0);
    let positive = nonzero(4);
    let blank = empty_to_none(String::new());
    let value = empty_to_none("value".into());
    let encoded = capabilities.clone();
    let without_identity = trace.clone().without_identity();
    let service_context = service
        .authenticate_context("Invoke", Some(trace))
        .await
        .expect("authenticated context");

    // Assert
    assert_eq!(invoked.expect("default invoke context"), b"payload");
    assert!(stream_error.is_err());
    assert!(duplex_error.is_err());
    assert!(activation_error.is_err());
    assert!(activation_commands_error.is_err());
    assert_eq!(capabilities.protocol, "flektor.engine.v1");
    assert!(protocol_capabilities.contains(&ProtocolCapability::DeterministicFeatureDecisionsV1));
    assert_eq!(protocol_range.min.as_u16(), 1);
    assert_eq!(protocol_range.max.as_u16(), 1);
    assert_eq!(health.status, "healthy");
    assert_eq!(options.contract_digest.as_deref(), Some("digest"));
    assert!(service_context.is_some());
    assert!(loopback.is_ok());
    assert!(matches!(
        remote.expect_err("remote listener needs authentication"),
        ServeError::AuthenticationRequired
    ));
    assert_eq!(
        manifest_empty.expect("empty manifest"),
        Vec::<serde_json::Value>::new()
    );
    assert_eq!(
        manifest_array.expect("array manifest"),
        Vec::<serde_json::Value>::new()
    );
    assert!(manifest_invalid.is_err());
    assert!(request_ok.is_ok());
    assert!(request_error.is_err());
    assert!(chunk_ok.is_ok());
    assert!(chunk_error.is_err());
    assert!(remaining.expect("future deadline").as_millis() > 0);
    assert!(expired.is_err());
    assert_eq!(semantic.code, "INTERNAL");
    assert_eq!(protocol.code(), tonic::Code::FailedPrecondition);
    assert!(zero.is_none());
    assert_eq!(positive, Some(4));
    assert!(blank.is_none());
    assert_eq!(value.as_deref(), Some("value"));
    assert_eq!(encoded.protocol, capabilities.protocol);
    assert!(without_identity.principal_subject.is_none());
    assert!(!debug_trace.contains("secret-token"));
    assert!(!debug_identity.contains("secret-token"));
}
