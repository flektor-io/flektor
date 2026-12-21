//! Converts engine and worker protocol messages to and from host-side contracts.

use crate::engine_core::internal;
use crate::engine_core::internal::{
    ActivationCompletion, ActivationOutcome, ActivationReceipt, CoreError, ENGINE_VERSION,
    ERROR_CONTRACT_VERSION, ErrorCode, ErrorOrigin, ErrorPhase, FlektorError, FlowControl,
    NegotiatedProtocol, ProtocolCapability, ProtocolError, WorkerActivationReference, WorkerHello,
};
use crate::transport_impl::engine_service::credential_renewal::CREDENTIAL_RENEWAL_CAPABILITY;
use crate::transport_impl::engine_service::engine_worker::{
    WorkerActivationCommand, WorkerActivationEvent, WorkerStreamError,
};
use crate::transport_impl::engine_service::flektor_engine_v1::stream_command::Command as StreamCommand;
use crate::transport_impl::engine_service::flektor_engine_v1::stream_event::Event as StreamEvent;
use crate::transport_impl::engine_service::flektor_engine_v1::worker_activation_frame::Payload as WorkerFramePayload;
use crate::transport_impl::engine_service::flektor_engine_v1::{
    StreamChunk, WorkerActivationFrame,
};
use crate::transport_impl::engine_service::{
    EngineStreamCommand, EngineStreamEvent, engine_worker, flektor_engine_v1,
};
use crate::transport_impl::{FEATURE_DECISION_CATALOG, FEATURE_DECISION_CATALOG_DIGEST};
use prost::Message;
use semver::Version;
use std::collections::{BTreeSet, HashMap};
use tonic::codegen::Bytes;
use tonic::{Code, Status};
use tracing::warn;

#[derive(Clone, Copy)]
enum NegotiationRejectionReason {
    ContractDigest,
    ErrorCatalogVersion,
    MinorVersion,
}

impl NegotiationRejectionReason {
    fn as_code(self) -> &'static str {
        match self {
            Self::ContractDigest => "CONTRACT_DIGEST_MISMATCH",
            Self::ErrorCatalogVersion => "ERROR_CATALOG_VERSION_MISMATCH",
            Self::MinorVersion => "MINOR_VERSION_MISMATCH",
        }
    }
}

#[derive(Clone, PartialEq, prost::Message)]
struct GoogleRpcStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
    #[prost(message, repeated, tag = "3")]
    details: Vec<GoogleProtobufAny>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct GoogleProtobufAny {
    #[prost(string, tag = "1")]
    type_url: String,
    #[prost(bytes = "vec", tag = "2")]
    value: Vec<u8>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct GoogleRpcErrorInfo {
    #[prost(string, tag = "1")]
    reason: String,
    #[prost(string, tag = "2")]
    domain: String,
    #[prost(map = "string, string", tag = "3")]
    metadata: HashMap<String, String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct NegotiationErrorInfo {
    pub reason: String,
    pub expected: String,
    pub received: String,
}

impl NegotiationErrorInfo {
    pub(crate) fn from_status(status: &Status) -> Option<Self> {
        let rpc_status = GoogleRpcStatus::decode(status.details()).ok()?;
        let detail = rpc_status
            .details
            .iter()
            .find(|detail| detail.type_url == "type.googleapis.com/google.rpc.ErrorInfo")?;
        let error_info = GoogleRpcErrorInfo::decode(detail.value.as_slice()).ok()?;
        if !matches!(
            error_info.reason.as_str(),
            "CONTRACT_DIGEST_MISMATCH"
                | "ERROR_CATALOG_VERSION_MISMATCH"
                | "MINOR_VERSION_MISMATCH"
        ) {
            return None;
        }
        Some(Self {
            reason: error_info.reason,
            expected: error_info.metadata.get("expected")?.clone(),
            received: error_info.metadata.get("received")?.clone(),
        })
    }
}

impl GoogleRpcErrorInfo {
    fn negotiation(reason: NegotiationRejectionReason, expected: &str, received: &str) -> Self {
        Self {
            reason: reason.as_code().into(),
            domain: "flektor.io".into(),
            metadata: HashMap::from([
                ("expected".into(), expected.into()),
                ("received".into(), received.into()),
            ]),
        }
    }
}

impl GoogleRpcStatus {
    fn failed_precondition(message: &str, error_info: &GoogleRpcErrorInfo) -> Self {
        Self {
            code: 9,
            message: message.into(),
            details: vec![GoogleProtobufAny {
                type_url: "type.googleapis.com/google.rpc.ErrorInfo".into(),
                value: error_info.encode_to_vec(),
            }],
        }
    }
}

fn negotiation_rejection(
    message: &str,
    reason: NegotiationRejectionReason,
    expected: &str,
    received: &str,
) -> Status {
    let code = reason.as_code();
    warn!(
        event = "placement_worker_negotiation_rejected",
        reason = code
    );
    let details = GoogleRpcStatus::failed_precondition(
        message,
        &GoogleRpcErrorInfo::negotiation(reason, expected, received),
    );
    Status::with_details(
        Code::FailedPrecondition,
        message,
        Bytes::from(details.encode_to_vec()),
    )
}

pub(super) fn error_catalog_mismatch(expected: &str, received: &str) -> Status {
    negotiation_rejection(
        "error catalog version is incompatible",
        NegotiationRejectionReason::ErrorCatalogVersion,
        expected,
        received,
    )
}

pub(super) fn contract_digest_mismatch(message: &str, expected: &str, received: &str) -> Status {
    negotiation_rejection(
        message,
        NegotiationRejectionReason::ContractDigest,
        expected,
        received,
    )
}

pub(super) fn validate_product_version(client: &str, server: &str) -> Result<(), Status> {
    let client = Version::parse(client).map_err(|error| {
        Status::invalid_argument(format!("invalid client product version: {error}"))
    })?;
    let server = Version::parse(server)
        .map_err(|error| Status::internal(format!("invalid server product version: {error}")))?;
    if client.major != server.major || client.minor != server.minor {
        let message = format!("product version is incompatible: server {server}, client {client}");
        return Err(negotiation_rejection(
            &message,
            NegotiationRejectionReason::MinorVersion,
            &server.to_string(),
            &client.to_string(),
        ));
    }
    Ok(())
}

pub(super) fn parse_capability(value: &str) -> Option<ProtocolCapability> {
    ProtocolCapability::ALL.into_iter().find(|capability| {
        serde_json::to_string(capability)
            .ok()
            .is_some_and(|encoded| encoded.trim_matches('"') == value)
    })
}

pub(super) fn worker_hello_from_proto(frame: WorkerActivationFrame) -> Result<WorkerHello, Status> {
    let Some(WorkerFramePayload::Hello(hello)) = frame.payload else {
        return Err(Status::invalid_argument(
            "first worker activation frame must contain hello",
        ));
    };
    let mut capabilities: BTreeSet<String> = hello.capabilities.iter().cloned().collect();
    let queues: BTreeSet<String> = hello.queues.iter().cloned().collect();
    let ports: BTreeSet<String> = hello.ports.iter().cloned().collect();
    if capabilities.len() != hello.capabilities.len()
        || queues.len() != hello.queues.len()
        || ports.len() != hello.ports.len()
    {
        return Err(Status::invalid_argument(
            "worker hello contains duplicate capabilities, queues or ports",
        ));
    }
    capabilities.remove(CREDENTIAL_RENEWAL_CAPABILITY);
    let operator_manifests = decode_manifest_list(&hello.operator_manifests_json)?;
    let workflow_manifests = decode_manifest_list(&hello.workflow_manifests_json)?;
    let reconnect_manifest = hello
        .reconnect_manifest
        .into_iter()
        .map(|lease| WorkerActivationReference {
            activation_id: lease.activation_id,
            lease_token: lease.lease_token,
            fence: lease.fence,
        })
        .collect();
    let hello = WorkerHello {
        worker_id: hello.worker_id,
        build_id: hello.build_id,
        deployment: hello
            .deployment
            .filter(|deployment| !deployment.trim().is_empty()),
        worker_instance_id: hello.worker_instance_id,
        session_id: hello.session_id,
        contract_digest: hello.contract_digest,
        capabilities,
        available_slots: hello.available_slots,
        queues,
        protocol_min: if hello.protocol_min == 0 {
            1
        } else {
            hello.protocol_min
        },
        protocol_max: if hello.protocol_max == 0 {
            1
        } else {
            hello.protocol_max
        },
        operator_manifests,
        workflow_manifests,
        ports,
        draining: hello.draining,
        reconnect_manifest,
    };
    hello
        .validate()
        .map_err(|error| Status::invalid_argument(error.to_string()))?;
    Ok(hello)
}

pub(super) fn validate_worker_contract_digest(
    hello: &WorkerHello,
    expected_digest: Option<&str>,
) -> Result<(), Status> {
    if !hello.supports_durable_activation() {
        return Ok(());
    }
    let expected_digest = expected_digest.ok_or_else(|| {
        Status::failed_precondition(
            "durable worker activation requires a verified engine contract digest",
        )
    })?;
    if !hello.contract_digest.eq_ignore_ascii_case(expected_digest) {
        return Err(contract_digest_mismatch(
            "worker contract digest does not match the engine",
            expected_digest,
            &hello.contract_digest,
        ));
    }
    Ok(())
}

pub(super) fn decode_manifest_list(bytes: &[u8]) -> Result<Vec<serde_json::Value>, Status> {
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    let value: serde_json::Value = serde_json::from_slice(bytes).map_err(|error| {
        Status::invalid_argument(format!("worker manifest payload is invalid: {error}"))
    })?;
    value
        .as_array()
        .cloned()
        .ok_or_else(|| Status::invalid_argument("worker manifest payload must be a JSON array"))
}

pub(super) fn decode_stream_command(
    frame: flektor_engine_v1::StreamCommand,
) -> Result<EngineStreamCommand, String> {
    match frame.command {
        Some(StreamCommand::Input(input)) => Ok(EngineStreamCommand::Input {
            payload: input.payload,
            content_type: input.content_type,
        }),
        Some(StreamCommand::Credit(credit)) if credit.amount > 0 => {
            Ok(EngineStreamCommand::Credit(credit.amount))
        }
        Some(StreamCommand::Credit(_)) => Err("stream credit must be greater than zero".into()),
        Some(StreamCommand::Ack(ack)) => Ok(EngineStreamCommand::Ack(ack.sequence)),
        Some(StreamCommand::CloseSend(_)) => Ok(EngineStreamCommand::CloseSend),
        Some(StreamCommand::Cancel(cancel)) => Ok(EngineStreamCommand::Cancel(cancel.reason)),
        Some(StreamCommand::Open(_)) => {
            Err("stream open is only valid as the first command".into())
        }
        None => Err("stream command payload is required".into()),
    }
}

pub(super) fn stream_event_to_proto(event: EngineStreamEvent) -> flektor_engine_v1::StreamEvent {
    let event = match event {
        EngineStreamEvent::Opened { stream_id, cursor } => {
            StreamEvent::Opened(flektor_engine_v1::StreamOpened { stream_id, cursor })
        }
        EngineStreamEvent::Item(chunk) => {
            if let Some(error) = chunk.error {
                StreamEvent::Error(semantic_error_envelope(error, ErrorPhase::Dispatch))
            } else {
                StreamEvent::Item(flektor_engine_v1::StreamItem {
                    stream_id: chunk.stream_id.unwrap_or_default(),
                    sequence: chunk.sequence,
                    cursor: chunk.sequence,
                    payload: chunk.payload,
                    content_type: "application/octet-stream".into(),
                    r#final: chunk.final_chunk,
                    checksum: chunk.checksum.unwrap_or_default(),
                })
            }
        }
        EngineStreamEvent::Completed { cursor } => {
            StreamEvent::Completed(flektor_engine_v1::StreamCompleted { cursor })
        }
        EngineStreamEvent::Error(error) => {
            StreamEvent::Error(semantic_error_envelope(error, ErrorPhase::Dispatch))
        }
    };
    flektor_engine_v1::StreamEvent { event: Some(event) }
}

pub(super) fn worker_command_from_proto(
    frame: flektor_engine_v1::WorkerActivationFrame,
) -> Result<WorkerActivationCommand, Status> {
    match frame.payload {
        Some(WorkerFramePayload::FlowControl(flow_control)) => {
            Ok(WorkerActivationCommand::FlowControl(FlowControl {
                available_slots: flow_control.available_slots,
            }))
        }
        Some(WorkerFramePayload::Completion(completion)) => {
            let outcome = match completion.error {
                Some(_error) if !completion.result.is_empty() => {
                    return Err(Status::invalid_argument(
                        "activation completion cannot contain both result and error",
                    ));
                }
                Some(error) => {
                    let error = error_from_proto(error)?;
                    if error.scope != "engine" {
                        return Err(Status::invalid_argument(
                            "activation completion must carry an engine execution error",
                        ));
                    }
                    ActivationOutcome::Failed(Box::new(error))
                }
                None => ActivationOutcome::Succeeded(completion.result),
            };
            let completion = ActivationCompletion {
                activation_id: completion.activation_id,
                session_id: completion.session_id,
                lease_token: completion.lease_token,
                fence: completion.fence,
                outcome,
            };
            completion
                .validate()
                .map_err(|error| Status::invalid_argument(error.to_string()))?;
            Ok(WorkerActivationCommand::Completion(completion))
        }
        Some(WorkerFramePayload::Receipt(receipt)) => {
            let receipt = ActivationReceipt {
                activation_id: receipt.activation_id,
                session_id: receipt.session_id,
                lease_token: receipt.lease_token,
                fence: receipt.fence,
                accepted: receipt.accepted,
                error: receipt
                    .error
                    .map(|error| error_from_proto(*error))
                    .transpose()?
                    .map(Box::new),
            };
            receipt
                .validate()
                .map_err(|error| Status::invalid_argument(error.to_string()))?;
            Ok(WorkerActivationCommand::Receipt(receipt))
        }
        Some(WorkerFramePayload::Heartbeat(heartbeat)) => {
            let active_leases = heartbeat
                .active_leases
                .into_iter()
                .map(|lease| WorkerActivationReference {
                    activation_id: lease.activation_id,
                    lease_token: lease.lease_token,
                    fence: lease.fence,
                })
                .collect();
            Ok(WorkerActivationCommand::Heartbeat {
                worker_id: heartbeat.worker_id,
                worker_instance_id: heartbeat.worker_instance_id,
                session_id: heartbeat.session_id,
                available_slots: heartbeat.available_slots,
                draining: heartbeat.draining,
                active_leases,
                active_leases_digest: heartbeat.active_leases_digest,
            })
        }
        Some(WorkerFramePayload::Goodbye(goodbye)) => Ok(WorkerActivationCommand::Goodbye {
            worker_id: goodbye.worker_id,
            worker_instance_id: goodbye.worker_instance_id,
            session_id: goodbye.session_id,
            reason: goodbye.reason,
        }),
        Some(WorkerFramePayload::Cancel(cancel)) => Ok(WorkerActivationCommand::Cancel {
            activation_id: cancel.activation_id,
            lease_token: cancel.lease_token,
            fence: cancel.fence,
            reason: cancel.reason,
        }),
        Some(WorkerFramePayload::Hello(_)) => Err(Status::invalid_argument(
            "worker hello is only valid as the first frame",
        )),
        Some(WorkerFramePayload::Activation(_))
        | Some(WorkerFramePayload::Error(_))
        | Some(WorkerFramePayload::CredentialRenewal(_))
        | None => Err(Status::invalid_argument(
            "worker activation frame contains an unsupported command",
        )),
    }
}

pub(super) fn worker_stream_error(error: &CoreError) -> WorkerStreamError {
    let message = error.to_string();
    match error {
        CoreError::InvalidFencing => WorkerStreamError {
            code: "worker_stream_fencing",
            kind: engine_worker::WorkerStreamErrorKind::Fencing,
            retryable: true,
            terminal: false,
            message,
        },
        CoreError::InvalidCommand { .. } => WorkerStreamError::protocol(message),
        _ => WorkerStreamError {
            code: "worker_stream_internal",
            kind: engine_worker::WorkerStreamErrorKind::Internal,
            retryable: true,
            terminal: false,
            message,
        },
    }
}

pub(super) fn worker_event_to_proto(
    event: WorkerActivationEvent,
) -> flektor_engine_v1::WorkerActivationFrame {
    let payload = match event {
        WorkerActivationEvent::Activation(activation) => {
            WorkerFramePayload::Activation(flektor_engine_v1::Activation {
                activation_id: activation.activation_id,
                delivery_attempt: activation.delivery_attempt,
                idempotency_key: activation.idempotency_key,
                lease_token: activation.lease_token,
                task: activation.task,
                fence: activation.fence,
                lease_expires_at_ms: activation.lease_expires_at.timestamp_millis(),
            })
        }
        WorkerActivationEvent::Receipt(receipt) => {
            WorkerFramePayload::Receipt(flektor_engine_v1::ActivationReceipt {
                activation_id: receipt.activation_id,
                session_id: receipt.session_id,
                lease_token: receipt.lease_token,
                fence: receipt.fence,
                accepted: receipt.accepted,
                error: receipt.error.map(|error| Box::new(error_envelope(*error))),
            })
        }
        WorkerActivationEvent::FlowControl(flow_control) => {
            WorkerFramePayload::FlowControl(flektor_engine_v1::FlowControl {
                available_slots: flow_control.available_slots,
            })
        }
        WorkerActivationEvent::Cancel {
            activation_id,
            lease_token,
            fence,
            reason,
        } => WorkerFramePayload::Cancel(flektor_engine_v1::ActivationCancel {
            activation_id,
            lease_token,
            fence,
            reason,
        }),
        WorkerActivationEvent::Error(message) => {
            WorkerFramePayload::Error(semantic_error_envelope(message, ErrorPhase::Dispatch))
        }
    };
    flektor_engine_v1::WorkerActivationFrame {
        payload: Some(payload),
    }
}

pub(super) fn negotiated_response(
    value: NegotiatedProtocol,
    contract_digest: String,
) -> flektor_engine_v1::NegotiateResponse {
    flektor_engine_v1::NegotiateResponse {
        version: value.version.as_u16() as u32,
        capabilities: value
            .capabilities
            .into_iter()
            .filter_map(|capability| serde_json::to_string(&capability).ok())
            .map(|value| value.trim_matches('"').to_string())
            .collect(),
        protocol: "flektor.engine.v1".into(),
        contract_digest,
        product_version: ENGINE_VERSION.into(),
        error_contract_version: ERROR_CONTRACT_VERSION.to_string(),
        feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
        feature_decisions: FEATURE_DECISION_CATALOG
            .iter()
            .map(
                |(key, value_type)| flektor_engine_v1::SemanticDecisionDescriptor {
                    key: (*key).into(),
                    value_type: (*value_type).into(),
                },
            )
            .collect(),
    }
}

pub(super) fn semantic_error_envelope(
    message: String,
    phase: ErrorPhase,
) -> flektor_engine_v1::ErrorEnvelope {
    let error = FlektorError::new(ErrorCode::Internal, phase, message);
    error_envelope(error)
}

pub(crate) fn error_from_proto(
    error: flektor_engine_v1::ErrorEnvelope,
) -> Result<FlektorError, Status> {
    let contract_version = error
        .error_contract_version
        .parse::<internal::Version>()
        .map_err(|_| Status::invalid_argument("activation error contract version is invalid"))?;
    if contract_version != ERROR_CONTRACT_VERSION {
        return Err(Status::invalid_argument(
            "activation error contract version is incompatible",
        ));
    }
    if error.code.is_empty() || error.phase.is_empty() || error.message.is_empty() {
        return Err(Status::invalid_argument(
            "activation error envelope is missing required fields",
        ));
    }
    let scope = error.scope.as_str();
    if !matches!(scope, "engine" | "sdk") {
        return Err(Status::invalid_argument(
            "activation error scope is invalid",
        ));
    }
    let pausable = error.pausable.ok_or_else(|| {
        Status::invalid_argument("activation error pausable classification is required")
    })?;
    let known_phase = match error.phase.as_str() {
        "validation" => Some(ErrorPhase::Validation),
        "planning" => Some(ErrorPhase::Planning),
        "input_resolution" => Some(ErrorPhase::InputResolution),
        "node_run" => Some(ErrorPhase::NodeRun),
        "persistence" => Some(ErrorPhase::Persistence),
        "dispatch" => Some(ErrorPhase::Dispatch),
        "compensation" => Some(ErrorPhase::Compensation),
        _ => None,
    };
    let details = if error.typed_details_json.is_empty() {
        serde_json::Map::new()
    } else {
        match serde_json::from_str::<serde_json::Value>(&error.typed_details_json) {
            Ok(serde_json::Value::Object(details)) => details,
            Ok(serde_json::Value::Array(items)) => {
                serde_json::Map::from_iter([("items".into(), serde_json::Value::Array(items))])
            }
            Ok(_) => {
                return Err(Status::invalid_argument(
                    "activation error details must be a JSON object",
                ));
            }
            Err(_) => {
                return Err(Status::invalid_argument(
                    "activation error details are invalid JSON",
                ));
            }
        }
    };
    let origin = match (error.origin_namespace, error.origin_code) {
        (Some(namespace), Some(code)) => {
            let origin = ErrorOrigin { namespace, code };
            if !origin.is_safe() {
                return Err(Status::invalid_argument(
                    "activation error origin is invalid",
                ));
            }
            Some(origin)
        }
        (None, None) => None,
        _ => {
            return Err(Status::invalid_argument(
                "activation error origin is incomplete",
            ));
        }
    };
    let mut envelope: FlektorError = serde_json::from_value(serde_json::json!({
        "scope": scope,
        "code": error.code,
        "category": error.category,
        "phase": known_phase.unwrap_or(ErrorPhase::Dispatch),
        "message": error.message,
        "retryable": error.retryable,
        "terminal": error.terminal,
        "pausable": pausable,
        "node": error.node,
        "details": details,
        "origin": origin,
        "correlationId": error.correlation_id,
        "contractVersion": contract_version.to_string(),
    }))
    .map_err(|_| {
        Status::invalid_argument("activation error envelope is invalid or incompatible")
    })?;
    if known_phase.is_none() {
        envelope.details.insert(
            "unknownPhase".into(),
            serde_json::Value::String(error.phase),
        );
    }
    Ok(envelope)
}

#[expect(
    clippy::expect_used,
    reason = "The function's established invariants are: error phase serializes; error details serialize."
)]
pub(super) fn error_envelope(mut error: FlektorError) -> flektor_engine_v1::ErrorEnvelope {
    error.sanitize_for_boundary();
    flektor_engine_v1::ErrorEnvelope {
        code: error.code_str().into(),
        phase: serde_json::to_string(&error.phase)
            .expect("error phase serializes")
            .trim_matches('"')
            .into(),
        message: error.message,
        retryable: error.retryable,
        terminal: error.terminal,
        node: error.node,
        typed_details_json: serde_json::to_string(&error.details).expect("error details serialize"),
        error_contract_version: error.contract_version.to_string(),
        correlation_id: error.correlation_id,
        scope: error.scope,
        category: error.category,
        pausable: Some(error.pausable),
        origin_namespace: error.origin.as_ref().map(|origin| origin.namespace.clone()),
        origin_code: error.origin.map(|origin| origin.code),
    }
}

pub(super) fn semantic_stream_error(sequence: u64, message: String) -> StreamChunk {
    StreamChunk {
        sequence,
        outcome: Some(flektor_engine_v1::stream_chunk::Outcome::Error(Box::new(
            semantic_error_envelope(message, ErrorPhase::Dispatch),
        ))),
        r#final: true,
        stream_id: String::new(),
        checksum: String::new(),
    }
}

pub(super) fn protocol_status(error: &ProtocolError) -> Status {
    let code = match error {
        ProtocolError::IncompatibleProtocol { .. } => tonic::Code::FailedPrecondition,
        ProtocolError::InvalidRange => tonic::Code::InvalidArgument,
        _ => tonic::Code::FailedPrecondition,
    };
    Status::new(code, error.to_string())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use prost::Message;

    use super::{
        GoogleRpcErrorInfo, GoogleRpcStatus, contract_digest_mismatch, error_catalog_mismatch,
        validate_product_version, validate_worker_contract_digest,
    };
    use crate::engine_core::internal::{DURABLE_WORKER_ACTIVATION_CAPABILITY, WorkerHello};
    use crate::transport_impl::CONTRACT_DIGEST;

    fn error_info(status: &tonic::Status) -> GoogleRpcErrorInfo {
        let rpc_status = GoogleRpcStatus::decode(status.details()).expect("Google RPC status");
        assert_eq!(rpc_status.code, 9);
        assert_eq!(rpc_status.message, status.message());
        let detail = rpc_status.details.first().expect("ErrorInfo detail");
        assert_eq!(detail.type_url, "type.googleapis.com/google.rpc.ErrorInfo");
        GoogleRpcErrorInfo::decode(detail.value.as_slice()).expect("ErrorInfo")
    }

    #[test]
    fn digest_mismatch_returns_a_typed_reason_with_expected_and_received() {
        // Arrange
        let expected = "sha256:expected";
        let received = "sha256:received";

        // Act
        let status = contract_digest_mismatch("contract digest mismatch", expected, received);
        let detail = error_info(&status);

        // Assert
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        assert_eq!(detail.reason, "CONTRACT_DIGEST_MISMATCH");
        assert_eq!(
            detail.metadata.get("expected").map(String::as_str),
            Some(expected)
        );
        assert_eq!(
            detail.metadata.get("received").map(String::as_str),
            Some(received)
        );
    }

    #[test]
    fn error_catalog_and_minor_version_mismatches_have_typed_reasons() {
        // Arrange
        let catalog_status = error_catalog_mismatch("1.0.0", "2.0.0");

        // Act
        let catalog_detail = error_info(&catalog_status);
        let minor_status =
            validate_product_version("1.1.0", "1.0.0").expect_err("minor version mismatch");
        let minor_detail = error_info(&minor_status);

        // Assert
        assert_eq!(catalog_detail.reason, "ERROR_CATALOG_VERSION_MISMATCH");
        assert_eq!(
            catalog_detail.metadata.get("expected").map(String::as_str),
            Some("1.0.0")
        );
        assert_eq!(
            catalog_detail.metadata.get("received").map(String::as_str),
            Some("2.0.0")
        );
        assert_eq!(minor_status.code(), tonic::Code::FailedPrecondition);
        assert_eq!(minor_detail.reason, "MINOR_VERSION_MISMATCH");
        assert_eq!(
            minor_detail.metadata.get("expected").map(String::as_str),
            Some("1.0.0")
        );
        assert_eq!(
            minor_detail.metadata.get("received").map(String::as_str),
            Some("1.1.0")
        );
    }

    #[test]
    fn worker_with_other_contract_digest_is_rejected_in_the_n_minus_one_matrix() {
        // Arrange
        let expected = CONTRACT_DIGEST;
        let received = "sha256:fe9f60489e07a985cad3c3e0a8870d576c628abe65dcf60c8ba49c682d6ad30a";
        let hello = WorkerHello {
            worker_id: "worker-n-minus-one".into(),
            build_id: "build-n-minus-one".into(),
            deployment: None,
            worker_instance_id: "instance-n-minus-one".into(),
            session_id: "session-n-minus-one".into(),
            contract_digest: received.into(),
            capabilities: [DURABLE_WORKER_ACTIVATION_CAPABILITY.into()]
                .into_iter()
                .collect::<BTreeSet<_>>(),
            available_slots: 1,
            queues: BTreeSet::new(),
            protocol_min: 1,
            protocol_max: 1,
            operator_manifests: Vec::new(),
            workflow_manifests: Vec::new(),
            ports: BTreeSet::new(),
            draining: false,
            reconnect_manifest: Vec::new(),
        };

        // Act
        let status = validate_worker_contract_digest(&hello, Some(expected))
            .expect_err("N-1 worker digest must be rejected");
        let detail = error_info(&status);

        // Assert
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        assert_eq!(detail.reason, "CONTRACT_DIGEST_MISMATCH");
        assert_eq!(
            detail.metadata.get("expected").map(String::as_str),
            Some(expected)
        );
        assert_eq!(
            detail.metadata.get("received").map(String::as_str),
            Some(received)
        );
    }
}
