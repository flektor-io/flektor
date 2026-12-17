//! Typed client for the existing bidirectional worker activation protocol.

use std::fmt;
use std::time::Duration;

use chrono::{DateTime, Utc};
use reqwest::Url;
use tokio::sync::mpsc;
use tokio::time::{Instant, timeout_at};
use tokio_stream::wrappers::ReceiverStream;
use tonic::metadata::{Ascii, MetadataValue};
use tonic::transport::{ClientTlsConfig, Endpoint};
use tonic::{Code, Request, Status, Streaming};

use crate::contracts::ports::{
    Activation, ActivationOutcome, ActivationReceipt, FlowControl, WorkerActivationReference,
    WorkerHello,
};
use crate::domain::error::{CoreError, ERROR_CONTRACT_VERSION, FlektorError};
use crate::domain::runtime::{MAX_NEGOTIABLE, MIN_NEGOTIABLE};
use crate::domain::utils::{DEFAULT_TRANSPORT_BYTES, ENGINE_VERSION};
use crate::transport_impl::contract_bundle::CLIENT_CAPABILITIES;

use super::conversion::{
    NegotiationErrorInfo, error_envelope, error_from_proto, worker_command_from_proto,
};
use super::credential_renewal::CREDENTIAL_RENEWAL_CAPABILITY;
use super::engine_worker::WorkerActivationCommand;
use super::flektor_engine_v1::engine_service_client::EngineServiceClient;
use super::flektor_engine_v1::worker_activation_frame::Payload;
use super::flektor_engine_v1::{self as wire, WorkerActivationFrame};

const WORKER_CLIENT_FRAME_BUFFER: usize = 1;

/// Stable negotiation rejection reasons returned by the engine's ErrorInfo detail.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WorkerNegotiationReason {
    /// The worker and engine advertise different immutable contract digests.
    ContractDigestMismatch,
    /// The worker and engine use different stable error catalog versions.
    ErrorCatalogVersionMismatch,
    /// The worker and engine cannot negotiate a supported minor protocol version.
    MinorVersionMismatch,
}

impl WorkerNegotiationReason {
    /// Returns the stable wire identifier used in negotiation diagnostics.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ContractDigestMismatch => "CONTRACT_DIGEST_MISMATCH",
            Self::ErrorCatalogVersionMismatch => "ERROR_CATALOG_VERSION_MISMATCH",
            Self::MinorVersionMismatch => "MINOR_VERSION_MISMATCH",
        }
    }
}

/// Contract identifiers are available explicitly, but omitted from diagnostic formatting.
#[derive(Clone, Eq, PartialEq)]
pub struct WorkerNegotiationRejection {
    /// Stable category explaining why the engine rejected negotiation.
    pub reason: WorkerNegotiationReason,
    /// Contract or version identifier required by the engine.
    pub expected: String,
    /// Contract or version identifier advertised by the worker.
    pub received: String,
}

impl fmt::Debug for WorkerNegotiationRejection {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("WorkerNegotiationRejection")
            .field("reason", &self.reason)
            .finish_non_exhaustive()
    }
}

/// Domain failures are boxed only on failure to keep successful stream operations compact.
#[derive(thiserror::Error)]
pub enum WorkerClientError {
    /// The endpoint, timeout, or connection configuration is invalid.
    #[error("worker connection settings are invalid")]
    InvalidConnection,
    /// The local worker hello failed domain validation.
    #[error("worker handshake is invalid: <redacted>")]
    InvalidHandshake(#[source] Box<CoreError>),
    /// The local command cannot be encoded or violates the worker protocol.
    #[error("worker command is invalid: <redacted>")]
    InvalidCommand(#[source] Box<CoreError>),
    /// The total deadline for connection, negotiation, and stream admission elapsed.
    #[error("worker handshake deadline elapsed")]
    DeadlineExceeded,
    /// The engine rejected the worker's contract or protocol version.
    #[error("worker negotiation was rejected")]
    Negotiation(WorkerNegotiationRejection),
    /// The transport failed with the numeric gRPC status code.
    #[error("worker transport failed with gRPC code {code}")]
    Transport {
        /// Numeric gRPC status code returned by the transport.
        code: u16,
    },
    /// The engine returned a frame that violates the worker protocol.
    #[error("worker protocol response is invalid")]
    Protocol,
    /// The engine reported a workflow execution failure with its typed envelope.
    #[error("worker execution failed: <redacted>")]
    Remote(Box<FlektorError>),
    /// The established worker stream has ended.
    #[error("worker stream is closed")]
    Closed,
}

impl fmt::Debug for WorkerClientError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let kind = match self {
            Self::InvalidConnection => "InvalidConnection",
            Self::InvalidHandshake(_) => "InvalidHandshake",
            Self::InvalidCommand(_) => "InvalidCommand",
            Self::DeadlineExceeded => "DeadlineExceeded",
            Self::Negotiation(rejection) => return rejection.fmt(formatter),
            Self::Transport { code } => {
                return formatter
                    .debug_struct("Transport")
                    .field("code", code)
                    .finish();
            }
            Self::Protocol => "Protocol",
            Self::Remote(_) => "Remote",
            Self::Closed => "Closed",
        };
        formatter.write_str(kind)
    }
}

impl From<Status> for WorkerClientError {
    fn from(status: Status) -> Self {
        if status.code() == Code::FailedPrecondition
            && let Some(info) = NegotiationErrorInfo::from_status(&status)
        {
            let reason = match info.reason.as_str() {
                "CONTRACT_DIGEST_MISMATCH" => WorkerNegotiationReason::ContractDigestMismatch,
                "ERROR_CATALOG_VERSION_MISMATCH" => {
                    WorkerNegotiationReason::ErrorCatalogVersionMismatch
                }
                "MINOR_VERSION_MISMATCH" => WorkerNegotiationReason::MinorVersionMismatch,
                _ => {
                    return Self::Transport {
                        code: status.code() as u16,
                    };
                }
            };
            return Self::Negotiation(WorkerNegotiationRejection {
                reason,
                expected: info.expected,
                received: info.received,
            });
        }
        Self::Transport {
            code: status.code() as u16,
        }
    }
}

/// Engine frames delivered to a worker. Execution errors retain their semantic envelope.
#[derive(Debug)]
pub enum WorkerClientEvent {
    /// A new activation is ready for the worker to execute.
    Activation(Activation),
    /// The engine acknowledged a worker activation command.
    Receipt(ActivationReceipt),
    /// The engine changed the stream's available credit.
    FlowControl(FlowControl),
    /// A short-lived credential should be renewed before the supplied interval elapses.
    CredentialRenewal {
        /// Expiration instant of the current credential, when known.
        next_not_after: Option<DateTime<Utc>>,
        /// Delay after which the worker should renew the credential.
        renew_after: Duration,
    },
    /// The engine cancelled a lease previously issued to this worker.
    Cancel {
        /// Identifier of the cancelled activation.
        activation_id: String,
        /// Lease token that must accompany completion and cancellation commands.
        lease_token: String,
        /// Monotonic fencing value for this lease.
        fence: u64,
        /// Safe cancellation reason supplied by the engine.
        reason: String,
    },
}

/// Owns one authenticated worker stream; dropping it cancels both stream directions.
///
/// The outbound queue holds one frame, propagating backpressure to `send`. There are no detached
/// tasks or implicit retries. The caller owns activation handling, heartbeats, credential renewal,
/// and reconnection with a fresh session identity and the current reconnect manifest.
pub struct WorkerActivationClient {
    outbound: Option<mpsc::Sender<WorkerActivationFrame>>,
    inbound: Streaming<WorkerActivationFrame>,
}

impl WorkerActivationClient {
    /// Negotiates the immutable contract and opens a stream within one total startup deadline.
    /// The deadline does not limit the established stream's lifetime.
    /// Negotiation and stream admission each own their authorization metadata.
    pub async fn connect(
        endpoint: String,
        token: Option<String>,
        hello: WorkerHello,
        handshake_timeout: Duration,
    ) -> Result<Self, WorkerClientError> {
        Self::connect_with_token_provider(endpoint, || token.clone(), hello, handshake_timeout)
            .await
    }

    /// Reads the provider separately for negotiation and stream admission. The caller retains
    /// ownership of the provider and supplies it again when opening another connection.
    pub async fn connect_with_token_provider<F>(
        endpoint: String,
        token_provider: F,
        mut hello: WorkerHello,
        handshake_timeout: Duration,
    ) -> Result<Self, WorkerClientError>
    where
        F: Fn() -> Option<String>,
    {
        let url = Url::parse(&endpoint).map_err(|_| WorkerClientError::InvalidConnection)?;
        if !matches!(url.scheme(), "http" | "https")
            || url.host_str().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || handshake_timeout.is_zero()
        {
            return Err(WorkerClientError::InvalidConnection);
        }
        WorkerFrameCodec::validate_hello(&mut hello)?;
        let authorization = Self::authorization(token_provider())?;
        let deadline = Instant::now()
            .checked_add(handshake_timeout)
            .ok_or(WorkerClientError::InvalidConnection)?;
        let mut endpoint = Endpoint::from_shared(endpoint)
            .map_err(|_| WorkerClientError::InvalidConnection)?
            .connect_timeout(handshake_timeout);
        if url.scheme() == "https" {
            endpoint = endpoint
                .tls_config(
                    ClientTlsConfig::new()
                        .with_webpki_roots()
                        .timeout(handshake_timeout),
                )
                .map_err(|_| WorkerClientError::InvalidConnection)?;
        }
        let channel = timeout_at(deadline, endpoint.connect())
            .await
            .map_err(|_| WorkerClientError::DeadlineExceeded)?
            .map_err(|_| WorkerClientError::Transport {
                code: Code::Unavailable as u16,
            })?;
        let mut client = EngineServiceClient::new(channel)
            .max_decoding_message_size(DEFAULT_TRANSPORT_BYTES)
            .max_encoding_message_size(DEFAULT_TRANSPORT_BYTES);
        let mut negotiation = Request::new(wire::NegotiateRequest {
            client_min_version: u32::from(MIN_NEGOTIABLE.as_u16()),
            client_max_version: u32::from(MAX_NEGOTIABLE.as_u16()),
            capabilities: CLIENT_CAPABILITIES
                .iter()
                .map(|value| (*value).to_owned())
                .collect(),
            handshake: true,
            contract_digest: hello.contract_digest.clone(),
            product_version: ENGINE_VERSION.into(),
            error_contract_version: ERROR_CONTRACT_VERSION.to_string(),
        });
        if let Some(value) = authorization {
            negotiation.metadata_mut().insert("authorization", value);
        }
        let negotiated = timeout_at(deadline, client.negotiate(negotiation))
            .await
            .map_err(|_| WorkerClientError::DeadlineExceeded)?
            .map_err(WorkerClientError::from)?
            .into_inner();
        if negotiated.protocol != "flektor.engine.v1"
            || !negotiated
                .contract_digest
                .eq_ignore_ascii_case(&hello.contract_digest)
            || negotiated.error_contract_version != ERROR_CONTRACT_VERSION.to_string()
            || negotiated.version < u32::from(MIN_NEGOTIABLE.as_u16())
            || negotiated.version > u32::from(MAX_NEGOTIABLE.as_u16())
        {
            return Err(WorkerClientError::Protocol);
        }
        let (outbound, receiver) = mpsc::channel(WORKER_CLIENT_FRAME_BUFFER);
        outbound
            .send(WorkerFrameCodec::hello(hello)?)
            .await
            .map_err(|_| WorkerClientError::Closed)?;
        let mut request = Request::new(ReceiverStream::new(receiver));
        if let Some(value) = Self::authorization(token_provider())? {
            request.metadata_mut().insert("authorization", value);
        }
        let inbound = timeout_at(deadline, client.worker_activation(request))
            .await
            .map_err(|_| WorkerClientError::DeadlineExceeded)?
            .map_err(WorkerClientError::from)?
            .into_inner();
        Ok(Self {
            outbound: Some(outbound),
            inbound,
        })
    }

    fn authorization(
        token: Option<String>,
    ) -> Result<Option<MetadataValue<Ascii>>, WorkerClientError> {
        token
            .map(|token| format!("Bearer {token}").parse::<MetadataValue<Ascii>>())
            .transpose()
            .map_err(|_| WorkerClientError::InvalidConnection)
    }

    /// Waits for the next engine frame. Cancellation leaves the stream available for another call.
    pub async fn receive(&mut self) -> Result<Option<WorkerClientEvent>, WorkerClientError> {
        match self.inbound.message().await {
            Ok(Some(frame)) => WorkerFrameCodec::event(frame).map(Some),
            Ok(None) => {
                self.outbound.take();
                Ok(None)
            }
            Err(status) => {
                self.outbound.take();
                Err(status.into())
            }
        }
    }

    /// Sends a typed worker command without changing its session, lease token, or fence.
    pub async fn send(&self, command: WorkerActivationCommand) -> Result<(), WorkerClientError> {
        self.outbound
            .as_ref()
            .ok_or(WorkerClientError::Closed)?
            .send(WorkerFrameCodec::command(command)?)
            .await
            .map_err(|_| WorkerClientError::Closed)
    }

    /// Cancels the stream. Send `Goodbye` first when a graceful worker departure is required.
    pub fn close(self) {}
}

struct WorkerFrameCodec;

impl WorkerFrameCodec {
    fn validate_hello(hello: &mut WorkerHello) -> Result<(), WorkerClientError> {
        let capability = hello.capabilities.take(CREDENTIAL_RENEWAL_CAPABILITY);
        let result = hello
            .validate()
            .map_err(|error| WorkerClientError::InvalidHandshake(Box::new(error)));
        if let Some(capability) = capability {
            hello.capabilities.insert(capability);
        }
        result
    }

    fn reference(value: WorkerActivationReference) -> wire::WorkerActivationReference {
        wire::WorkerActivationReference {
            activation_id: value.activation_id,
            lease_token: value.lease_token,
            fence: value.fence,
        }
    }

    fn hello(hello: WorkerHello) -> Result<WorkerActivationFrame, WorkerClientError> {
        let operator_manifests_json = serde_json::to_vec(&hello.operator_manifests)
            .map_err(|_| WorkerClientError::Protocol)?;
        let workflow_manifests_json = serde_json::to_vec(&hello.workflow_manifests)
            .map_err(|_| WorkerClientError::Protocol)?;
        Ok(WorkerActivationFrame {
            payload: Some(Payload::Hello(wire::WorkerHello {
                worker_id: hello.worker_id,
                build_id: hello.build_id,
                deployment: hello.deployment,
                worker_instance_id: hello.worker_instance_id,
                session_id: hello.session_id,
                contract_digest: hello.contract_digest,
                capabilities: hello.capabilities.into_iter().collect(),
                available_slots: hello.available_slots,
                queues: hello.queues.into_iter().collect(),
                protocol_min: hello.protocol_min,
                protocol_max: hello.protocol_max,
                operator_manifests_json,
                workflow_manifests_json,
                ports: hello.ports.into_iter().collect(),
                draining: hello.draining,
                reconnect_manifest: hello
                    .reconnect_manifest
                    .into_iter()
                    .map(Self::reference)
                    .collect(),
            })),
        })
    }

    fn command(
        command: WorkerActivationCommand,
    ) -> Result<WorkerActivationFrame, WorkerClientError> {
        let payload = match command {
            WorkerActivationCommand::FlowControl(value) => {
                Payload::FlowControl(wire::FlowControl {
                    available_slots: value.available_slots,
                })
            }
            WorkerActivationCommand::Receipt(value) => {
                value
                    .validate()
                    .map_err(|error| WorkerClientError::InvalidCommand(Box::new(error)))?;
                Payload::Receipt(wire::ActivationReceipt {
                    activation_id: value.activation_id,
                    session_id: value.session_id,
                    lease_token: value.lease_token,
                    fence: value.fence,
                    accepted: value.accepted,
                    error: value.error.map(|error| Box::new(error_envelope(*error))),
                })
            }
            WorkerActivationCommand::Completion(value) => {
                value
                    .validate()
                    .map_err(|error| WorkerClientError::InvalidCommand(Box::new(error)))?;
                let (result, error) = match value.outcome {
                    ActivationOutcome::Succeeded(result) => (result, None),
                    ActivationOutcome::Failed(error) if error.scope == "engine" => {
                        (Vec::new(), Some(error_envelope(*error)))
                    }
                    ActivationOutcome::Failed(_) => return Err(WorkerClientError::Protocol),
                };
                Payload::Completion(wire::ActivationCompletion {
                    activation_id: value.activation_id,
                    session_id: value.session_id,
                    lease_token: value.lease_token,
                    fence: value.fence,
                    result,
                    error,
                })
            }
            WorkerActivationCommand::Heartbeat {
                worker_id,
                worker_instance_id,
                session_id,
                available_slots,
                draining,
                active_leases,
                active_leases_digest,
            } => Payload::Heartbeat(wire::WorkerHeartbeat {
                worker_id,
                worker_instance_id,
                session_id,
                available_slots,
                draining,
                active_leases: active_leases.into_iter().map(Self::reference).collect(),
                active_leases_digest,
            }),
            WorkerActivationCommand::Goodbye {
                worker_id,
                worker_instance_id,
                session_id,
                reason,
            } => Payload::Goodbye(wire::WorkerGoodbye {
                worker_id,
                worker_instance_id,
                session_id,
                reason,
            }),
            WorkerActivationCommand::Cancel {
                activation_id,
                lease_token,
                fence,
                reason,
            } => Payload::Cancel(wire::ActivationCancel {
                activation_id,
                lease_token,
                fence,
                reason,
            }),
        };
        Ok(WorkerActivationFrame {
            payload: Some(payload),
        })
    }

    fn event(frame: WorkerActivationFrame) -> Result<WorkerClientEvent, WorkerClientError> {
        match frame.payload {
            Some(Payload::Activation(value)) => {
                let activation = Activation {
                    activation_id: value.activation_id,
                    delivery_attempt: value.delivery_attempt,
                    idempotency_key: value.idempotency_key,
                    lease_token: value.lease_token,
                    task: value.task,
                    fence: value.fence,
                    lease_expires_at: DateTime::from_timestamp_millis(value.lease_expires_at_ms)
                        .ok_or(WorkerClientError::Protocol)?,
                };
                activation
                    .validate()
                    .map_err(|_| WorkerClientError::Protocol)?;
                Ok(WorkerClientEvent::Activation(activation))
            }
            Some(Payload::Receipt(receipt)) => {
                let command = worker_command_from_proto(WorkerActivationFrame {
                    payload: Some(Payload::Receipt(receipt)),
                })
                .map_err(|_| WorkerClientError::Protocol)?;
                match command {
                    WorkerActivationCommand::Receipt(receipt) => {
                        Ok(WorkerClientEvent::Receipt(receipt))
                    }
                    _ => Err(WorkerClientError::Protocol),
                }
            }
            Some(Payload::FlowControl(value)) => Ok(WorkerClientEvent::FlowControl(FlowControl {
                available_slots: value.available_slots,
            })),
            Some(Payload::CredentialRenewal(value)) => {
                let next_not_after = value
                    .next_not_after_unix_ms
                    .map(|timestamp| {
                        DateTime::from_timestamp_millis(timestamp)
                            .ok_or(WorkerClientError::Protocol)
                    })
                    .transpose()?;
                if value.renew_after_ms > 30_000
                    || (next_not_after.is_none() && value.renew_after_ms != 0)
                {
                    return Err(WorkerClientError::Protocol);
                }
                Ok(WorkerClientEvent::CredentialRenewal {
                    next_not_after,
                    renew_after: Duration::from_millis(value.renew_after_ms),
                })
            }
            Some(Payload::Cancel(value)) => Ok(WorkerClientEvent::Cancel {
                activation_id: value.activation_id,
                lease_token: value.lease_token,
                fence: value.fence,
                reason: value.reason,
            }),
            Some(Payload::Error(error)) => Err(WorkerClientError::Remote(Box::new(
                error_from_proto(error).map_err(|_| WorkerClientError::Protocol)?,
            ))),
            _ => Err(WorkerClientError::Protocol),
        }
    }
}

#[cfg(test)]
mod tests;
