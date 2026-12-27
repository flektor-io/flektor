//! Decoding entry points over untrusted engine wire messages for the fuzzing harness.
//!
//! The harness feeds arbitrary bytes through the same protobuf decoding and message conversions
//! the engine service applies to remote peers. Nothing here performs I/O, authenticates, or
//! dispatches: only the pure decoding and validation steps run.

use prost::Message;
use thiserror::Error;
use tonic::Status;

use super::conversion::{
    decode_stream_command, error_from_proto, parse_capability, validate_product_version,
    worker_command_from_proto, worker_hello_from_proto,
};
use super::flektor_engine_v1::{
    ErrorEnvelope, InvokeBatchRequest, InvokeRequest, NegotiateRequest, StreamCommand,
    WorkerActivationFrame,
};
use super::{
    EngineTraceContext, TraceContextInput, empty_to_none, trace_context_with_identity,
    validate_request_size_with_limit,
};
use crate::core_runtime::internal::{DEFAULT_MAX_BATCH_REQUESTS, DEFAULT_MAX_REQUEST_BYTES};
use crate::engine_core::internal::ENGINE_VERSION;

/// Failure raised while decoding or validating an untrusted engine message.
#[derive(Debug, Error)]
pub enum EngineWireError {
    #[error("engine message is not valid protobuf: <redacted>")]
    Decode(#[from] prost::DecodeError),
    #[error("engine message was rejected: <redacted>")]
    Rejected(#[from] Status),
    #[error("stream command was rejected: <redacted>")]
    Stream(String),
    #[error("engine request is missing its message selector")]
    MissingSelector,
}

/// Engine request message an input is decoded as, chosen by the first input byte.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum EngineRequestKind {
    Negotiate,
    Invoke,
    InvokeBatch,
    StreamCommand,
    ErrorEnvelope,
}

impl EngineRequestKind {
    const ALL: [Self; 5] = [
        Self::Negotiate,
        Self::Invoke,
        Self::InvokeBatch,
        Self::StreamCommand,
        Self::ErrorEnvelope,
    ];

    #[must_use]
    pub(crate) fn from_selector(selector: u8) -> Self {
        Self::ALL[usize::from(selector) % Self::ALL.len()]
    }

    fn decode(self, payload: &[u8]) -> Result<(), EngineWireError> {
        match self {
            Self::Negotiate => Self::decode_negotiate(payload),
            Self::Invoke => Self::decode_invoke(payload),
            Self::InvokeBatch => Self::decode_invoke_batch(payload),
            Self::StreamCommand => {
                let command = StreamCommand::decode(payload)?;
                decode_stream_command(command)
                    .map(drop)
                    .map_err(EngineWireError::Stream)
            }
            Self::ErrorEnvelope => {
                let envelope = ErrorEnvelope::decode(payload)?;
                error_from_proto(envelope).map(drop).map_err(Into::into)
            }
        }
    }

    fn decode_negotiate(payload: &[u8]) -> Result<(), EngineWireError> {
        let request = NegotiateRequest::decode(payload)?;
        let _known = request
            .capabilities
            .iter()
            .filter_map(|value| parse_capability(value))
            .count();
        Ok(validate_product_version(
            &request.product_version,
            ENGINE_VERSION,
        )?)
    }

    fn decode_invoke(payload: &[u8]) -> Result<(), EngineWireError> {
        let request = InvokeRequest::decode(payload)?;
        validate_request_size_with_limit(&request.request, DEFAULT_MAX_REQUEST_BYTES as usize)?;
        let metadata = EngineTraceContext::default();
        let _context = trace_context_with_identity(TraceContextInput {
            traceparent: request.traceparent,
            tracestate: request.tracestate,
            baggage: request.baggage,
            random_seed: request.random_seed,
            idempotency_key: empty_to_none(request.idempotency_key),
            request_fingerprint: empty_to_none(request.request_fingerprint),
            principal_subject: empty_to_none(request.principal_subject),
            principal_kind: empty_to_none(request.principal_kind),
            principal_on_behalf_of: empty_to_none(request.principal_on_behalf_of),
            identity_token: None,
            invocation_target: empty_to_none(request.invocation_target),
            metadata: &metadata,
        });
        Ok(())
    }

    fn decode_invoke_batch(payload: &[u8]) -> Result<(), EngineWireError> {
        let batch = InvokeBatchRequest::decode(payload)?;
        if batch.requests.len() > DEFAULT_MAX_BATCH_REQUESTS as usize {
            return Err(Status::invalid_argument("invokeBatch has too many requests").into());
        }
        batch
            .requests
            .iter()
            .try_for_each(|item| {
                validate_request_size_with_limit(&item.request, DEFAULT_MAX_REQUEST_BYTES as usize)
            })
            .map_err(Into::into)
    }
}

/// Decodes untrusted worker frames and engine requests exactly as the engine service would.
pub struct EngineWireDecoder;

impl EngineWireDecoder {
    /// Decodes a worker activation frame as both the opening hello and a follow-up command.
    ///
    /// The frame is accepted when either interpretation succeeds, because the engine applies the
    /// hello conversion to the first frame of a stream and the command conversion to the rest.
    pub fn worker_frame(bytes: &[u8]) -> Result<(), EngineWireError> {
        let as_hello = WorkerActivationFrame::decode(bytes)?;
        let as_command = WorkerActivationFrame::decode(bytes)?;
        let hello = worker_hello_from_proto(as_hello).map(drop);
        let command = worker_command_from_proto(as_command).map(drop);
        hello.or(command).map_err(Into::into)
    }

    /// Decodes an engine request whose first byte selects the message type.
    pub fn request(bytes: &[u8]) -> Result<(), EngineWireError> {
        let (selector, payload) = bytes
            .split_first()
            .ok_or(EngineWireError::MissingSelector)?;
        EngineRequestKind::from_selector(*selector).decode(payload)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn selector_wraps_around_the_available_request_kinds() {
        // Arrange
        let selectors = [0_u8, 1, 4, 5, 255];

        // Act
        let kinds = selectors.map(EngineRequestKind::from_selector);

        // Assert
        assert_eq!(
            kinds,
            [
                EngineRequestKind::Negotiate,
                EngineRequestKind::Invoke,
                EngineRequestKind::ErrorEnvelope,
                EngineRequestKind::Negotiate,
                EngineRequestKind::Negotiate,
            ]
        );
    }

    #[test]
    fn request_without_selector_is_rejected() {
        // Arrange
        let empty: &[u8] = &[];

        // Act
        let result = EngineWireDecoder::request(empty);

        // Assert
        assert!(matches!(result, Err(EngineWireError::MissingSelector)));
    }

    #[test]
    fn truncated_worker_frame_is_rejected_with_a_typed_error() {
        // Arrange
        let truncated = [0x0a_u8, 0xff, 0xff];

        // Act
        let result = EngineWireDecoder::worker_frame(&truncated);

        // Assert
        assert!(matches!(result, Err(EngineWireError::Decode(_))));
    }

    #[test]
    fn invoke_request_with_unknown_trace_fields_is_decoded_without_panicking() {
        // Arrange
        let request = InvokeRequest {
            operation: "Send".into(),
            traceparent: "not-a-traceparent".into(),
            ..InvokeRequest::default()
        };
        let mut bytes = vec![1_u8];
        request.encode(&mut bytes).expect("encode into a vector");

        // Act
        let result = EngineWireDecoder::request(&bytes);

        // Assert
        assert!(result.is_ok());
    }
}
