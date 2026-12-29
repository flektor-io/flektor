//! Maps port-bridge host requests, protobuf replies, and stream frames.

use crate::contracts::port_bridge;
use crate::contracts::port_bridge::PortBridgeRequest as ContractPortBridgeRequest;
use crate::contracts::ports::{BlobInput, BlobRef};
use crate::domain::error::{CoreError, StructuredError};
use crate::transport_impl::flektor_port_bridge_v1 as pb;
use crate::transport_impl::port_bridge::{
    PortBridgeCallContext, PortBridgeClientError, PortBridgeError, PortBridgeReply,
    PortBridgeRequest, PortBridgeStreamEvent,
};
use sha2::{Digest, Sha256};
use std::time::Duration;
use tonic::{Request, Status};

pub(super) fn to_client_request(request: ContractPortBridgeRequest) -> PortBridgeRequest {
    PortBridgeRequest {
        version: request.version,
        call_id: request.call_id,
        port: request.port,
        operation: request.operation,
        args: request.args,
        context: to_client_context(request.context),
    }
}

pub(super) fn to_client_context(
    context: port_bridge::PortBridgeCallContext,
) -> PortBridgeCallContext {
    PortBridgeCallContext {
        request_id: context.request_id,
        correlation_id: context.correlation_id,
        idempotency_key: context.idempotency_key,
        attempt: context.attempt,
        deadline_at: context
            .deadline_at
            .map(|value| value.timestamp_millis().max(0) as u64),
        trace_context: context.trace_context,
        principal: context.principal,
        baggage: context.baggage,
        metadata: context.metadata,
    }
}

pub(super) fn remote_core_error(error: PortBridgeError) -> CoreError {
    let mut structured = StructuredError::new(error.code, error.message);
    structured.correlation_id = error.correlation_id;
    if let Some(details) = error.details {
        structured.details.push(details);
    }
    structured.into_error()
}

pub(super) fn to_proto_request(request: PortBridgeRequest) -> pb::PortRequest {
    pb::PortRequest {
        version: request.version,
        call_id: request.call_id,
        port: request.port,
        operation: request.operation,
        args_json: serde_json::to_vec(&request.args).unwrap_or_default(),
        context: Some(to_proto_context(&request.context)),
    }
}

pub(super) fn to_proto_context(context: &PortBridgeCallContext) -> pb::CallContext {
    pb::CallContext {
        request_id: context.request_id.clone(),
        correlation_id: context.correlation_id.clone().unwrap_or_default(),
        idempotency_key: context.idempotency_key.clone().unwrap_or_default(),
        attempt: context.attempt,
        deadline_at: context.deadline_at.unwrap_or_default(),
        trace_context_json: context
            .trace_context
            .as_ref()
            .map(|value| serde_json::to_vec(value).unwrap_or_default())
            .unwrap_or_default(),
        principal_json: context
            .principal
            .as_ref()
            .map(|value| serde_json::to_vec(value).unwrap_or_default())
            .unwrap_or_default(),
        baggage_json: context
            .baggage
            .as_ref()
            .map(|value| serde_json::to_vec(value).unwrap_or_default())
            .unwrap_or_default(),
        metadata_json: context
            .metadata
            .as_ref()
            .map(|value| serde_json::to_vec(value).unwrap_or_default())
            .unwrap_or_default(),
    }
}

pub(super) async fn next_blob_session(
    response: &mut tonic::Streaming<pb::BlobTransferEvent>,
    transfer_id: &str,
) -> Result<pb::BlobTransferSession, PortBridgeClientError> {
    match response.message().await? {
        Some(event) => match event.event {
            Some(pb::blob_transfer_event::Event::Session(session))
                if session.transfer_id == transfer_id =>
            {
                Ok(session)
            }
            Some(pb::blob_transfer_event::Event::Error(error)) => {
                Err(PortBridgeClientError::Protocol(error.message))
            }
            _ => Err(PortBridgeClientError::Protocol(
                "blob transfer did not return a session".into(),
            )),
        },
        None => Err(PortBridgeClientError::Protocol(
            "blob transfer ended before session".into(),
        )),
    }
}

pub(super) async fn next_blob_ack(
    response: &mut tonic::Streaming<pb::BlobTransferEvent>,
    transfer_id: &str,
) -> Result<pb::BlobTransferAck, PortBridgeClientError> {
    match response.message().await? {
        Some(event) => match event.event {
            Some(pb::blob_transfer_event::Event::Ack(ack)) if ack.transfer_id == transfer_id => {
                Ok(ack)
            }
            Some(pb::blob_transfer_event::Event::Error(error)) => {
                Err(PortBridgeClientError::Protocol(error.message))
            }
            _ => Err(PortBridgeClientError::Protocol(
                "blob transfer did not return an acknowledgement".into(),
            )),
        },
        None => Err(PortBridgeClientError::Protocol(
            "blob transfer ended before acknowledgement".into(),
        )),
    }
}

pub(super) async fn next_blob_result(
    response: &mut tonic::Streaming<pb::BlobTransferEvent>,
    transfer_id: &str,
) -> Result<pb::BlobTransferResult, PortBridgeClientError> {
    match response.message().await? {
        Some(event) => match event.event {
            Some(pb::blob_transfer_event::Event::Completed(result))
                if result.accepted
                    && !result.hash.is_empty()
                    && result.transfer_id == transfer_id =>
            {
                Ok(result)
            }
            Some(pb::blob_transfer_event::Event::Error(error)) => {
                Err(PortBridgeClientError::Protocol(error.message))
            }
            _ => Err(PortBridgeClientError::Protocol(
                "blob transfer did not return a completion".into(),
            )),
        },
        None => Err(PortBridgeClientError::Protocol(
            "blob transfer ended before completion".into(),
        )),
    }
}

pub(super) fn blob_transfer_id(
    context: &PortBridgeCallContext,
    direction: i32,
    hash: &str,
) -> String {
    let principal = context
        .principal
        .as_ref()
        .and_then(|value| serde_json::to_vec(value).ok())
        .unwrap_or_default();
    let idempotency_key = context.idempotency_key.as_deref().unwrap_or_default();
    let mut digest = Sha256::new();
    digest.update(b"flektor-blob-transfer-v1\0");
    digest.update(context.request_id.as_bytes());
    digest.update([0]);
    digest.update(idempotency_key.as_bytes());
    digest.update([0]);
    digest.update(direction.to_be_bytes());
    digest.update([0]);
    digest.update(hash.as_bytes());
    digest.update([0]);
    digest.update(principal);
    format!("blob-v1:{}", hex::encode(digest.finalize()))
}

pub(super) fn blob_ref_from_result(
    result: pb::BlobTransferResult,
) -> Result<BlobRef, PortBridgeClientError> {
    if !result.accepted {
        return Err(PortBridgeClientError::Protocol(result.message));
    }
    let reference = BlobRef {
        hash: result.hash,
        size: result.size,
        location: result.location,
        content_type: result.content_type,
        schema_version: result.schema_version as u16,
    };
    reference
        .validate()
        .map_err(|error| PortBridgeClientError::Protocol(error.to_string()))?;
    Ok(reference)
}

pub(super) fn validate_uploaded_reference(
    reference: &BlobRef,
    blob: &BlobInput,
    expected_hash: &str,
) -> Result<(), PortBridgeClientError> {
    if reference.hash != expected_hash
        || reference.size != blob.bytes.len() as u64
        || reference.content_type != blob.content_type
        || reference.schema_version != blob.schema_version
    {
        return Err(PortBridgeClientError::Protocol(
            "blob transfer completion metadata does not match the upload".into(),
        ));
    }
    Ok(())
}

pub(super) fn with_timeout<T>(
    mut request: Request<T>,
    context: &PortBridgeCallContext,
) -> Request<T> {
    if let Some(deadline_at) = context.deadline_at {
        let now = chrono::Utc::now().timestamp_millis().max(0) as u64;
        request.set_timeout(Duration::from_millis(deadline_at.saturating_sub(now)));
    }
    request
}

pub(super) fn decode_reply(reply: pb::PortReply) -> Result<PortBridgeReply, PortBridgeClientError> {
    match reply.outcome {
        Some(pb::port_reply::Outcome::PayloadJson(payload)) => {
            Ok(PortBridgeReply::Payload(serde_json::from_slice(&payload)?))
        }
        Some(pb::port_reply::Outcome::Error(error)) => {
            Ok(PortBridgeReply::Error(decode_error(error)?))
        }
        None => Err(PortBridgeClientError::Protocol(
            "port bridge reply has no outcome".into(),
        )),
    }
}

pub(super) fn decode_stream_event(
    event: Result<pb::PortStreamEvent, Status>,
) -> Result<PortBridgeStreamEvent, PortBridgeClientError> {
    let event = event?;
    match event.event {
        Some(pb::port_stream_event::Event::Opened(opened)) => Ok(PortBridgeStreamEvent::Opened {
            stream_id: opened.stream_id,
        }),
        Some(pb::port_stream_event::Event::Item(item)) => Ok(PortBridgeStreamEvent::Item {
            sequence: item.sequence,
            payload: serde_json::from_slice(&item.payload_json)?,
        }),
        Some(pb::port_stream_event::Event::Completed(completed)) => {
            Ok(PortBridgeStreamEvent::Completed {
                sequence: completed.sequence,
            })
        }
        Some(pb::port_stream_event::Event::Error(error)) => {
            Ok(PortBridgeStreamEvent::Error(decode_error(error)?))
        }
        None => Err(PortBridgeClientError::Protocol(
            "port bridge stream event has no event".into(),
        )),
    }
}

pub(super) fn decode_error(error: pb::PortError) -> Result<PortBridgeError, PortBridgeClientError> {
    Ok(PortBridgeError {
        code: error.code,
        message: error.message,
        kind: error.kind,
        retryable: error.retryable,
        terminal: error.terminal,
        details: if error.details_json.is_empty() {
            None
        } else {
            Some(serde_json::from_slice(&error.details_json)?)
        },
        correlation_id: (!error.correlation_id.is_empty()).then_some(error.correlation_id),
    })
}
