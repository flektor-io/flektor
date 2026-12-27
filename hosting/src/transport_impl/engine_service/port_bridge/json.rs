//! HTTP/1.1 JSON codec and transport for the port bridge contract.

use crate::contracts::port_bridge::{
    PortBridgeCallContext, PortBridgeHealth, PortBridgeRequest as ContractPortBridgeRequest,
    PortBridgeStream as ContractPortBridgeStream,
    PortBridgeStreamEvent as ContractPortBridgeStreamEvent, PortBridgeTransport,
};
use crate::contracts::ports::{BlobInput, BlobRef, BlobTransferConfig, MAX_BLOB_TRANSFER_BYTES};
use crate::contracts::tls;
use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use crate::transport_impl::port_bridge::conversion::{
    blob_transfer_id, remote_core_error, to_client_context, validate_uploaded_reference,
};
use crate::transport_impl::port_bridge::{
    BLOB_TRANSFER_DOWNLOAD, BLOB_TRANSFER_UPLOAD, JSON_PORT_BRIDGE_MAX_BODY_BYTES,
    PortBridgeClientError, PortBridgeError,
};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures::stream;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use std::collections::VecDeque;

/// Lightweight JSON transport for SDK-managed bridges that do not ship a protobuf runtime.
///
/// The JSON transport preserves the `flektor.port_bridge.v1` logical contract: request names,
/// call context, authentication, reply classification, capabilities, health, streams and blob
/// transfer integrity are equivalent to the protobuf transport. Streams use bounded polling with
/// explicit credit/ack commands; public engine-to-engine deployments should still prefer the
/// bidirectional protobuf Connect transport for lower latency.
#[derive(Clone)]
pub struct JsonPortBridgeClient {
    endpoint: String,
    client: reqwest::Client,
    authorization: Option<String>,
    blob_transfer: BlobTransferConfig,
    max_body_bytes: usize,
}

impl JsonPortBridgeClient {
    pub fn connect(endpoint: impl Into<String>) -> Result<Self, PortBridgeClientError> {
        let endpoint = endpoint.into().trim_end_matches('/').to_owned();
        if endpoint.is_empty() {
            return Err(PortBridgeClientError::Protocol(
                "port bridge endpoint must not be empty".into(),
            ));
        }
        tls::initialize_tls_provider().map_err(|_error| {
            PortBridgeClientError::Protocol("Rustls ring provider is unavailable".into())
        })?;
        let client = reqwest::Client::builder()
            .http1_only()
            .build()
            .map_err(|source| PortBridgeClientError::Http {
                endpoint: endpoint.clone(),
                operation: "client construction".into(),
                source,
            })?;
        Ok(Self {
            endpoint,
            client,
            authorization: None,
            blob_transfer: BlobTransferConfig::default(),
            max_body_bytes: JSON_PORT_BRIDGE_MAX_BODY_BYTES,
        })
    }

    /// Bounds response bodies by `min(server_max_request_bytes, JSON_PORT_BRIDGE_MAX_BODY_BYTES)`.
    #[must_use]
    pub fn with_max_body_bytes(mut self, server_max_request_bytes: u64) -> Self {
        self.max_body_bytes = usize::try_from(server_max_request_bytes)
            .unwrap_or(usize::MAX)
            .min(JSON_PORT_BRIDGE_MAX_BODY_BYTES);
        self
    }

    pub fn with_authorization(mut self, token: impl Into<String>) -> Self {
        self.authorization = Some(token.into());
        self
    }

    pub fn with_optional_authorization(self, token: Option<String>) -> Self {
        match token {
            Some(token) if !token.trim().is_empty() => self.with_authorization(token),
            _ => self,
        }
    }

    pub fn with_blob_transfer_config(
        mut self,
        config: BlobTransferConfig,
    ) -> Result<Self, PortBridgeClientError> {
        config
            .validate(MAX_BLOB_TRANSFER_BYTES)
            .map_err(|error| PortBridgeClientError::Protocol(error.to_string()))?;
        self.blob_transfer = config;
        Ok(self)
    }

    async fn post_json<RequestBody, ResponseBody>(
        &self,
        method: &str,
        body: &RequestBody,
        deadline_at: Option<DateTime<Utc>>,
    ) -> Result<ResponseBody, CoreError>
    where
        RequestBody: Serialize + ?Sized,
        ResponseBody: DeserializeOwned,
    {
        let mut request = self
            .client
            .post(format!(
                "{}/flektor.port_bridge.v1.PortBridgeService/{method}",
                self.endpoint
            ))
            .header("content-type", "application/json")
            .header("accept", "application/json")
            .json(body);
        if let Some(token) = &self.authorization {
            let value = if token.starts_with("Bearer ") {
                token.clone()
            } else {
                format!("Bearer {token}")
            };
            request = request.header("authorization", value);
        }
        let request = with_deadline(request, deadline_at)?;
        let response = request.send().await.map_err(|_error| CoreError::Store {
            reason: format!(
                "JSON port bridge request failed: {error}",
                error = "<redacted>"
            ),
        })?;
        let status = response.status();
        let body = response.bytes().await.map_err(|_error| CoreError::Store {
            reason: format!(
                "JSON port bridge response failed: {error}",
                error = "<redacted>"
            ),
        })?;
        if body.len() > self.max_body_bytes {
            return Err(CoreError::Store {
                reason: "JSON port bridge response exceeds the configured limit".into(),
            });
        }
        if !status.is_success() {
            return Err(CoreError::Store {
                reason: format!(
                    "JSON port bridge returned HTTP {}: {}",
                    status, "<redacted>"
                ),
            });
        }
        serde_json::from_slice(&body).map_err(|_error| CoreError::Store {
            reason: format!(
                "JSON port bridge response was invalid: {error}",
                error = "<redacted>"
            ),
        })
    }

    async fn post_binary_chunk(
        &self,
        transfer_id: &str,
        sequence: u64,
        offset: u64,
        payload: &[u8],
        chunk_hash: &str,
        deadline_at: Option<DateTime<Utc>>,
    ) -> Result<JsonBlobAck, CoreError> {
        let request = self
            .authorized_request("UploadBlobChunk")
            .header("content-type", "application/octet-stream")
            .header("x-flektor-transfer-id", transfer_id)
            .header("x-flektor-sequence", sequence)
            .header("x-flektor-offset", offset)
            .header("x-flektor-chunk-hash", chunk_hash)
            .body(payload.to_vec());
        let response = with_deadline(request, deadline_at)?
            .send()
            .await
            .map_err(|_error| CoreError::Store {
                reason: format!("JSON blob upload failed: {error}", error = "<redacted>"),
            })?;
        let status = response.status();
        let body = response.bytes().await.map_err(|_error| CoreError::Store {
            reason: format!(
                "JSON blob upload response failed: {error}",
                error = "<redacted>"
            ),
        })?;
        if !status.is_success() {
            return Err(CoreError::Store {
                reason: format!(
                    "JSON blob upload returned HTTP {}: {}",
                    status, "<redacted>"
                ),
            });
        }
        serde_json::from_slice(&body).map_err(|_error| CoreError::Store {
            reason: format!(
                "JSON blob acknowledgement was invalid: {error}",
                error = "<redacted>"
            ),
        })
    }

    async fn download_binary_chunk(
        &self,
        request: &JsonBlobChunkRequest,
        deadline_at: Option<DateTime<Utc>>,
    ) -> Result<(Vec<u8>, String), CoreError> {
        let request = self
            .authorized_request("DownloadBlobChunk")
            .header("content-type", "application/json")
            .json(request);
        let response = with_deadline(request, deadline_at)?
            .send()
            .await
            .map_err(|_error| CoreError::Store {
                reason: format!("JSON blob download failed: {error}", error = "<redacted>"),
            })?;
        let status = response.status();
        let expected_hash = response
            .headers()
            .get("x-flektor-chunk-hash")
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_owned();
        let body = response.bytes().await.map_err(|_error| CoreError::Store {
            reason: format!(
                "JSON blob download response failed: {error}",
                error = "<redacted>"
            ),
        })?;
        if !status.is_success() {
            return Err(CoreError::Store {
                reason: format!(
                    "JSON blob download returned HTTP {}: {}",
                    status, "<redacted>"
                ),
            });
        }
        if body.len() > self.blob_transfer.chunk_bytes {
            return Err(CoreError::Store {
                reason: "JSON blob download chunk exceeds the configured chunk size".into(),
            });
        }
        Ok((body.to_vec(), expected_hash))
    }

    fn authorized_request(&self, method: &str) -> reqwest::RequestBuilder {
        let mut request = self.client.post(format!(
            "{}/flektor.port_bridge.v1.PortBridgeService/{method}",
            self.endpoint
        ));
        if let Some(token) = &self.authorization {
            let value = if token.starts_with("Bearer ") {
                token.clone()
            } else {
                format!("Bearer {token}")
            };
            request = request.header("authorization", value);
        }
        request
    }

    async fn put_blob_json(
        &self,
        context: &NodeContext,
        blob: BlobInput,
    ) -> Result<BlobRef, CoreError> {
        self.blob_transfer
            .validate(MAX_BLOB_TRANSFER_BYTES)
            .map_err(|error| CoreError::Store {
                reason: error.to_string(),
            })?;
        if blob.bytes.len() > self.blob_transfer.max_transfer_bytes {
            return Err(CoreError::Store {
                reason: "blob transfer exceeds the configured transfer limit".into(),
            });
        }
        let request =
            ContractPortBridgeRequest::new(context, "blobStorePort", "putIfAbsent", Value::Null);
        let deadline_at = request.context.deadline_at;
        let client_context = to_client_context(request.context.clone());
        let hash = BlobRef::content_hash(&blob.bytes);
        let transfer_id = blob_transfer_id(&client_context, BLOB_TRANSFER_UPLOAD, &hash);
        let session: JsonBlobSession = self
            .post_json(
                "BeginBlobTransfer",
                &JsonBlobStart {
                    context: json_context(&request.context),
                    transfer_id: transfer_id.clone(),
                    direction: "upload".into(),
                    hash: hash.clone(),
                    total_size: blob.bytes.len() as u64,
                    location: String::new(),
                    content_type: blob.content_type.clone(),
                    schema_version: u32::from(blob.schema_version),
                    chunk_size: self.blob_transfer.chunk_bytes as u32,
                    after_sequence: 0,
                },
                deadline_at,
            )
            .await?;
        if !session.accepted || session.transfer_id != transfer_id {
            return Err(CoreError::Store {
                reason: "JSON blob session was rejected".into(),
            });
        }
        let mut offset = session.received_bytes;
        let mut expected_sequence = session.next_sequence;
        for (sequence, payload) in blob
            .bytes
            .chunks(self.blob_transfer.chunk_bytes)
            .enumerate()
        {
            let sequence = sequence as u64;
            if sequence < session.next_sequence {
                continue;
            }
            if sequence != expected_sequence {
                return Err(CoreError::Store {
                    reason: "JSON blob session returned a non-contiguous sequence".into(),
                });
            }
            let chunk_hash = BlobRef::content_hash(payload);
            let ack = self
                .post_binary_chunk(
                    &transfer_id,
                    sequence,
                    offset,
                    payload,
                    &chunk_hash,
                    deadline_at,
                )
                .await?;
            if ack.transfer_id != transfer_id
                || ack.highest_contiguous_sequence < sequence
                || ack.received_bytes != offset + payload.len() as u64
            {
                return Err(CoreError::Store {
                    reason: "JSON blob acknowledgement did not advance".into(),
                });
            }
            offset += payload.len() as u64;
            expected_sequence += 1;
        }
        let result: JsonBlobResult = self
            .post_json(
                "CompleteBlobTransfer",
                &JsonBlobComplete {
                    transfer_id: transfer_id.clone(),
                    final_size: blob.bytes.len() as u64,
                    final_hash: hash.clone(),
                },
                deadline_at,
            )
            .await?;
        let reference = json_blob_ref(result)?;
        validate_uploaded_reference(&reference, &blob, &hash).map_err(|error| {
            CoreError::Store {
                reason: error.to_string(),
            }
        })?;
        Ok(reference)
    }

    async fn get_blob_json(
        &self,
        context: &NodeContext,
        reference: &BlobRef,
    ) -> Result<Vec<u8>, CoreError> {
        self.blob_transfer
            .validate(MAX_BLOB_TRANSFER_BYTES)
            .map_err(|error| CoreError::Store {
                reason: error.to_string(),
            })?;
        if reference.size > self.blob_transfer.max_transfer_bytes as u64 {
            return Err(CoreError::Store {
                reason: "blob transfer exceeds the configured transfer limit".into(),
            });
        }
        let request = ContractPortBridgeRequest::new(context, "blobStorePort", "get", Value::Null);
        let deadline_at = request.context.deadline_at;
        let client_context = to_client_context(request.context.clone());
        let transfer_id =
            blob_transfer_id(&client_context, BLOB_TRANSFER_DOWNLOAD, &reference.hash);
        let session: JsonBlobSession = self
            .post_json(
                "BeginBlobTransfer",
                &JsonBlobStart {
                    context: json_context(&request.context),
                    transfer_id: transfer_id.clone(),
                    direction: "download".into(),
                    hash: reference.hash.clone(),
                    total_size: reference.size,
                    location: reference.location.clone(),
                    content_type: reference.content_type.clone(),
                    schema_version: u32::from(reference.schema_version),
                    chunk_size: self.blob_transfer.chunk_bytes as u32,
                    after_sequence: 0,
                },
                deadline_at,
            )
            .await?;
        if !session.accepted || session.transfer_id != transfer_id {
            return Err(CoreError::Store {
                reason: "JSON blob session was rejected".into(),
            });
        }
        // A new download holds no prefix, so any bytes the remote claims to have sent are missing.
        if session.received_bytes != 0 {
            return Err(CoreError::Store {
                reason: "JSON blob session does not match the requested resume point".into(),
            });
        }
        let mut bytes = Vec::with_capacity(reference.size as usize);
        let mut sequence = session.next_sequence;
        let mut offset = session.received_bytes;
        while offset < reference.size {
            let (payload, chunk_hash) = self
                .download_binary_chunk(
                    &JsonBlobChunkRequest {
                        transfer_id: transfer_id.clone(),
                        sequence,
                        max_bytes: self.blob_transfer.chunk_bytes as u32,
                    },
                    deadline_at,
                )
                .await?;
            if payload.is_empty() || BlobRef::content_hash(&payload) != chunk_hash {
                return Err(CoreError::Store {
                    reason: "JSON blob download chunk integrity check failed".into(),
                });
            }
            bytes.extend_from_slice(&payload);
            offset += payload.len() as u64;
            sequence += 1;
        }
        if bytes.len() as u64 != reference.size || BlobRef::content_hash(&bytes) != reference.hash {
            return Err(CoreError::Store {
                reason: "JSON blob download final integrity check failed".into(),
            });
        }
        let result: JsonBlobResult = self
            .post_json(
                "CompleteBlobTransfer",
                &JsonBlobComplete {
                    transfer_id,
                    final_size: bytes.len() as u64,
                    final_hash: reference.hash.clone(),
                },
                deadline_at,
            )
            .await?;
        if !result.accepted {
            return Err(CoreError::Store {
                reason: "JSON blob download completion was rejected".into(),
            });
        }
        Ok(bytes)
    }
}

/// Bounds a request by the call context deadline, as the protobuf Connect client does.
fn with_deadline(
    request: reqwest::RequestBuilder,
    deadline_at: Option<DateTime<Utc>>,
) -> Result<reqwest::RequestBuilder, CoreError> {
    let Some(deadline_at) = deadline_at else {
        return Ok(request);
    };
    match (deadline_at - Utc::now()).to_std() {
        Ok(remaining) if !remaining.is_zero() => Ok(request.timeout(remaining)),
        _ => Err(CoreError::Store {
            reason: "JSON port bridge request deadline expired".into(),
        }),
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct JsonPortRequest<'a> {
    version: &'a str,
    call_id: &'a str,
    port: &'a str,
    operation: &'a str,
    args: &'a Value,
    context: JsonPortContext<'a>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct JsonPortContext<'a> {
    request_id: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    correlation_id: Option<&'a String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    idempotency_key: Option<&'a String>,
    attempt: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    deadline_at: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    trace_context: Option<&'a Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    principal: Option<&'a Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    baggage: Option<&'a Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    metadata: Option<&'a Value>,
}

#[derive(Deserialize)]
struct JsonPortReply {
    #[serde(default)]
    ok: bool,
    #[serde(default)]
    payload: JsonPayload,
    error: Option<JsonPortError>,
}

#[derive(Default)]
enum JsonPayload {
    #[default]
    Missing,
    Present(Value),
}

impl<'de> Deserialize<'de> for JsonPayload {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        Value::deserialize(deserializer).map(Self::Present)
    }
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "plugin-manager")]
    use super::JsonReplyDecoder;
    use super::{
        JSON_PORT_BRIDGE_MAX_BODY_BYTES, JsonPayload, JsonPortBridgeClient, JsonPortReply,
    };
    use serde_json::Value;

    #[test]
    fn body_limit_is_the_minimum_of_the_server_key_and_the_limits_json_ceiling() {
        // Arrange
        let below = 65_536_u64;
        let above = 64 * 1024 * 1024_u64;

        // Act
        let lowered = JsonPortBridgeClient::connect("http://127.0.0.1:1")
            .expect("client")
            .with_max_body_bytes(below);
        let capped = JsonPortBridgeClient::connect("http://127.0.0.1:1")
            .expect("client")
            .with_max_body_bytes(above);

        // Assert
        assert_eq!(lowered.max_body_bytes, 65_536);
        assert_eq!(capped.max_body_bytes, JSON_PORT_BRIDGE_MAX_BODY_BYTES);
    }

    #[test]
    fn successful_reply_preserves_explicit_null_and_detects_an_omitted_payload() {
        // Arrange
        let explicit_null = r#"{"ok":true,"payload":null}"#;
        let omitted = r#"{"ok":true}"#;

        // Act
        let null_reply: JsonPortReply = serde_json::from_str(explicit_null).expect("null reply");
        let missing_reply: JsonPortReply = serde_json::from_str(omitted).expect("omitted reply");

        // Assert
        assert!(null_reply.ok);
        assert!(matches!(
            null_reply.payload,
            JsonPayload::Present(Value::Null)
        ));
        assert!(matches!(missing_reply.payload, JsonPayload::Missing));
    }

    #[cfg(feature = "plugin-manager")]
    #[test]
    fn reply_decoder_accepts_a_body_matching_any_known_reply_shape() {
        // Arrange
        let body = br#"{"ok":true,"status":"serving"}"#;

        // Act
        let result = JsonReplyDecoder::decode(body);

        // Assert
        assert!(result.is_ok());
    }

    #[cfg(feature = "plugin-manager")]
    #[test]
    fn reply_decoder_rejects_a_body_matching_no_reply_shape() {
        // Arrange
        let body = b"[1, 2, 3]";

        // Act
        let result = JsonReplyDecoder::decode(body);

        // Assert
        assert!(result.is_err());
    }
}

#[derive(Deserialize)]
struct JsonPortError {
    code: String,
    message: String,
    #[serde(default = "default_error_kind")]
    kind: String,
    #[serde(default)]
    retryable: bool,
    #[serde(default)]
    terminal: bool,
    details: Option<Value>,
    correlation_id: Option<String>,
}

#[derive(Deserialize)]
struct JsonCapabilities {
    #[serde(default)]
    ports: Vec<String>,
    #[serde(default)]
    capabilities: Vec<String>,
}

#[derive(Deserialize)]
struct JsonHealth {
    ok: bool,
    status: String,
    #[serde(default)]
    reason: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct JsonBlobSession {
    transfer_id: String,
    accepted: bool,
    #[serde(default)]
    next_sequence: u64,
    #[serde(default)]
    received_bytes: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct JsonBlobAck {
    transfer_id: String,
    highest_contiguous_sequence: u64,
    received_bytes: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct JsonBlobResult {
    accepted: bool,
    hash: String,
    size: u64,
    location: String,
    content_type: String,
    schema_version: u32,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct JsonBlobStart {
    context: Value,
    transfer_id: String,
    direction: String,
    hash: String,
    total_size: u64,
    location: String,
    content_type: String,
    schema_version: u32,
    chunk_size: u32,
    after_sequence: u64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct JsonBlobComplete {
    transfer_id: String,
    final_size: u64,
    final_hash: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct JsonBlobChunkRequest {
    transfer_id: String,
    sequence: u64,
    max_bytes: u32,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct JsonStreamOpen<'a> {
    pub(super) request: JsonPortRequest<'a>,
    pub(super) after_sequence: u64,
    pub(super) initial_credit: u32,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct JsonStreamPoll {
    stream_id: String,
    max_items: u32,
    wait_ms: u32,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct JsonStreamCommand {
    stream_id: String,
    command: JsonStreamCommandValue,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct JsonStreamCommandValue {
    r#type: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    amount: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    sequence: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct JsonStreamOpenReply {
    stream_id: String,
    #[serde(default)]
    events: Vec<JsonStreamEvent>,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
enum JsonStreamEvent {
    Opened { stream_id: String },
    Item { sequence: u64, payload: Value },
    Completed { sequence: u64 },
    Error { error: JsonPortError },
}

#[derive(Deserialize)]
struct JsonStreamPollReply {
    #[serde(default)]
    events: Vec<JsonStreamEvent>,
    #[serde(default)]
    done: bool,
}

fn json_blob_ref(result: JsonBlobResult) -> Result<BlobRef, CoreError> {
    if !result.accepted {
        return Err(CoreError::Store {
            reason: "JSON blob completion was rejected".into(),
        });
    }
    let reference = BlobRef {
        hash: result.hash,
        size: result.size,
        location: result.location,
        content_type: result.content_type,
        schema_version: result.schema_version as u16,
    };
    reference.validate()?;
    Ok(reference)
}

fn default_error_kind() -> String {
    "unavailable".into()
}

pub(super) fn json_request(request: &ContractPortBridgeRequest) -> JsonPortRequest<'_> {
    JsonPortRequest {
        version: &request.version,
        call_id: &request.call_id,
        port: &request.port,
        operation: &request.operation,
        args: &request.args,
        context: JsonPortContext {
            request_id: &request.context.request_id,
            correlation_id: request.context.correlation_id.as_ref(),
            idempotency_key: request.context.idempotency_key.as_ref(),
            attempt: request.context.attempt,
            deadline_at: request
                .context
                .deadline_at
                .map(|value| value.timestamp_millis() as u64),
            trace_context: request.context.trace_context.as_ref(),
            principal: request.context.principal.as_ref(),
            baggage: request.context.baggage.as_ref(),
            metadata: request.context.metadata.as_ref(),
        },
    }
}

#[expect(
    clippy::expect_used,
    reason = "JsonPortContext is constructed only from serializable request metadata fields."
)]
fn json_context(context: &PortBridgeCallContext) -> Value {
    serde_json::to_value(JsonPortContext {
        request_id: &context.request_id,
        correlation_id: context.correlation_id.as_ref(),
        idempotency_key: context.idempotency_key.as_ref(),
        attempt: context.attempt,
        deadline_at: context
            .deadline_at
            .map(|value| value.timestamp_millis() as u64),
        trace_context: context.trace_context.as_ref(),
        principal: context.principal.as_ref(),
        baggage: context.baggage.as_ref(),
        metadata: context.metadata.as_ref(),
    })
    .expect("port bridge context is serializable")
}

fn json_error(error: JsonPortError) -> PortBridgeError {
    PortBridgeError {
        code: error.code,
        message: error.message,
        kind: error.kind,
        retryable: error.retryable,
        terminal: error.terminal,
        details: error.details,
        correlation_id: error.correlation_id,
    }
}

#[async_trait]
impl PortBridgeTransport for JsonPortBridgeClient {
    async fn invoke(&self, request: ContractPortBridgeRequest) -> Result<Value, CoreError> {
        let response: JsonPortReply = self
            .post_json(
                "Invoke",
                &json_request(&request),
                request.context.deadline_at,
            )
            .await?;
        if response.ok {
            return match response.payload {
                JsonPayload::Present(payload) => Ok(payload),
                JsonPayload::Missing => Err(CoreError::Store {
                    reason: "JSON port bridge omitted payload".into(),
                }),
            };
        }
        let error = response.error.ok_or_else(|| CoreError::Store {
            reason: "JSON port bridge omitted error".into(),
        })?;
        Err(remote_core_error(json_error(error)))
    }

    async fn capabilities(&self) -> Result<Vec<String>, CoreError> {
        let response: JsonCapabilities = self
            .post_json("Capabilities", &serde_json::json!({}), None)
            .await?;
        let mut values = response.ports;
        values.extend(response.capabilities);
        values.sort_unstable();
        values.dedup();
        Ok(values)
    }

    async fn health(&self) -> Result<PortBridgeHealth, CoreError> {
        let response: JsonHealth = self
            .post_json("Health", &serde_json::json!({}), None)
            .await?;
        Ok(PortBridgeHealth {
            ok: response.ok,
            status: response.status,
            reason: response.reason,
        })
    }

    async fn put_blob(&self, context: &NodeContext, blob: BlobInput) -> Result<BlobRef, CoreError> {
        self.put_blob_json(context, blob).await
    }

    async fn get_blob(
        &self,
        context: &NodeContext,
        reference: &BlobRef,
    ) -> Result<Vec<u8>, CoreError> {
        self.get_blob_json(context, reference).await
    }

    async fn open_stream(
        &self,
        request: ContractPortBridgeRequest,
        initial_credit: u32,
    ) -> Result<ContractPortBridgeStream, CoreError> {
        if initial_credit == 0 {
            return Err(CoreError::InvalidCommand {
                reason: "JSON port bridge initial stream credit must be greater than zero".into(),
            });
        }
        let opened: JsonStreamOpenReply = self
            .post_json(
                "OpenStream",
                &JsonStreamOpen {
                    request: json_request(&request),
                    after_sequence: 0,
                    initial_credit,
                },
                request.context.deadline_at,
            )
            .await?;
        if opened.stream_id.trim().is_empty() {
            return Err(CoreError::Store {
                reason: "JSON port bridge omitted stream id".into(),
            });
        }
        let mut pending = VecDeque::new();
        for event in opened.events {
            pending.push_back(Ok(json_stream_event(event)?));
        }
        let state = JsonStreamState {
            client: self.clone(),
            stream_id: opened.stream_id,
            pending,
            request_done: false,
            replenish: false,
            last_sequence: None,
        };
        Ok(Box::pin(stream::unfold(state, next_json_stream)))
    }
}

struct JsonStreamState {
    client: JsonPortBridgeClient,
    stream_id: String,
    pending: VecDeque<Result<ContractPortBridgeStreamEvent, CoreError>>,
    request_done: bool,
    replenish: bool,
    last_sequence: Option<u64>,
}

async fn next_json_stream(
    mut state: JsonStreamState,
) -> Option<(
    Result<ContractPortBridgeStreamEvent, CoreError>,
    JsonStreamState,
)> {
    if let Some(event) = state.pending.pop_front() {
        if let Ok(ContractPortBridgeStreamEvent::Item { sequence, .. }) = &event {
            state.replenish = true;
            state.last_sequence = Some(*sequence);
        }
        return Some((event, state));
    }
    if state.request_done {
        return None;
    }
    if state.replenish {
        for command in [
            JsonStreamCommandValue {
                r#type: "ack".into(),
                amount: None,
                sequence: state.last_sequence,
                reason: None,
            },
            JsonStreamCommandValue {
                r#type: "credit".into(),
                amount: Some(1),
                sequence: None,
                reason: None,
            },
        ] {
            let command_body = JsonStreamCommand {
                stream_id: state.stream_id.clone(),
                command,
            };
            let command_request = state.client.post_json::<_, JsonStreamCommandReply>(
                "StreamCommand",
                &command_body,
                None,
            );
            match command_request.await {
                Ok(reply) if reply.accepted => {}
                Ok(_) => {
                    return Some((
                        Err(CoreError::Store {
                            reason: "JSON port bridge rejected a stream command".into(),
                        }),
                        JsonStreamState {
                            request_done: true,
                            ..state
                        },
                    ));
                }
                Err(error) => {
                    return Some((
                        Err(error),
                        JsonStreamState {
                            request_done: true,
                            ..state
                        },
                    ));
                }
            }
        }
        state.replenish = false;
    }
    let reply: Result<JsonStreamPollReply, CoreError> = state
        .client
        .post_json(
            "StreamPoll",
            &JsonStreamPoll {
                stream_id: state.stream_id.clone(),
                max_items: 1,
                wait_ms: 30_000,
            },
            None,
        )
        .await;
    match reply {
        Ok(reply) => {
            state.request_done = reply.done;
            for event in reply.events {
                match json_stream_event(event) {
                    Ok(event) => state.pending.push_back(Ok(event)),
                    Err(error) => state.pending.push_back(Err(error)),
                }
            }
            if state.pending.is_empty() && state.request_done {
                None
            } else {
                Box::pin(next_json_stream(state)).await
            }
        }
        Err(error) => Some((
            Err(error),
            JsonStreamState {
                request_done: true,
                ..state
            },
        )),
    }
}

#[derive(Deserialize)]
struct JsonStreamCommandReply {
    #[serde(default)]
    accepted: bool,
}

/// Replays every reply decoder of the JSON port bridge over untrusted bytes.
///
/// A remote bridge may answer any call with any reply shape, so the fuzzing harness decodes the
/// body as each shape the client accepts, including the blob reference validation, without opening
/// a connection. The body is accepted when at least one shape decodes.
#[cfg(all(any(fuzzing, test), feature = "plugin-manager"))]
pub struct JsonReplyDecoder;

#[cfg(all(any(fuzzing, test), feature = "plugin-manager"))]
impl JsonReplyDecoder {
    pub fn decode(body: &[u8]) -> Result<(), serde_json::Error> {
        let outcomes = [
            Self::shape::<JsonPortReply>(body),
            Self::shape::<JsonCapabilities>(body),
            Self::shape::<JsonHealth>(body),
            Self::shape::<JsonBlobSession>(body),
            Self::shape::<JsonBlobAck>(body),
            Self::blob_reference(body),
            Self::shape::<JsonStreamOpenReply>(body),
            Self::shape::<JsonStreamPollReply>(body),
            Self::shape::<JsonStreamCommandReply>(body),
        ];
        let mut accepted = false;
        let mut last_error = None;
        for outcome in outcomes {
            match outcome {
                Ok(()) => accepted = true,
                Err(error) => last_error = Some(error),
            }
        }
        match last_error {
            Some(error) if !accepted => Err(error),
            _ => Ok(()),
        }
    }

    fn shape<Reply: DeserializeOwned>(body: &[u8]) -> Result<(), serde_json::Error> {
        serde_json::from_slice::<Reply>(body).map(drop)
    }

    fn blob_reference(body: &[u8]) -> Result<(), serde_json::Error> {
        let result = serde_json::from_slice::<JsonBlobResult>(body)?;
        drop(json_blob_ref(result));
        Ok(())
    }
}

fn json_stream_event(event: JsonStreamEvent) -> Result<ContractPortBridgeStreamEvent, CoreError> {
    match event {
        JsonStreamEvent::Opened { stream_id } => {
            Ok(ContractPortBridgeStreamEvent::Opened { stream_id })
        }
        JsonStreamEvent::Item { sequence, payload } => {
            Ok(ContractPortBridgeStreamEvent::Item { sequence, payload })
        }
        JsonStreamEvent::Completed { sequence } => {
            Ok(ContractPortBridgeStreamEvent::Completed { sequence })
        }
        JsonStreamEvent::Error { error } => Ok(ContractPortBridgeStreamEvent::Error(
            remote_core_error(json_error(error)),
        )),
    }
}
