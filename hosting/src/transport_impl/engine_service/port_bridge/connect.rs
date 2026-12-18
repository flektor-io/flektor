//! HTTP/1.1 Connect transport for the port-bridge contract.

use crate::contracts::port_bridge::{
    PortBridgeHealth, PortBridgeRequest as ContractPortBridgeRequest,
    PortBridgeStream as ContractPortBridgeStream, PortBridgeTransport,
};
use crate::contracts::ports::{
    BlobInput, BlobRef, BlobTransferConfig, IDENTITY_HEADER, IdentityClaims,
    MAX_BLOB_TRANSFER_BYTES, RequestIdentitySigner,
};
use crate::contracts::tls;
use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use crate::transport_impl::flektor_port_bridge_v1 as pb;
use crate::transport_impl::port_bridge::conversion::{
    blob_ref_from_result, blob_transfer_id, decode_reply, remote_core_error, to_client_request,
    to_proto_context, to_proto_request, validate_uploaded_reference,
};
use crate::transport_impl::port_bridge::{
    BLOB_TRANSFER_DOWNLOAD, BLOB_TRANSFER_UPLOAD, PORT_BRIDGE_AUDIENCE, PortBridgeCallContext,
    PortBridgeClientError, PortBridgeReply, PortBridgeRequest,
};
use async_trait::async_trait;
use chrono::Utc;
use prost::Message;
use serde_json::Value;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[derive(Clone)]
pub struct ConnectPortBridgeClient {
    pub(super) endpoint: String,
    client: reqwest::Client,
    pub(super) authorization: Option<String>,
    identity_signer: Option<Arc<dyn RequestIdentitySigner>>,
    identity_subject: Option<String>,
    blob_transfer: BlobTransferConfig,
}

impl ConnectPortBridgeClient {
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
            .map_err(|source| Self::http_error(&endpoint, "client construction", source))?;
        Ok(Self {
            endpoint,
            client,
            authorization: None,
            identity_signer: None,
            identity_subject: None,
            blob_transfer: BlobTransferConfig::default(),
        })
    }

    pub fn with_identity_signer(
        mut self,
        signer: Arc<dyn RequestIdentitySigner>,
        subject: impl Into<String>,
    ) -> Self {
        self.identity_signer = Some(signer);
        self.identity_subject = Some(subject.into());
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

    pub async fn abort_blob(
        &self,
        context: &PortBridgeCallContext,
        transfer_id: impl Into<String>,
        reason: impl Into<String>,
        retryable: bool,
    ) -> Result<(), PortBridgeClientError> {
        let _: () = self
            .unary(
                "AbortBlobTransfer",
                pb::BlobTransferAbort {
                    transfer_id: transfer_id.into(),
                    reason: reason.into(),
                    retryable,
                },
                Some(context),
            )
            .await?;
        Ok(())
    }

    pub async fn invoke(
        &self,
        request: PortBridgeRequest,
    ) -> Result<PortBridgeReply, PortBridgeClientError> {
        let context = request.context.clone();
        let response: pb::PortReply = self
            .unary("Invoke", to_proto_request(request), Some(&context))
            .await?;
        decode_reply(response)
    }

    pub async fn put_blob(
        &self,
        context: &PortBridgeCallContext,
        blob: BlobInput,
    ) -> Result<BlobRef, PortBridgeClientError> {
        self.put_blob_resumable(context, blob, 0).await
    }

    pub async fn put_blob_resumable(
        &self,
        context: &PortBridgeCallContext,
        blob: BlobInput,
        after_sequence: u64,
    ) -> Result<BlobRef, PortBridgeClientError> {
        self.blob_transfer
            .validate(MAX_BLOB_TRANSFER_BYTES)
            .map_err(|error| PortBridgeClientError::Protocol(error.to_string()))?;
        if blob.bytes.len() > self.blob_transfer.max_transfer_bytes {
            return Err(PortBridgeClientError::Protocol(
                "blob transfer exceeds the configured transfer limit".into(),
            ));
        }
        let hash = BlobRef::content_hash(&blob.bytes);
        let transfer_id = blob_transfer_id(context, BLOB_TRANSFER_UPLOAD, &hash);
        let session: pb::BlobTransferSession = self
            .unary(
                "BeginBlobTransfer",
                pb::BlobTransferStart {
                    context: Some(to_proto_context(context)),
                    transfer_id: transfer_id.clone(),
                    direction: BLOB_TRANSFER_UPLOAD,
                    hash: hash.clone(),
                    total_size: blob.bytes.len() as u64,
                    location: String::new(),
                    content_type: blob.content_type.clone(),
                    schema_version: u32::from(blob.schema_version),
                    chunk_size: self.blob_transfer.chunk_bytes as u32,
                    after_sequence,
                },
                Some(context),
            )
            .await?;
        if !session.accepted {
            return Err(PortBridgeClientError::Protocol(session.message));
        }

        let resume_sequence = session.next_sequence;
        let mut expected_sequence = resume_sequence;
        let mut offset = session.received_bytes;
        for (sequence, payload) in blob
            .bytes
            .chunks(self.blob_transfer.chunk_bytes)
            .enumerate()
        {
            let sequence = sequence as u64;
            if sequence < resume_sequence {
                continue;
            }
            if sequence != expected_sequence {
                return Err(PortBridgeClientError::Protocol(
                    "blob transfer session returned a non-contiguous sequence".into(),
                ));
            }
            let ack: pb::BlobTransferAck = self
                .unary(
                    "UploadBlobChunk",
                    pb::BlobTransferChunk {
                        transfer_id: transfer_id.clone(),
                        sequence,
                        offset,
                        payload: payload.to_vec(),
                        chunk_hash: BlobRef::content_hash(payload),
                    },
                    Some(context),
                )
                .await?;
            if ack.transfer_id != transfer_id
                || ack.highest_contiguous_sequence < sequence
                || ack.received_bytes != offset + payload.len() as u64
            {
                return Err(PortBridgeClientError::Protocol(
                    "blob transfer acknowledgement did not advance".into(),
                ));
            }
            offset += payload.len() as u64;
            expected_sequence += 1;
        }
        let result: pb::BlobTransferResult = self
            .unary(
                "CompleteBlobTransfer",
                pb::BlobTransferComplete {
                    transfer_id: transfer_id.clone(),
                    final_size: blob.bytes.len() as u64,
                    final_hash: hash.clone(),
                },
                Some(context),
            )
            .await?;
        if result.transfer_id != transfer_id {
            return Err(PortBridgeClientError::Protocol(
                "blob transfer completion has an unexpected transfer id".into(),
            ));
        }
        let reference = blob_ref_from_result(result)?;
        validate_uploaded_reference(&reference, &blob, &hash)?;
        Ok(reference)
    }

    pub async fn get_blob(
        &self,
        context: &PortBridgeCallContext,
        reference: &BlobRef,
    ) -> Result<Vec<u8>, PortBridgeClientError> {
        self.get_blob_resumable(context, reference, Vec::new(), 0)
            .await
    }

    pub async fn get_blob_resumable(
        &self,
        context: &PortBridgeCallContext,
        reference: &BlobRef,
        prefix: Vec<u8>,
        after_sequence: u64,
    ) -> Result<Vec<u8>, PortBridgeClientError> {
        self.blob_transfer
            .validate(MAX_BLOB_TRANSFER_BYTES)
            .map_err(|error| PortBridgeClientError::Protocol(error.to_string()))?;
        if reference.size > self.blob_transfer.max_transfer_bytes as u64 {
            return Err(PortBridgeClientError::Protocol(
                "blob transfer exceeds the configured transfer limit".into(),
            ));
        }
        if prefix.len() as u64 > reference.size {
            return Err(PortBridgeClientError::Protocol(
                "blob transfer resume prefix exceeds the reference size".into(),
            ));
        }
        let transfer_id = blob_transfer_id(context, BLOB_TRANSFER_DOWNLOAD, &reference.hash);
        let session: pb::BlobTransferSession = self
            .unary(
                "BeginBlobTransfer",
                pb::BlobTransferStart {
                    context: Some(to_proto_context(context)),
                    transfer_id: transfer_id.clone(),
                    direction: BLOB_TRANSFER_DOWNLOAD,
                    hash: reference.hash.clone(),
                    total_size: reference.size,
                    location: reference.location.clone(),
                    content_type: reference.content_type.clone(),
                    schema_version: u32::from(reference.schema_version),
                    chunk_size: self.blob_transfer.chunk_bytes as u32,
                    after_sequence,
                },
                Some(context),
            )
            .await?;
        if !session.accepted {
            return Err(PortBridgeClientError::Protocol(session.message));
        }

        if session.received_bytes != prefix.len() as u64 || session.next_sequence < after_sequence {
            return Err(PortBridgeClientError::Protocol(
                "blob transfer session does not match the requested resume point".into(),
            ));
        }
        let mut bytes = prefix;
        let mut sequence = session.next_sequence;
        let mut offset = session.received_bytes;
        while bytes.len() < reference.size as usize {
            let chunk: pb::BlobTransferChunk = self
                .unary(
                    "DownloadBlobChunk",
                    pb::BlobTransferChunkRequest {
                        transfer_id: transfer_id.clone(),
                        sequence,
                        max_bytes: self.blob_transfer.chunk_bytes as u32,
                    },
                    Some(context),
                )
                .await?;
            if chunk.transfer_id != transfer_id
                || chunk.sequence != sequence
                || chunk.offset != offset
                || chunk.payload.is_empty()
                || offset + chunk.payload.len() as u64 > reference.size
                || BlobRef::content_hash(&chunk.payload) != chunk.chunk_hash
            {
                return Err(PortBridgeClientError::Protocol(
                    "blob transfer chunk integrity check failed".into(),
                ));
            }
            bytes.extend_from_slice(&chunk.payload);
            offset += chunk.payload.len() as u64;
            sequence += 1;
        }
        if bytes.len() as u64 != reference.size || BlobRef::content_hash(&bytes) != reference.hash {
            return Err(PortBridgeClientError::Protocol(
                "blob transfer final integrity check failed".into(),
            ));
        }
        let result: pb::BlobTransferResult = self
            .unary(
                "CompleteBlobTransfer",
                pb::BlobTransferComplete {
                    transfer_id: transfer_id.clone(),
                    final_size: bytes.len() as u64,
                    final_hash: reference.hash.clone(),
                },
                Some(context),
            )
            .await?;
        if !result.accepted || result.transfer_id != transfer_id {
            return Err(PortBridgeClientError::Protocol(
                "blob transfer completion has an unexpected result".into(),
            ));
        }
        Ok(bytes)
    }

    pub async fn capabilities(&self) -> Result<Vec<String>, PortBridgeClientError> {
        let context = PortBridgeCallContext {
            request_id: "bridge-capabilities".into(),
            attempt: 1,
            ..Default::default()
        };
        let response: pb::CapabilitiesResponse = self
            .unary("Capabilities", pb::CapabilitiesRequest {}, Some(&context))
            .await?;
        Ok(response.port)
    }

    pub async fn capabilities_detailed(&self) -> Result<Vec<String>, PortBridgeClientError> {
        let context = PortBridgeCallContext {
            request_id: "bridge-capabilities".into(),
            attempt: 1,
            ..Default::default()
        };
        let response: pb::CapabilitiesResponse = self
            .unary("Capabilities", pb::CapabilitiesRequest {}, Some(&context))
            .await?;
        let mut capabilities = response.port;
        capabilities.extend(response.capability);
        capabilities.sort_unstable();
        capabilities.dedup();
        Ok(capabilities)
    }

    pub async fn health(&self) -> Result<pb::HealthResponse, PortBridgeClientError> {
        self.unary("Health", pb::HealthRequest {}, None).await
    }

    async fn unary<Req, Resp>(
        &self,
        method: &str,
        request: Req,
        context: Option<&PortBridgeCallContext>,
    ) -> Result<Resp, PortBridgeClientError>
    where
        Req: Message,
        Resp: Message + Default,
    {
        let url = format!(
            "{}/flektor.port_bridge.v1.PortBridgeService/{method}",
            self.endpoint
        );
        let mut builder = self
            .client
            .post(url)
            .header("content-type", "application/proto")
            .header("accept", "application/proto")
            .header("connect-protocol-version", "1")
            .body(request.encode_to_vec());
        if let Some(signer) = &self.identity_signer {
            let subject = self
                .identity_subject
                .as_deref()
                .filter(|value| !value.trim().is_empty())
                .ok_or_else(|| {
                    PortBridgeClientError::Protocol(
                        "port bridge identity subject is required".into(),
                    )
                })?;
            let token = signer
                .sign(IdentityClaims::at(PORT_BRIDGE_AUDIENCE, Utc::now()).with_subject(subject))
                .await
                .map_err(|_| {
                    PortBridgeClientError::Protocol("port bridge identity signing failed".into())
                })?;
            builder = builder.header(IDENTITY_HEADER, token);
        }
        if let Some(token) = &self.authorization {
            let value = if token.starts_with("Bearer ") {
                token.clone()
            } else {
                format!("Bearer {token}")
            };
            builder = builder.header("authorization", value);
        }
        if let Some(context) = context
            && let Some(deadline_at) = context.deadline_at
        {
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64;
            if deadline_at <= now {
                return Err(PortBridgeClientError::Protocol(
                    "port bridge request deadline expired".into(),
                ));
            }
            builder = builder.timeout(Duration::from_millis(deadline_at - now));
        }
        let response = builder
            .send()
            .await
            .map_err(|source| Self::http_error(&self.endpoint, method, source))?;
        let status = response.status();
        let body = response
            .bytes()
            .await
            .map_err(|source| Self::http_error(&self.endpoint, method, source))?;
        if !status.is_success() {
            return Err(PortBridgeClientError::Protocol(format!(
                "port bridge request to {} during {} returned HTTP {}",
                "<redacted>",
                method,
                status.as_u16(),
            )));
        }
        Ok(Resp::decode(body.as_ref())?)
    }

    fn http_error(
        endpoint: &str,
        operation: &str,
        source: reqwest::Error,
    ) -> PortBridgeClientError {
        PortBridgeClientError::Http {
            endpoint: endpoint.to_owned(),
            operation: operation.to_owned(),
            source,
        }
    }
}

#[async_trait]
impl PortBridgeTransport for ConnectPortBridgeClient {
    async fn invoke(&self, request: ContractPortBridgeRequest) -> Result<Value, CoreError> {
        let response = self
            .invoke(to_client_request(request))
            .await
            .map_err(|error| CoreError::Store {
                reason: error.to_string(),
            })?;
        match response {
            PortBridgeReply::Payload(value) => Ok(value),
            PortBridgeReply::Error(error) => Err(remote_core_error(error)),
        }
    }

    async fn put_blob(&self, context: &NodeContext, blob: BlobInput) -> Result<BlobRef, CoreError> {
        let request =
            ContractPortBridgeRequest::new(context, "blobStorePort", "putIfAbsent", Value::Null);
        ConnectPortBridgeClient::put_blob(self, &to_client_request(request).context, blob)
            .await
            .map_err(|error| CoreError::Store {
                reason: error.to_string(),
            })
    }

    async fn get_blob(
        &self,
        context: &NodeContext,
        reference: &BlobRef,
    ) -> Result<Vec<u8>, CoreError> {
        let request = ContractPortBridgeRequest::new(context, "blobStorePort", "get", Value::Null);
        ConnectPortBridgeClient::get_blob(self, &to_client_request(request).context, reference)
            .await
            .map_err(|error| CoreError::Store {
                reason: error.to_string(),
            })
    }

    async fn capabilities(&self) -> Result<Vec<String>, CoreError> {
        self.capabilities().await.map_err(|error| CoreError::Store {
            reason: error.to_string(),
        })
    }

    async fn capabilities_detailed(&self) -> Result<Vec<String>, CoreError> {
        ConnectPortBridgeClient::capabilities_detailed(self)
            .await
            .map_err(|error| CoreError::Store {
                reason: error.to_string(),
            })
    }

    async fn health(&self) -> Result<PortBridgeHealth, CoreError> {
        let health = self.health().await.map_err(|error| CoreError::Store {
            reason: error.to_string(),
        })?;
        Ok(PortBridgeHealth {
            ok: health.ok,
            status: health.status,
            reason: (!health.reason.is_empty()).then_some(health.reason),
        })
    }

    async fn open_stream(
        &self,
        _request: ContractPortBridgeRequest,
        _initial_credit: u32,
    ) -> Result<ContractPortBridgeStream, CoreError> {
        Err(CoreError::Store {
            reason: "port bridge Connect HTTP/1.1 transport does not support bidirectional streams"
                .into(),
        })
    }
}
