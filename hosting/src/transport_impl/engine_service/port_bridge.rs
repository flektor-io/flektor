use std::pin::Pin;
use tonic::transport::Error as TransportError;

use crate::contracts::port_bridge::{
    PortBridgeHealth, PortBridgeRequest as ContractPortBridgeRequest,
    PortBridgeStream as ContractPortBridgeStream,
    PortBridgeStreamEvent as ContractPortBridgeStreamEvent, PortBridgeTransport,
};
use crate::contracts::ports::{
    BlobInput, BlobRef, BlobTransferConfig, IDENTITY_HEADER, IdentityClaims,
    MAX_BLOB_TRANSFER_BYTES, RequestIdentitySigner,
};
use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use async_trait::async_trait;
use chrono::Utc;
use futures::{Stream, StreamExt, stream};
use serde_json::Value;
use std::sync::Arc;
use thiserror::Error;
use tokio::sync::mpsc;
use tonic::{Request, Status, metadata::MetadataValue, transport::Channel};

use crate::transport_impl::flektor_port_bridge_v1 as pb;

pub const PORT_BRIDGE_PROTOCOL: &str = "flektor.port_bridge.v1";
pub const PORT_BRIDGE_VERSION: &str = "1";
pub const JSON_PORT_BRIDGE_MAX_BODY_BYTES: usize = 16 * 1024 * 1024;
const PORT_BRIDGE_AUDIENCE: &str = "flektor-port-bridge";
const BLOB_TRANSFER_UPLOAD: i32 = 0;
const BLOB_TRANSFER_DOWNLOAD: i32 = 1;

#[derive(Debug, Error)]
pub enum PortBridgeClientError {
    #[error("port bridge transport failed: <redacted>")]
    Transport(#[from] TransportError),
    #[error("port bridge RPC failed: <redacted>")]
    Rpc(#[from] Status),
    #[error("port bridge HTTP transport failed for <redacted> during {operation}: <redacted>")]
    Http {
        endpoint: String,
        operation: String,
        #[source]
        source: reqwest::Error,
    },
    #[error("port bridge protobuf failed: <redacted>")]
    Protobuf(#[from] prost::DecodeError),
    #[error("port bridge payload failed to encode or decode: <redacted>")]
    Json(#[from] serde_json::Error),
    #[error("port bridge protocol error: <redacted>")]
    Protocol(String),
}

#[derive(Clone, Debug, Default)]
pub struct PortBridgeCallContext {
    pub request_id: String,
    pub correlation_id: Option<String>,
    pub idempotency_key: Option<String>,
    pub attempt: u32,
    pub deadline_at: Option<u64>,
    pub trace_context: Option<Value>,
    pub principal: Option<Value>,
    pub baggage: Option<Value>,
    pub metadata: Option<Value>,
}

#[derive(Clone, Debug)]
pub struct PortBridgeRequest {
    pub version: String,
    pub call_id: String,
    pub port: String,
    pub operation: String,
    pub args: Value,
    pub context: PortBridgeCallContext,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PortBridgeError {
    pub code: String,
    pub message: String,
    pub kind: String,
    pub retryable: bool,
    pub terminal: bool,
    pub details: Option<Value>,
    pub correlation_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum PortBridgeReply {
    Payload(Value),
    Error(PortBridgeError),
}

#[derive(Clone, Debug, PartialEq)]
pub enum PortBridgeStreamEvent {
    Opened { stream_id: String },
    Item { sequence: u64, payload: Value },
    Completed { sequence: u64 },
    Error(PortBridgeError),
}

pub type PortBridgeStream =
    Pin<Box<dyn Stream<Item = Result<PortBridgeStreamEvent, PortBridgeClientError>> + Send>>;

#[derive(Clone, Copy, Debug, Default)]
pub struct PortBridgeStreamPolicy {
    pub auto_credit: bool,
    pub auto_ack: bool,
}

#[derive(Clone)]
pub struct PortBridgeStreamControl {
    sender: mpsc::Sender<pb::PortStreamCommand>,
}

impl PortBridgeStreamControl {
    pub async fn credit(&self, amount: u32) -> Result<(), PortBridgeClientError> {
        if amount == 0 {
            return Err(PortBridgeClientError::Protocol(
                "stream credit must be greater than zero".into(),
            ));
        }
        self.sender
            .send(pb::PortStreamCommand {
                command: Some(pb::port_stream_command::Command::Credit(Box::new(
                    pb::StreamCredit { amount },
                ))),
            })
            .await
            .map_err(|_| PortBridgeClientError::Protocol("stream command channel closed".into()))
    }

    pub async fn ack(&self, sequence: u64) -> Result<(), PortBridgeClientError> {
        self.sender
            .send(pb::PortStreamCommand {
                command: Some(pb::port_stream_command::Command::Ack(Box::new(
                    pb::StreamAck { sequence },
                ))),
            })
            .await
            .map_err(|_| PortBridgeClientError::Protocol("stream command channel closed".into()))
    }

    pub async fn cancel(&self, reason: impl Into<String>) -> Result<(), PortBridgeClientError> {
        self.sender
            .send(pb::PortStreamCommand {
                command: Some(pb::port_stream_command::Command::Cancel(Box::new(
                    pb::StreamCancel {
                        reason: reason.into(),
                    },
                ))),
            })
            .await
            .map_err(|_| PortBridgeClientError::Protocol("stream command channel closed".into()))
    }

    pub async fn close(&self) -> Result<(), PortBridgeClientError> {
        self.sender
            .send(pb::PortStreamCommand {
                command: Some(pb::port_stream_command::Command::Close(Box::new(()))),
            })
            .await
            .map_err(|_| PortBridgeClientError::Protocol("stream command channel closed".into()))
    }
}

#[derive(Clone)]
pub struct PortBridgeClient {
    inner: pb::port_bridge_service_client::PortBridgeServiceClient<Channel>,
    authorization: Option<String>,
    identity_signer: Option<Arc<dyn RequestIdentitySigner>>,
    identity_subject: Option<String>,
    blob_transfer: BlobTransferConfig,
}

impl PortBridgeClient {
    pub async fn connect(endpoint: impl Into<String>) -> Result<Self, PortBridgeClientError> {
        let inner =
            pb::port_bridge_service_client::PortBridgeServiceClient::connect(endpoint.into())
                .await?;
        Ok(Self {
            inner,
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
        self.inner
            .clone()
            .abort_blob_transfer(
                self.authorize(
                    with_timeout(
                        Request::new(pb::BlobTransferAbort {
                            transfer_id: transfer_id.into(),
                            reason: reason.into(),
                            retryable,
                        }),
                        context,
                    ),
                    context,
                )
                .await?,
            )
            .await?;
        Ok(())
    }

    pub async fn invoke(
        &self,
        request: PortBridgeRequest,
    ) -> Result<PortBridgeReply, PortBridgeClientError> {
        let context = request.context.clone();
        let response = self
            .inner
            .clone()
            .invoke(
                self.authorize(
                    with_timeout(Request::new(to_proto_request(request)), &context),
                    &context,
                )
                .await?,
            )
            .await?
            .into_inner();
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
        let start = pb::BlobTransferStart {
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
        };

        let (sender, receiver) = mpsc::channel(8);
        let input = stream::unfold(receiver, |mut receiver| async {
            receiver.recv().await.map(|command| (command, receiver))
        });
        let request = self
            .authorize(with_timeout(Request::new(input), context), context)
            .await?;
        let mut response = self
            .inner
            .clone()
            .transfer_blob(request)
            .await?
            .into_inner();
        sender
            .send(pb::BlobTransferCommand {
                command: Some(pb::blob_transfer_command::Command::Start(Box::new(start))),
            })
            .await
            .map_err(|_| PortBridgeClientError::Protocol("blob transfer channel closed".into()))?;
        let session = next_blob_session(&mut response, &transfer_id).await?;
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
            sender
                .send(pb::BlobTransferCommand {
                    command: Some(pb::blob_transfer_command::Command::Chunk(Box::new(
                        pb::BlobTransferChunk {
                            transfer_id: transfer_id.clone(),
                            sequence,
                            offset,
                            payload: payload.to_vec(),
                            chunk_hash: BlobRef::content_hash(payload),
                        },
                    ))),
                })
                .await
                .map_err(|_| {
                    PortBridgeClientError::Protocol("blob transfer channel closed".into())
                })?;
            let ack = next_blob_ack(&mut response, &transfer_id).await?;
            // Advance only after the receiver confirms this exact contiguous prefix and byte
            // count; the next chunk's sequence is relative to the acknowledged transfer state.
            if ack.highest_contiguous_sequence < sequence
                || ack.received_bytes != offset + payload.len() as u64
            {
                return Err(PortBridgeClientError::Protocol(
                    "blob transfer acknowledgement did not advance".into(),
                ));
            }
            offset += payload.len() as u64;
            expected_sequence += 1;
        }
        sender
            .send(pb::BlobTransferCommand {
                command: Some(pb::blob_transfer_command::Command::Complete(Box::new(
                    pb::BlobTransferComplete {
                        transfer_id: transfer_id.clone(),
                        final_size: blob.bytes.len() as u64,
                        final_hash: hash.clone(),
                    },
                ))),
            })
            .await
            .map_err(|_| PortBridgeClientError::Protocol("blob transfer channel closed".into()))?;
        let result = next_blob_result(&mut response, &transfer_id).await?;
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
        let start = pb::BlobTransferStart {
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
        };
        let (sender, receiver) = mpsc::channel(8);
        let input = stream::unfold(receiver, |mut receiver| async {
            receiver.recv().await.map(|command| (command, receiver))
        });
        let request = self
            .authorize(with_timeout(Request::new(input), context), context)
            .await?;
        let mut response = self
            .inner
            .clone()
            .transfer_blob(request)
            .await?
            .into_inner();
        sender
            .send(pb::BlobTransferCommand {
                command: Some(pb::blob_transfer_command::Command::Start(Box::new(start))),
            })
            .await
            .map_err(|_| PortBridgeClientError::Protocol("blob transfer channel closed".into()))?;
        let session = next_blob_session(&mut response, &transfer_id).await?;
        if !session.accepted {
            return Err(PortBridgeClientError::Protocol(session.message));
        }
        let mut credit_remaining = self.blob_transfer.in_flight_bytes as u64;
        sender
            .send(pb::BlobTransferCommand {
                command: Some(pb::blob_transfer_command::Command::Credit(Box::new(
                    pb::BlobTransferCredit {
                        credit_bytes: self.blob_transfer.in_flight_bytes as u64,
                    },
                ))),
            })
            .await
            .map_err(|_| PortBridgeClientError::Protocol("blob transfer channel closed".into()))?;

        if session.received_bytes != prefix.len() as u64 || session.next_sequence < after_sequence {
            return Err(PortBridgeClientError::Protocol(
                "blob transfer session does not match the requested resume point".into(),
            ));
        }
        let mut bytes = prefix;
        let mut expected_sequence = session.next_sequence;
        let mut expected_offset = session.received_bytes;
        while let Some(event) = response.message().await? {
            match event.event {
                Some(pb::blob_transfer_event::Event::Chunk(chunk)) => {
                    if chunk.transfer_id != transfer_id
                        || chunk.sequence != expected_sequence
                        || chunk.offset != expected_offset
                        || expected_offset + chunk.payload.len() as u64 > reference.size
                        || BlobRef::content_hash(&chunk.payload) != chunk.chunk_hash
                    {
                        return Err(PortBridgeClientError::Protocol(
                            "blob transfer chunk integrity check failed".into(),
                        ));
                    }
                    expected_offset += chunk.payload.len() as u64;
                    expected_sequence += 1;
                    bytes.extend_from_slice(&chunk.payload);
                    credit_remaining = credit_remaining.saturating_sub(chunk.payload.len() as u64);
                    if bytes.len() < reference.size as usize && credit_remaining == 0 {
                        sender
                            .send(pb::BlobTransferCommand {
                                command: Some(pb::blob_transfer_command::Command::Ack(Box::new(
                                    pb::StreamAck {
                                        sequence: chunk.sequence,
                                    },
                                ))),
                            })
                            .await
                            .map_err(|_| {
                                PortBridgeClientError::Protocol(
                                    "blob transfer channel closed".into(),
                                )
                            })?;
                        sender
                            .send(pb::BlobTransferCommand {
                                command: Some(pb::blob_transfer_command::Command::Credit(
                                    Box::new(pb::BlobTransferCredit {
                                        credit_bytes: self.blob_transfer.in_flight_bytes as u64,
                                    }),
                                )),
                            })
                            .await
                            .map_err(|_| {
                                PortBridgeClientError::Protocol(
                                    "blob transfer channel closed".into(),
                                )
                            })?;
                        credit_remaining = session.credit_bytes;
                    } else if bytes.len() < reference.size as usize {
                        sender
                            .send(pb::BlobTransferCommand {
                                command: Some(pb::blob_transfer_command::Command::Ack(Box::new(
                                    pb::StreamAck {
                                        sequence: chunk.sequence,
                                    },
                                ))),
                            })
                            .await
                            .map_err(|_| {
                                PortBridgeClientError::Protocol(
                                    "blob transfer channel closed".into(),
                                )
                            })?;
                    }
                }
                Some(pb::blob_transfer_event::Event::Completed(result)) => {
                    let completed = result.clone();
                    let result = blob_ref_from_result(result)?;
                    if result.hash != reference.hash
                        || result.size != reference.size
                        || result.content_type != reference.content_type
                        || result.schema_version != reference.schema_version
                        || bytes.len() as u64 != reference.size
                        || BlobRef::content_hash(&bytes) != reference.hash
                    {
                        return Err(PortBridgeClientError::Protocol(
                            "blob transfer final integrity check failed".into(),
                        ));
                    }
                    sender
                        .send(pb::BlobTransferCommand {
                            command: Some(pb::blob_transfer_command::Command::Complete(Box::new(
                                pb::BlobTransferComplete {
                                    transfer_id: transfer_id.clone(),
                                    final_size: bytes.len() as u64,
                                    final_hash: completed.hash,
                                },
                            ))),
                        })
                        .await
                        .map_err(|_| {
                            PortBridgeClientError::Protocol("blob transfer channel closed".into())
                        })?;
                    return Ok(bytes);
                }
                Some(pb::blob_transfer_event::Event::Error(error)) => {
                    return Err(PortBridgeClientError::Protocol(error.message));
                }
                Some(pb::blob_transfer_event::Event::Ack(_))
                | Some(pb::blob_transfer_event::Event::Session(_))
                | None => {}
            }
        }
        Err(PortBridgeClientError::Protocol(
            "blob download ended before completion".into(),
        ))
    }

    pub async fn open_stream(
        &self,
        request: PortBridgeRequest,
        initial_credit: u32,
    ) -> Result<PortBridgeStream, PortBridgeClientError> {
        let (stream, _) = self
            .open_stream_with_policy(
                request,
                initial_credit,
                PortBridgeStreamPolicy {
                    auto_credit: true,
                    auto_ack: true,
                },
            )
            .await?;
        Ok(stream)
    }

    pub async fn open_stream_with_policy(
        &self,
        request: PortBridgeRequest,
        initial_credit: u32,
        policy: PortBridgeStreamPolicy,
    ) -> Result<(PortBridgeStream, PortBridgeStreamControl), PortBridgeClientError> {
        let context = request.context.clone();
        let open = pb::PortStreamCommand {
            command: Some(pb::port_stream_command::Command::Open(Box::new(
                pb::StreamOpen {
                    request: Some(to_proto_request(request)),
                    after_sequence: 0,
                    initial_credit,
                },
            ))),
        };
        let (sender, receiver) = mpsc::channel(64);
        let control = PortBridgeStreamControl {
            sender: sender.clone(),
        };
        sender
            .send(open)
            .await
            .map_err(|_| PortBridgeClientError::Protocol("stream command channel closed".into()))?;
        let input = stream::unfold(receiver, |mut receiver| async {
            receiver.recv().await.map(|command| (command, receiver))
        });
        let response = self
            .inner
            .clone()
            .open_stream(
                self.authorize(with_timeout(Request::new(input), &context), &context)
                    .await?,
            )
            .await?
            .into_inner();
        let decoded = response.map(move |event| {
            let decoded = decode_stream_event(event);
            if let Ok(PortBridgeStreamEvent::Item { sequence, .. }) = &decoded {
                if policy.auto_credit {
                    let _ = sender.try_send(pb::PortStreamCommand {
                        command: Some(pb::port_stream_command::Command::Credit(Box::new(
                            pb::StreamCredit { amount: 1 },
                        ))),
                    });
                }
                if policy.auto_ack {
                    let _ = sender.try_send(pb::PortStreamCommand {
                        command: Some(pb::port_stream_command::Command::Ack(Box::new(
                            pb::StreamAck {
                                sequence: *sequence,
                            },
                        ))),
                    });
                }
            }
            decoded
        });
        Ok((Box::pin(decoded), control))
    }

    pub async fn capabilities(&self) -> Result<Vec<String>, PortBridgeClientError> {
        let context = PortBridgeCallContext {
            request_id: "bridge-capabilities".into(),
            attempt: 1,
            ..Default::default()
        };
        Ok(self
            .inner
            .clone()
            .capabilities(
                self.authorize(Request::new(pb::CapabilitiesRequest {}), &context)
                    .await?,
            )
            .await?
            .into_inner()
            .port)
    }

    pub async fn capabilities_detailed(&self) -> Result<Vec<String>, PortBridgeClientError> {
        let context = PortBridgeCallContext {
            request_id: "bridge-capabilities".into(),
            attempt: 1,
            ..Default::default()
        };
        let response = self
            .inner
            .clone()
            .capabilities(
                self.authorize(Request::new(pb::CapabilitiesRequest {}), &context)
                    .await?,
            )
            .await?
            .into_inner();
        let mut capabilities = response.port;
        capabilities.extend(response.capability);
        capabilities.sort_unstable();
        capabilities.dedup();
        Ok(capabilities)
    }

    pub async fn health(&self) -> Result<pb::HealthResponse, PortBridgeClientError> {
        Ok(self
            .inner
            .clone()
            .health(Request::new(pb::HealthRequest {}))
            .await?
            .into_inner())
    }

    async fn authorize<T>(
        &self,
        mut request: Request<T>,
        _context: &PortBridgeCallContext,
    ) -> Result<Request<T>, PortBridgeClientError> {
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
            if let Ok(value) = MetadataValue::try_from(token) {
                request.metadata_mut().insert(IDENTITY_HEADER, value);
            }
        }
        if let Some(token) = &self.authorization {
            let value = if token.starts_with("Bearer ") {
                token.clone()
            } else {
                format!("Bearer {token}")
            };
            if let Ok(value) = MetadataValue::try_from(value) {
                request.metadata_mut().insert("authorization", value);
            }
        }
        Ok(request)
    }
}

mod connect;
pub use connect::ConnectPortBridgeClient;

mod json;
pub use json::JsonPortBridgeClient;
#[cfg(all(fuzzing, feature = "plugin-manager"))]
pub use json::JsonReplyDecoder;
#[cfg(test)]
use json::{JsonStreamOpen, json_request};

#[async_trait]
impl PortBridgeTransport for PortBridgeClient {
    async fn invoke(&self, request: ContractPortBridgeRequest) -> Result<Value, CoreError> {
        let response = PortBridgeClient::invoke(self, to_client_request(request))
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
        PortBridgeClient::put_blob(self, &to_client_request(request).context, blob)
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
        PortBridgeClient::get_blob(self, &to_client_request(request).context, reference)
            .await
            .map_err(|error| CoreError::Store {
                reason: error.to_string(),
            })
    }

    async fn capabilities(&self) -> Result<Vec<String>, CoreError> {
        PortBridgeClient::capabilities(self)
            .await
            .map_err(|error| CoreError::Store {
                reason: error.to_string(),
            })
    }

    async fn capabilities_detailed(&self) -> Result<Vec<String>, CoreError> {
        PortBridgeClient::capabilities_detailed(self)
            .await
            .map_err(|error| CoreError::Store {
                reason: error.to_string(),
            })
    }

    async fn health(&self) -> Result<PortBridgeHealth, CoreError> {
        let health = PortBridgeClient::health(self)
            .await
            .map_err(|error| CoreError::Store {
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
        request: ContractPortBridgeRequest,
        initial_credit: u32,
    ) -> Result<ContractPortBridgeStream, CoreError> {
        let stream =
            PortBridgeClient::open_stream(self, to_client_request(request), initial_credit)
                .await
                .map_err(|error| CoreError::Store {
                    reason: error.to_string(),
                })?;
        Ok(Box::pin(stream.map(|item| match item {
            Ok(event) => Ok(match event {
                PortBridgeStreamEvent::Opened { stream_id } => {
                    ContractPortBridgeStreamEvent::Opened { stream_id }
                }
                PortBridgeStreamEvent::Item { sequence, payload } => {
                    ContractPortBridgeStreamEvent::Item { sequence, payload }
                }
                PortBridgeStreamEvent::Completed { sequence } => {
                    ContractPortBridgeStreamEvent::Completed { sequence }
                }
                PortBridgeStreamEvent::Error(error) => {
                    ContractPortBridgeStreamEvent::Error(remote_core_error(error))
                }
            }),
            Err(error) => Err(CoreError::Store {
                reason: error.to_string(),
            }),
        })))
    }
}

mod conversion;
use conversion::*;

#[cfg(test)]
mod equivalence_tests;

#[cfg(test)]
mod tests {
    use axum::http::StatusCode as HttpStatusCode;
    use std::collections::BTreeMap;

    use axum::{Router, routing::post};
    use prost::Message;
    use serde_json::Value;
    use tokio::net::TcpListener;

    use super::{JSON_PORT_BRIDGE_MAX_BODY_BYTES, JsonStreamOpen};
    use crate::contracts::port_bridge::{
        PortBridgeCallContext as ContractCallContext,
        PortBridgeRequest as ContractPortBridgeRequest,
    };
    use crate::contracts::ports::{
        BLOB_SCHEMA_VERSION, BlobInput, BlobRef, BlobTransferConfig,
        DEFAULT_BLOB_TRANSFER_CHUNK_BYTES, MAX_BLOB_TRANSFER_CHUNK_BYTES,
        MIN_BLOB_TRANSFER_CHUNK_BYTES,
    };
    use crate::domain::error::{CoreError, ErrorCode, ErrorPhase, FlektorError};
    use crate::transport_impl::engine_service::port_bridge::{
        ConnectPortBridgeClient, PortBridgeCallContext, PortBridgeClient, PortBridgeClientError,
        PortBridgeError, PortBridgeReply, PortBridgeStreamControl, blob_ref_from_result,
        blob_transfer_id, decode_error, decode_reply, decode_stream_event, json_request, pb,
        remote_core_error, to_client_context, to_client_request, to_proto_context,
        to_proto_request, validate_uploaded_reference, with_timeout,
    };
    use chrono::Utc;
    use tokio::sync::mpsc;
    use tonic::Request;

    #[test]
    fn decodes_payload_replies() {
        let reply = decode_reply(pb::PortReply {
            outcome: Some(pb::port_reply::Outcome::PayloadJson(
                br#"{"ok":true}"#.to_vec(),
            )),
        })
        .expect("payload reply");

        assert_eq!(
            reply,
            PortBridgeReply::Payload(serde_json::json!({"ok": true}))
        );
    }

    #[test]
    fn remote_provider_error_maps_to_catalog_code_and_preserves_safe_origin_and_correlation() {
        // Arrange
        let remote_error = PortBridgeError {
            code: "connector.sql.CONNECTION_TIMEOUT".into(),
            message: "connection failed; password=hidden".into(),
            kind: "transient".into(),
            retryable: false,
            terminal: true,
            details: Some(serde_json::json!({
                "attempt": 3,
                "apiKey": "hidden",
                "provider": {"reason": "connection reset"}
            })),
            correlation_id: Some("correlation-42".into()),
        };

        // Act
        let core_error = remote_core_error(remote_error);
        let envelope = FlektorError::from_core(&core_error, ErrorPhase::NodeRun);

        // Assert
        assert_eq!(envelope.code, ErrorCode::AdapterFailed);
        assert_eq!(envelope.category, "internal");
        assert_eq!(envelope.retryable, ErrorCode::AdapterFailed.is_retryable());
        assert_eq!(envelope.terminal, ErrorCode::AdapterFailed.is_terminal());
        assert_eq!(
            envelope
                .origin
                .as_ref()
                .map(|origin| origin.namespace.as_str()),
            Some("connector.sql")
        );
        assert_eq!(
            envelope.origin.as_ref().map(|origin| origin.code.as_str()),
            Some("connector.sql.CONNECTION_TIMEOUT")
        );
        assert_eq!(envelope.correlation_id.as_deref(), Some("correlation-42"));
        assert_eq!(envelope.message, "<redacted>");
        assert_eq!(envelope.details["apiKey"], "••••");
        assert_eq!(envelope.details["provider"]["reason"], "connection reset");
    }

    #[test]
    fn rejects_empty_replies_without_exposing_protocol_details() {
        // Arrange
        let reply = pb::PortReply { outcome: None };

        // Act
        let error = decode_reply(reply).expect_err("empty reply");

        // Assert
        assert!(
            matches!(&error, PortBridgeClientError::Protocol(message) if message.contains("no outcome"))
        );
        assert_eq!(error.to_string(), "port bridge protocol error: <redacted>");
    }

    #[test]
    fn blob_transfer_identity_is_stable_without_exposing_context_values() {
        // Arrange
        let context = PortBridgeCallContext {
            request_id: "request-1".into(),
            idempotency_key: Some("idempotency-1".into()),
            principal: Some(serde_json::json!({"subject":"alice"})),
            ..Default::default()
        };

        // Act
        let first = blob_transfer_id(&context, 0, "sha256:hash");
        let second = blob_transfer_id(&context, 0, "sha256:hash");
        let other_direction = blob_transfer_id(&context, 1, "sha256:hash");

        // Assert
        assert_eq!(first, second);
        assert_ne!(first, other_direction);
        assert!(first.starts_with("blob-v1:"));
        assert!(!first.contains("alice"));
        assert!(!first.contains("idempotency-1"));
    }

    #[test]
    fn blob_transfer_session_and_result_preserve_additive_resume_fields() {
        // Arrange
        let session = pb::BlobTransferSession {
            transfer_id: "transfer".into(),
            next_sequence: 4,
            received_bytes: 1024,
            ..Default::default()
        };
        let result = pb::BlobTransferResult {
            transfer_id: "transfer".into(),
            ..Default::default()
        };

        // Act
        let decoded_session = pb::BlobTransferSession::decode(session.encode_to_vec().as_slice())
            .expect("session round trip");
        let decoded_result = pb::BlobTransferResult::decode(result.encode_to_vec().as_slice())
            .expect("result round trip");

        // Assert
        assert_eq!(decoded_session.next_sequence, 4);
        assert_eq!(decoded_session.received_bytes, 1024);
        assert_eq!(decoded_result.transfer_id, "transfer");
    }

    #[test]
    fn connect_blob_transfer_config_rejects_invalid_limits_before_network_use() {
        // Arrange
        let client = ConnectPortBridgeClient::connect("http://127.0.0.1:1").expect("client");
        let config = BlobTransferConfig {
            chunk_bytes: 1,
            ..Default::default()
        };

        // Act
        let result = client.with_blob_transfer_config(config);

        let error = match result {
            Err(error) => error,
            Ok(_) => panic!("invalid config was accepted"),
        };

        // Assert
        assert!(matches!(
            &error,
            PortBridgeClientError::Protocol(message) if !message.contains("chunk_bytes")
        ));
        assert_eq!(error.to_string(), "port bridge protocol error: <redacted>");
    }

    #[tokio::test]
    async fn connect_http_health_round_trips_and_preserves_endpoint_context() {
        // Arrange
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind test server");
        let address = listener.local_addr().expect("test server address");
        let endpoint = format!("http://{address}/");
        let app = Router::new().route(
            "/flektor.port_bridge.v1.PortBridgeService/Health",
            post(|| async {
                (
                    [("content-type", "application/proto")],
                    pb::HealthResponse {
                        ok: true,
                        status: "ready".into(),
                        reason: String::new(),
                    }
                    .encode_to_vec(),
                )
            }),
        );
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.expect("test server");
        });
        let client = ConnectPortBridgeClient::connect(&endpoint).expect("connect client");

        // Act
        let health = client.health().await.expect("health response");

        // Assert
        assert!(health.ok);
        assert_eq!(health.status, "ready");
        server.abort();
    }

    #[tokio::test]
    async fn connect_http_errors_identify_endpoint_and_operation() {
        // Arrange
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind test server");
        let address = listener.local_addr().expect("test server address");
        let endpoint = format!("http://{address}");
        let app = Router::new().fallback(|| async { (HttpStatusCode::BAD_GATEWAY, "downstream") });
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.expect("test server");
        });
        let client = ConnectPortBridgeClient::connect(&endpoint).expect("connect client");

        // Act
        let error = client.health().await.expect_err("health must fail");

        // Assert
        assert!(matches!(
            &error,
            PortBridgeClientError::Protocol(message)
                if message.contains("Health")
                    && message.contains("HTTP 502")
                    && !message.contains(&endpoint)
        ));
        let message = error.to_string();
        assert!(!message.contains(&endpoint));
        assert_eq!(message, "port bridge protocol error: <redacted>");
        server.abort();
    }

    #[tokio::test]
    async fn stream_control_sends_commands_and_rejects_closed_channels() {
        // Arrange
        let (sender, mut receiver) = mpsc::channel(4);
        let control = PortBridgeStreamControl { sender };

        // Act
        let credit = control.credit(2).await;
        let ack = control.ack(7).await;
        let cancel = control.cancel("stop").await;
        let close = control.close().await;
        let commands = [
            receiver.recv().await.expect("credit"),
            receiver.recv().await.expect("ack"),
            receiver.recv().await.expect("cancel"),
            receiver.recv().await.expect("close"),
        ];
        let (closed_sender, closed_receiver) = mpsc::channel(1);
        drop(closed_receiver);
        let closed = PortBridgeStreamControl {
            sender: closed_sender,
        }
        .ack(1)
        .await;
        let (zero_sender, _zero_receiver) = mpsc::channel(1);
        let zero = PortBridgeStreamControl {
            sender: zero_sender,
        }
        .credit(0)
        .await;

        // Assert
        assert!(credit.is_ok());
        assert!(ack.is_ok());
        assert!(cancel.is_ok());
        assert!(close.is_ok());
        assert!(matches!(
            commands[0].command,
            Some(pb::port_stream_command::Command::Credit(_))
        ));
        assert!(matches!(
            commands[1].command,
            Some(pb::port_stream_command::Command::Ack(_))
        ));
        assert!(matches!(
            commands[2].command,
            Some(pb::port_stream_command::Command::Cancel(_))
        ));
        assert!(matches!(
            commands[3].command,
            Some(pb::port_stream_command::Command::Close(_))
        ));
        assert!(
            matches!(closed, Err(PortBridgeClientError::Protocol(message)) if message.contains("closed"))
        );
        assert!(
            matches!(zero, Err(PortBridgeClientError::Protocol(message)) if message.contains("greater"))
        );
    }

    #[test]
    fn json_bridge_wire_shape_uses_camel_case_context_and_stream_fields() {
        let request = ContractPortBridgeRequest {
            version: "1".into(),
            call_id: "call".into(),
            port: "stateStore".into(),
            operation: "get".into(),
            args: serde_json::json!(["key"]),
            context: ContractCallContext {
                request_id: "request".into(),
                correlation_id: None,
                idempotency_key: None,
                attempt: 1,
                deadline_at: None,
                trace_context: None,
                principal: None,
                baggage: None,
                metadata: None,
            },
        };

        let encoded = serde_json::to_value(json_request(&request)).expect("JSON request");
        assert_eq!(encoded["callId"], "call");
        assert_eq!(encoded["context"]["requestId"], "request");
        assert!(encoded["context"].get("request_id").is_none());

        let stream = serde_json::to_value(JsonStreamOpen {
            request: json_request(&request),
            after_sequence: 4,
            initial_credit: 2,
        })
        .expect("JSON stream request");
        assert_eq!(stream["afterSequence"], 4);
        assert_eq!(stream["initialCredit"], 2);
    }

    #[test]
    fn bridge_conversion_and_error_helpers_preserve_context_and_redact_nothing() {
        // Arrange
        let contract_context = ContractCallContext {
            request_id: "request".into(),
            correlation_id: Some("correlation".into()),
            idempotency_key: Some("idempotency".into()),
            attempt: 2,
            deadline_at: Some(Utc::now()),
            trace_context: Some(serde_json::json!({"trace":"value"})),
            principal: Some(serde_json::json!({"subject":"subject"})),
            baggage: Some(serde_json::json!({"tenant":"acme"})),
            metadata: Some(serde_json::json!({"source":"test"})),
        };
        let contract_request = ContractPortBridgeRequest {
            version: "1".into(),
            call_id: "call".into(),
            port: "stateStore".into(),
            operation: "get".into(),
            args: serde_json::json!({"key":"value"}),
            context: contract_context,
        };
        let error = PortBridgeError {
            code: "STORE_FAILED".into(),
            message: "backend unavailable".into(),
            kind: "transient".into(),
            retryable: true,
            terminal: false,
            details: Some(serde_json::json!({"retryAfter": 1})),
            correlation_id: Some("correlation".into()),
        };
        let blob = BlobInput::json(b"payload".to_vec());
        let hash = BlobRef::content_hash(&blob.bytes);

        // Act
        let client_request = to_client_request(contract_request);
        let proto_request = to_proto_request(client_request.clone());
        let proto_context = to_proto_context(&client_request.context);
        let round_trip_context = to_client_context(ContractCallContext {
            request_id: "request".into(),
            deadline_at: Some(Utc::now()),
            correlation_id: None,
            idempotency_key: None,
            attempt: 0,
            trace_context: None,
            principal: None,
            baggage: None,
            metadata: None,
        });
        let core_error = remote_core_error(error.clone());
        let valid_reply = decode_reply(pb::PortReply {
            outcome: Some(pb::port_reply::Outcome::Error(pb::PortError {
                code: error.code.clone(),
                message: error.message.clone(),
                kind: error.kind.clone(),
                retryable: error.retryable,
                terminal: error.terminal,
                details_json: br#"{"retryAfter":1}"#.to_vec(),
                correlation_id: "correlation".into(),
            })),
        });
        let invalid_json = decode_reply(pb::PortReply {
            outcome: Some(pb::port_reply::Outcome::PayloadJson(
                br#"not-json"#.to_vec(),
            )),
        });
        let stream_events = [
            pb::PortStreamEvent {
                event: Some(pb::port_stream_event::Event::Opened(pb::StreamOpened {
                    stream_id: "stream".into(),
                })),
            },
            pb::PortStreamEvent {
                event: Some(pb::port_stream_event::Event::Item(pb::StreamItem {
                    sequence: 1,
                    payload_json: br#"{"item":true}"#.to_vec(),
                })),
            },
            pb::PortStreamEvent {
                event: Some(pb::port_stream_event::Event::Completed(
                    pb::StreamCompleted { sequence: 2 },
                )),
            },
        ];
        let decoded_events = stream_events
            .into_iter()
            .map(|event| decode_stream_event(Ok(event)))
            .collect::<Result<Vec<_>, _>>();
        let decoded_error = decode_error(pb::PortError {
            code: "CODE".into(),
            message: "message".into(),
            kind: "kind".into(),
            retryable: false,
            terminal: true,
            details_json: Vec::new(),
            correlation_id: String::new(),
        });
        let invalid_error = decode_error(pb::PortError {
            details_json: b"not-json".to_vec(),
            ..Default::default()
        });
        let reference = blob_ref_from_result(pb::BlobTransferResult {
            accepted: true,
            hash: hash.clone(),
            size: blob.bytes.len() as u64,
            location: "memory".into(),
            content_type: blob.content_type.clone(),
            schema_version: BLOB_SCHEMA_VERSION as u32,
            transfer_id: "transfer".into(),
            ..Default::default()
        })
        .expect("reference");
        let mismatch = validate_uploaded_reference(
            &reference,
            &blob,
            "sha256:0000000000000000000000000000000000000000000000000000000000000000",
        );
        let request = Request::new(());
        let timed = with_timeout(
            request,
            &PortBridgeCallContext {
                deadline_at: Some(Utc::now().timestamp_millis().max(0) as u64 + 1000),
                ..Default::default()
            },
        );

        // Assert
        assert_eq!(client_request.port, "stateStore");
        assert_eq!(proto_request.args_json, br#"{"key":"value"}"#.to_vec());
        assert_eq!(proto_context.request_id, "request");
        assert!(round_trip_context.deadline_at.is_some());
        assert!(matches!(
            &core_error,
            CoreError::Structured(error)
                if error.message == "backend unavailable"
        ));
        assert_eq!(core_error.to_string(), "<redacted>");
        assert!(matches!(valid_reply, Ok(PortBridgeReply::Error(_))));
        assert!(matches!(invalid_json, Err(PortBridgeClientError::Json(_))));
        assert_eq!(decoded_events.expect("stream events").len(), 3);
        assert!(decoded_error.expect("error").correlation_id.is_none());
        assert!(matches!(invalid_error, Err(PortBridgeClientError::Json(_))));
        assert_eq!(reference.hash, hash);
        assert!(
            matches!(mismatch, Err(PortBridgeClientError::Protocol(message)) if message.contains("metadata"))
        );
        assert!(timed.metadata().get("grpc-timeout").is_some());
    }

    #[tokio::test]
    async fn bridge_clients_normalize_endpoints_and_optional_authorization() {
        // Arrange
        let http = ConnectPortBridgeClient::connect("http://localhost/").expect("HTTP client");

        // Act
        let invalid_grpc = PortBridgeClient::connect("");
        let http = http
            .with_optional_authorization(None)
            .with_optional_authorization(Some(String::new()))
            .with_authorization("token");
        let invalid_http = ConnectPortBridgeClient::connect("");

        // Assert
        assert!(invalid_grpc.await.is_err());
        assert!(invalid_http.is_err());
        assert!(http.endpoint.ends_with("localhost"));
        assert_eq!(http.authorization.as_deref(), Some("token"));
    }

    struct LimitsDocument {
        values: BTreeMap<String, u64>,
    }

    impl LimitsDocument {
        fn from_embedded() -> Self {
            let document: Value =
                serde_json::from_str(include_str!("../../../resources/contracts/limits.json"))
                    .expect("limits json");
            let entries = document["limits"].as_array().expect("limits");
            let mut values = BTreeMap::new();
            for entry in entries {
                values.insert(
                    entry["id"].as_str().expect("limit id").to_owned(),
                    entry["value"].as_u64().expect("limit value"),
                );
            }
            Self { values }
        }

        fn get(&self, id: &str) -> u64 {
            *self.values.get(id).expect("limit")
        }
    }

    #[test]
    fn blob_and_port_bridge_constants_match_limits_json() {
        // Arrange
        let limits = LimitsDocument::from_embedded();
        let constants = [
            (
                "portBridge.maxBodyBytes",
                JSON_PORT_BRIDGE_MAX_BODY_BYTES as u64,
            ),
            ("blob.minChunkBytes", MIN_BLOB_TRANSFER_CHUNK_BYTES as u64),
            ("blob.maxChunkBytes", MAX_BLOB_TRANSFER_CHUNK_BYTES as u64),
            (
                "blob.defaultChunkBytes",
                DEFAULT_BLOB_TRANSFER_CHUNK_BYTES as u64,
            ),
        ];

        // Act
        let actual = constants.map(|(id, _)| limits.get(id));

        // Assert
        assert_eq!(actual, constants.map(|(_, value)| value));
    }
}
