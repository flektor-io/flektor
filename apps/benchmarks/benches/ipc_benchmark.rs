use axum::body::Bytes;
use futures::stream;
use std::collections::HashMap;
use std::env::{
    args,
    consts::{ARCH, OS},
    var,
};
use std::fs;
use std::hint::black_box;
use std::path::Path;
use std::pin::Pin;
use std::process::Command;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::task::yield_now;
use tokio::time::{MissedTickBehavior, interval};
use tokio_stream::wrappers::TcpListenerStream;
use tokio_util::sync::CancellationToken;
use tonic::transport::Server;

use async_trait::async_trait;
use axum::http::StatusCode;
use axum::routing::post;
use axum::{Router, extract::DefaultBodyLimit};
use flektor_contracts::domain::context::NodeContext;
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::port_bridge::{
    PortBridgeHealth, PortBridgeRequest as ContractPortBridgeRequest, PortBridgeTransport,
};
use flektor_contracts::ports::{
    BlobHydrationMode, BlobInput, BlobOffloadConfig, BlobRef, BlobStorePort,
    BlobTransferChunkDisposition, BlobTransferConfig, BlobTransferProgress, JobConsumer,
    JobDelivery,
};
use flektor_host::protocol_impl::flektor_port_bridge_v1 as pb;
use flektor_host::protocol_impl::flektor_port_bridge_v1::port_bridge_service_server::PortBridgeService;
use flektor_host::protocol_impl::port_bridge::{
    ConnectPortBridgeClient, PortBridgeCallContext, PortBridgeClient, PortBridgeRequest,
    PortBridgeStreamEvent, PortBridgeStreamPolicy,
};
use flektor_runtime::composition::internal::{
    BatchingModel, BatchingModelOptions, FixtureConsumer, fixture_job, materialize_output_value,
    offload_output_value,
};
use flektor_sdk::adapters::remote::RemoteBlobStorePort;
use futures::{Stream, StreamExt};
use prost::Message;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::future::Future;
use sysinfo::{Pid, ProcessRefreshKind, ProcessesToUpdate, System, get_current_pid};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tonic::{Request, Response, Status};

const SCHEMA_VERSION: u32 = 3;
const BENCHMARK_NAME: &str = "ipc-port-bridge-diagnostic";
const WORKLOAD_REVISION: &str = "ipc-stage-a-2026-09-08";
const CONCURRENCIES: [usize; 3] = [1, 8, 32];
const OFFLOAD_THRESHOLD_BYTES: usize = 100 * 1024;
const OFFLOAD_MAX_BYTES: usize = 16 * 1024 * 1024;
const BLOB_CHUNK_BYTES: usize = 256 * 1024;
const BLOB_IN_FLIGHT_BYTES: u64 = 4 * 1024 * 1024;
const BLOB_TRANSFER_UPLOAD: i32 = 0;
const BLOB_TRANSFER_DOWNLOAD: i32 = 1;
const STREAM_ITEMS: u64 = 1_000;
const STREAM_ITEM_BYTES: usize = 1_024;
const QUEUE_JOBS: usize = 256;

fn selected_lane(lane: &str) -> bool {
    var("FLEKTOR_BENCH_LANE")
        .map(|selected| selected == lane)
        .unwrap_or(true)
}

fn selected_payload(payload_bytes: usize) -> bool {
    var("FLEKTOR_BENCH_PAYLOAD_BYTES")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .is_none_or(|selected| selected == payload_bytes)
}

fn selected_concurrency(concurrency: usize) -> bool {
    var("FLEKTOR_BENCH_CONCURRENCY")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .is_none_or(|selected| selected == concurrency)
}

fn payload(serialized_bytes: usize) -> Value {
    let padding = serialized_bytes.saturating_sub(14).max(1);
    json!({ "payload": "x".repeat(padding) })
}

fn payload_name(serialized_bytes: usize) -> &'static str {
    match serialized_bytes {
        1_024 => "1_kib",
        102_399 => "below_offload_threshold",
        102_401 => "above_offload_threshold",
        1_048_576 => "1_mib",
        16_777_216 => "16_mib",
        _ => "custom",
    }
}

const UNARY_PAYLOADS: [usize; 5] = [
    1_024,
    OFFLOAD_THRESHOLD_BYTES - 1,
    OFFLOAD_THRESHOLD_BYTES + 1,
    1_048_576,
    16_777_216,
];
const BLOB_PAYLOADS: [usize; 5] = [
    1_024,
    OFFLOAD_THRESHOLD_BYTES - 1,
    OFFLOAD_THRESHOLD_BYTES + 1,
    1_048_576,
    16_777_216,
];

fn iterations_for(payload_bytes: usize) -> usize {
    if payload_bytes >= 16_777_216 {
        12
    } else if payload_bytes >= 1_048_576 {
        100
    } else {
        400
    }
}

fn percentile(samples: &mut [u128], percentile: usize) -> u128 {
    samples.sort_unstable();
    let index = ((samples.len() - 1) * percentile).div_ceil(100);
    samples[index]
}

fn command_output(program: &str, args: &[&str]) -> Option<String> {
    if matches!(var("FLEKTOR_PROFILE_STEADY_STATE").as_deref(), Ok("1")) {
        return None;
    }
    let output = Command::new(program).args(args).output().ok()?;
    if !output.status.success() {
        return None;
    }
    let value = String::from_utf8(output.stdout).ok()?.trim().to_owned();
    (!value.is_empty()).then_some(value)
}

fn git_metadata() -> Value {
    json!({
        "commit": command_output("git", &["rev-parse", "HEAD"]),
        "dirty": command_output("git", &["status", "--porcelain"])
            .is_some_and(|status| !status.is_empty())
    })
}

fn profile_name() -> &'static str {
    match var("FLEKTOR_BENCH_PROFILE").as_deref() {
        Ok("profiling") => "profiling",
        Ok("debug") => "debug",
        _ if cfg!(debug_assertions) => "debug",
        _ => "release",
    }
}

fn target_triple() -> Option<String> {
    command_output("rustc", &["-vV"]).and_then(|value| {
        value
            .lines()
            .find_map(|line| line.strip_prefix("host: "))
            .map(str::to_owned)
    })
}

#[derive(Default)]
struct TransportCounters {
    requests: AtomicUsize,
    request_bytes: AtomicUsize,
    reply_bytes: AtomicUsize,
    blob_puts: AtomicUsize,
    blob_gets: AtomicUsize,
    clock_calls: AtomicUsize,
    items_sent: AtomicUsize,
    credits_received: AtomicUsize,
    acks_received: AtomicUsize,
    blob_transfer_starts: AtomicUsize,
    blob_chunks: AtomicUsize,
    blob_chunk_bytes: AtomicUsize,
    blob_logical_bytes: AtomicUsize,
    blob_encoded_bytes: AtomicUsize,
    blob_transfer_rejections: AtomicUsize,
    blob_transfer_completions: AtomicUsize,
}

impl TransportCounters {
    fn reset(&self) {
        self.requests.store(0, Ordering::Relaxed);
        self.request_bytes.store(0, Ordering::Relaxed);
        self.reply_bytes.store(0, Ordering::Relaxed);
        self.blob_puts.store(0, Ordering::Relaxed);
        self.blob_gets.store(0, Ordering::Relaxed);
        self.clock_calls.store(0, Ordering::Relaxed);
        self.items_sent.store(0, Ordering::Relaxed);
        self.credits_received.store(0, Ordering::Relaxed);
        self.acks_received.store(0, Ordering::Relaxed);
        self.blob_transfer_starts.store(0, Ordering::Relaxed);
        self.blob_chunks.store(0, Ordering::Relaxed);
        self.blob_chunk_bytes.store(0, Ordering::Relaxed);
        self.blob_logical_bytes.store(0, Ordering::Relaxed);
        self.blob_encoded_bytes.store(0, Ordering::Relaxed);
        self.blob_transfer_rejections.store(0, Ordering::Relaxed);
        self.blob_transfer_completions.store(0, Ordering::Relaxed);
    }

    fn record_operation(&self, request: &pb::PortRequest) {
        match (request.port.as_str(), request.operation.as_str()) {
            ("blobStorePort", "putIfAbsent") => {
                self.blob_puts.fetch_add(1, Ordering::Relaxed);
            }
            ("blobStorePort", "get") => {
                self.blob_gets.fetch_add(1, Ordering::Relaxed);
            }
            ("clock", "now") => {
                self.clock_calls.fetch_add(1, Ordering::Relaxed);
            }
            _ => {}
        }
    }
}

fn deterministic_provider(args: &Value) -> Value {
    json!({ "echo": args.clone(), "status": "ok" })
}

fn blob_ref_value(hash: String, size: usize, content_type: String) -> Value {
    json!({
        "hash": hash,
        "size": size,
        "location": "memory://fixture",
        "content_type": content_type,
        "schema_version": 1,
    })
}

#[derive(Default)]
struct FixtureBlobs {
    blobs: Mutex<HashMap<String, Vec<u8>>>,
}

struct FixtureProvider {
    blobs: Arc<FixtureBlobs>,
    blobs_puts: AtomicUsize,
    blobs_gets: AtomicUsize,
}

impl Default for FixtureProvider {
    fn default() -> Self {
        Self {
            blobs: Arc::new(FixtureBlobs::default()),
            blobs_puts: AtomicUsize::new(0),
            blobs_gets: AtomicUsize::new(0),
        }
    }
}

impl FixtureProvider {
    #[expect(
        clippy::expect_used,
        reason = "This benchmark uses fixed local workload inputs; failure indicates a defect in its benchmark fixture."
    )]
    fn reply(&self, request: &pb::PortRequest) -> pb::PortReply {
        let args: Value = match serde_json::from_slice(&request.args_json) {
            Ok(value) => value,
            Err(_) => {
                return pb::PortReply {
                    outcome: Some(pb::port_reply::Outcome::Error(pb::PortError {
                        code: "INVALID_ARGUMENT".into(),
                        message: "args_json is not JSON".into(),
                        kind: "input".into(),
                        retryable: false,
                        terminal: true,
                        details_json: Vec::new(),
                        correlation_id: String::new(),
                    })),
                };
            }
        };
        let payload = match (request.port.as_str(), request.operation.as_str()) {
            ("blobStorePort", "putIfAbsent") => {
                let blob = args.get(0).cloned().unwrap_or(Value::Null);
                let bytes: Vec<u8> = blob
                    .get("bytes")
                    .and_then(Value::as_array)
                    .map(|items| {
                        items
                            .iter()
                            .filter_map(Value::as_u64)
                            .map(|n| n as u8)
                            .collect()
                    })
                    .unwrap_or_default();
                let content_type = blob
                    .get("contentType")
                    .and_then(Value::as_str)
                    .unwrap_or("application/json")
                    .to_owned();
                let hash = format!("sha256:{}", hex::encode(Sha256::digest(&bytes)));
                let stored = bytes.clone();
                self.blobs
                    .blobs
                    .lock()
                    .expect("fixture blobs lock")
                    .entry(hash.clone())
                    .or_insert(stored);
                self.blobs_puts.fetch_add(1, Ordering::Relaxed);
                blob_ref_value(hash, bytes.len(), content_type)
            }
            ("blobStorePort", "get") => {
                let reference = args.get(0).cloned().unwrap_or(Value::Null);
                let hash = reference
                    .get("hash")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned();
                self.blobs_gets.fetch_add(1, Ordering::Relaxed);
                let bytes = self
                    .blobs
                    .blobs
                    .lock()
                    .expect("fixture blobs lock")
                    .get(&hash)
                    .cloned()
                    .unwrap_or_default();
                serde_json::to_value(&bytes).unwrap_or(Value::Null)
            }
            _ => deterministic_provider(&args),
        };
        pb::PortReply {
            outcome: Some(pb::port_reply::Outcome::PayloadJson(
                serde_json::to_vec(&payload).unwrap_or_default(),
            )),
        }
    }
}

struct InProcessTransport {
    counters: Arc<TransportCounters>,
    provider: FixtureProvider,
}

#[async_trait]
impl PortBridgeTransport for InProcessTransport {
    async fn invoke(&self, request: ContractPortBridgeRequest) -> Result<Value, CoreError> {
        let proto_request = to_proto_request(request);
        let encoded = proto_request.encode_to_vec();
        self.counters.requests.fetch_add(1, Ordering::Relaxed);
        self.counters
            .request_bytes
            .fetch_add(encoded.len(), Ordering::Relaxed);
        let reply = self.provider.reply(&proto_request);
        let encoded_reply = reply.encode_to_vec();
        self.counters
            .reply_bytes
            .fetch_add(encoded_reply.len(), Ordering::Relaxed);
        decode_payload_reply(reply)
    }

    async fn capabilities(&self) -> Result<Vec<String>, CoreError> {
        Ok(vec![
            "blobStorePort".into(),
            "jobConsumer".into(),
            "executionStore".into(),
        ])
    }

    async fn capabilities_detailed(&self) -> Result<Vec<String>, CoreError> {
        Ok(vec![
            "blobStorePort".into(),
            "jobConsumer".into(),
            "executionStore".into(),
            "blob.reference.v1".into(),
            "blob.transfer.stream.v1".into(),
            "blob.transfer.unary.v1".into(),
            "blob.transfer.resume.v1".into(),
        ])
    }

    async fn health(&self) -> Result<PortBridgeHealth, CoreError> {
        Ok(PortBridgeHealth {
            ok: true,
            status: "ready".into(),
            reason: None,
        })
    }
}

fn to_proto_request(request: ContractPortBridgeRequest) -> pb::PortRequest {
    pb::PortRequest {
        version: request.version,
        call_id: request.call_id,
        port: request.port,
        operation: request.operation,
        args_json: serde_json::to_vec(&request.args).unwrap_or_default(),
        context: Some(pb::CallContext {
            request_id: request.context.request_id,
            correlation_id: request.context.correlation_id.unwrap_or_default(),
            idempotency_key: request.context.idempotency_key.unwrap_or_default(),
            attempt: request.context.attempt,
            deadline_at: request
                .context
                .deadline_at
                .map(|value| value.timestamp_millis().max(0) as u64)
                .unwrap_or_default(),
            trace_context_json: request
                .context
                .trace_context
                .map(|value| serde_json::to_vec(&value).unwrap_or_default())
                .unwrap_or_default(),
            principal_json: request
                .context
                .principal
                .map(|value| serde_json::to_vec(&value).unwrap_or_default())
                .unwrap_or_default(),
            baggage_json: request
                .context
                .baggage
                .map(|value| serde_json::to_vec(&value).unwrap_or_default())
                .unwrap_or_default(),
            metadata_json: request
                .context
                .metadata
                .map(|value| serde_json::to_vec(&value).unwrap_or_default())
                .unwrap_or_default(),
        }),
    }
}

fn decode_payload_reply(reply: pb::PortReply) -> Result<Value, CoreError> {
    match reply.outcome {
        Some(pb::port_reply::Outcome::PayloadJson(payload)) => serde_json::from_slice(&payload)
            .map_err(|_error| CoreError::Store {
                reason: format!("decode fixture reply: {error}", error = "<redacted>"),
            }),
        Some(pb::port_reply::Outcome::Error(error)) => Err(CoreError::Message {
            message: format!("fixture port error {}: {}", error.code, "<redacted>"),
        }),
        None => Err(CoreError::Store {
            reason: "fixture reply has no outcome".into(),
        }),
    }
}

struct FixturePortService {
    counters: Arc<TransportCounters>,
    provider: FixtureProvider,
    transfers: Arc<Mutex<HashMap<String, FixtureTransfer>>>,
}

struct FixtureTransfer {
    start: pb::BlobTransferStart,
    bytes: Vec<u8>,
    progress: BlobTransferProgress,
}

#[expect(
    clippy::expect_used,
    reason = "This benchmark uses fixed local workload inputs; failure indicates a defect in its benchmark fixture."
)]
fn fixture_transfer_progress() -> BlobTransferProgress {
    BlobTransferProgress::new(&BlobTransferConfig::default()).expect("fixture transfer config")
}

#[async_trait]
impl pb::port_bridge_service_server::PortBridgeService for FixturePortService {
    type TransferBlobStream =
        Pin<Box<dyn Stream<Item = Result<pb::BlobTransferEvent, Status>> + Send>>;
    type OpenStreamStream = Pin<Box<dyn Stream<Item = Result<pb::PortStreamEvent, Status>> + Send>>;

    async fn invoke(
        &self,
        request: Request<pb::PortRequest>,
    ) -> Result<Response<pb::PortReply>, Status> {
        let request = request.into_inner();
        let encoded = request.encode_to_vec();
        self.counters.requests.fetch_add(1, Ordering::Relaxed);
        self.counters.record_operation(&request);
        self.counters
            .request_bytes
            .fetch_add(encoded.len(), Ordering::Relaxed);
        let reply = self.provider.reply(&request);
        let encoded_reply = reply.encode_to_vec();
        self.counters
            .reply_bytes
            .fetch_add(encoded_reply.len(), Ordering::Relaxed);
        Ok(Response::new(reply))
    }

    #[expect(
        clippy::expect_used,
        reason = "This benchmark uses fixed local workload inputs; failure indicates a defect in its benchmark fixture."
    )]
    async fn transfer_blob(
        &self,
        request: Request<tonic::Streaming<pb::BlobTransferCommand>>,
    ) -> Result<Response<Self::TransferBlobStream>, Status> {
        let mut commands = request.into_inner();
        let (sender, receiver) = mpsc::channel(16);
        let blobs = self.provider.blobs.clone();
        let counters = self.counters.clone();
        tokio::spawn(async move {
            let mut transfer: Option<FixtureTransfer> = None;
            let mut download_completed = false;
            while let Ok(Some(command)) = commands.message().await {
                counters
                    .blob_encoded_bytes
                    .fetch_add(command.encode_to_vec().len(), Ordering::Relaxed);
                match command.command {
                    Some(pb::blob_transfer_command::Command::Start(start)) => {
                        counters
                            .blob_transfer_starts
                            .fetch_add(1, Ordering::Relaxed);
                        let bytes = if start.direction == BLOB_TRANSFER_DOWNLOAD {
                            blobs
                                .blobs
                                .lock()
                                .expect("fixture blobs lock")
                                .get(&start.hash)
                                .cloned()
                                .unwrap_or_default()
                        } else {
                            Vec::new()
                        };
                        let accepted = start.direction == BLOB_TRANSFER_UPLOAD
                            || bytes.len() as u64 == start.total_size;
                        let session = pb::BlobTransferSession {
                            transfer_id: start.transfer_id.clone(),
                            accepted,
                            hash: start.hash.clone(),
                            total_size: if start.direction == BLOB_TRANSFER_DOWNLOAD {
                                bytes.len() as u64
                            } else {
                                start.total_size
                            },
                            location: if start.location.is_empty() {
                                "memory://fixture".into()
                            } else {
                                start.location.clone()
                            },
                            content_type: start.content_type.clone(),
                            schema_version: start.schema_version,
                            chunk_size: BLOB_CHUNK_BYTES as u32,
                            credit_bytes: BLOB_IN_FLIGHT_BYTES,
                            next_sequence: 0,
                            received_bytes: 0,
                            message: if accepted {
                                String::new()
                            } else {
                                "fixture blob was not found".into()
                            },
                        };
                        if sender
                            .send(Ok(pb::BlobTransferEvent {
                                event: Some(pb::blob_transfer_event::Event::Session(session)),
                            }))
                            .await
                            .is_err()
                        {
                            return;
                        }
                        if !accepted {
                            counters
                                .blob_transfer_rejections
                                .fetch_add(1, Ordering::Relaxed);
                            return;
                        }
                        transfer = Some(FixtureTransfer {
                            start: *start,
                            bytes,
                            progress: fixture_transfer_progress(),
                        });
                    }
                    Some(pb::blob_transfer_command::Command::Chunk(chunk)) => {
                        let Some(state) = transfer.as_mut() else {
                            return;
                        };
                        if state.start.direction != BLOB_TRANSFER_UPLOAD
                            || chunk.transfer_id != state.start.transfer_id
                        {
                            let _ = sender
                                .send(Ok(blob_transfer_error("invalid blob upload chunk", false)))
                                .await;
                            return;
                        }
                        let disposition = match state.progress.accept(
                            chunk.sequence,
                            chunk.offset,
                            &chunk.payload,
                            &chunk.chunk_hash,
                        ) {
                            Ok(disposition) => disposition,
                            Err(_) => {
                                let _ = sender
                                    .send(Ok(blob_transfer_error(
                                        "invalid blob upload chunk",
                                        false,
                                    )))
                                    .await;
                                return;
                            }
                        };
                        if disposition == BlobTransferChunkDisposition::Accepted {
                            state.bytes.extend_from_slice(&chunk.payload);
                            counters
                                .blob_logical_bytes
                                .fetch_add(chunk.payload.len(), Ordering::Relaxed);
                            counters.blob_chunks.fetch_add(1, Ordering::Relaxed);
                            counters
                                .blob_chunk_bytes
                                .fetch_add(chunk.payload.len(), Ordering::Relaxed);
                        }
                        let event = pb::BlobTransferEvent {
                            event: Some(pb::blob_transfer_event::Event::Ack(pb::BlobTransferAck {
                                transfer_id: chunk.transfer_id,
                                highest_contiguous_sequence: chunk.sequence,
                                received_bytes: state.progress.received_bytes(),
                                credit_bytes: BLOB_IN_FLIGHT_BYTES,
                                complete: false,
                                message: String::new(),
                            })),
                        };
                        counters
                            .blob_encoded_bytes
                            .fetch_add(event.encode_to_vec().len(), Ordering::Relaxed);
                        if sender.send(Ok(event)).await.is_err() {
                            return;
                        }
                    }
                    Some(pb::blob_transfer_command::Command::Credit(credit)) => {
                        let Some(state) = transfer.as_mut() else {
                            return;
                        };
                        if state.start.direction != BLOB_TRANSFER_DOWNLOAD || download_completed {
                            continue;
                        }
                        let mut remaining_credit = credit.credit_bytes as usize;
                        while !state.bytes.is_empty() && remaining_credit > 0 {
                            let offset = state.progress.received_bytes() as usize;
                            if offset >= state.bytes.len() {
                                break;
                            }
                            let end = (offset + BLOB_CHUNK_BYTES).min(state.bytes.len());
                            let payload = state.bytes[offset..end].to_vec();
                            if payload.len() > remaining_credit {
                                break;
                            }
                            let chunk = pb::BlobTransferChunk {
                                transfer_id: state.start.transfer_id.clone(),
                                sequence: state.progress.next_sequence(),
                                offset: offset as u64,
                                chunk_hash: BlobRef::content_hash(&payload),
                                payload,
                            };
                            if state
                                .progress
                                .accept(
                                    chunk.sequence,
                                    chunk.offset,
                                    &chunk.payload,
                                    &chunk.chunk_hash,
                                )
                                .is_err()
                            {
                                return;
                            }
                            counters.blob_chunks.fetch_add(1, Ordering::Relaxed);
                            counters
                                .blob_logical_bytes
                                .fetch_add(chunk.payload.len(), Ordering::Relaxed);
                            counters
                                .blob_chunk_bytes
                                .fetch_add(chunk.payload.len(), Ordering::Relaxed);
                            remaining_credit = remaining_credit.saturating_sub(chunk.payload.len());
                            let event = pb::BlobTransferEvent {
                                event: Some(pb::blob_transfer_event::Event::Chunk(chunk)),
                            };
                            counters
                                .blob_encoded_bytes
                                .fetch_add(event.encode_to_vec().len(), Ordering::Relaxed);
                            if sender.send(Ok(event)).await.is_err() {
                                return;
                            }
                        }
                        let sent_bytes = state.progress.received_bytes() as usize;
                        if sent_bytes >= state.bytes.len() {
                            let result = blob_transfer_result(&state.start, &state.bytes);
                            let event = pb::BlobTransferEvent {
                                event: Some(pb::blob_transfer_event::Event::Completed(result)),
                            };
                            counters
                                .blob_encoded_bytes
                                .fetch_add(event.encode_to_vec().len(), Ordering::Relaxed);
                            let _ = sender.send(Ok(event)).await;
                            download_completed = true;
                        }
                    }
                    Some(pb::blob_transfer_command::Command::Ack(_)) => {}
                    Some(pb::blob_transfer_command::Command::Complete(complete)) => {
                        let Some(state) = transfer.take() else {
                            return;
                        };
                        let valid = (state.start.direction == BLOB_TRANSFER_UPLOAD
                            || state.start.direction == BLOB_TRANSFER_DOWNLOAD)
                            && complete.transfer_id == state.start.transfer_id
                            && complete.final_size == state.bytes.len() as u64
                            && complete.final_hash == BlobRef::content_hash(&state.bytes)
                            && complete.final_hash == state.start.hash;
                        if !valid {
                            let _ = sender
                                .send(Ok(blob_transfer_error(
                                    "blob upload final integrity check failed",
                                    false,
                                )))
                                .await;
                            return;
                        }
                        if state.start.direction == BLOB_TRANSFER_UPLOAD {
                            blobs
                                .blobs
                                .lock()
                                .expect("fixture blobs lock")
                                .insert(complete.final_hash.clone(), state.bytes.clone());
                        }
                        counters
                            .blob_transfer_completions
                            .fetch_add(1, Ordering::Relaxed);
                        let result = blob_transfer_result(&state.start, &state.bytes);
                        let event = pb::BlobTransferEvent {
                            event: Some(pb::blob_transfer_event::Event::Completed(result)),
                        };
                        counters
                            .blob_encoded_bytes
                            .fetch_add(event.encode_to_vec().len(), Ordering::Relaxed);
                        let _ = sender.send(Ok(event)).await;
                        return;
                    }
                    Some(pb::blob_transfer_command::Command::Abort(_)) | None => return,
                }
            }
        });
        let stream = Box::pin(stream::unfold(receiver, |mut receiver| async move {
            receiver.recv().await.map(|event| (event, receiver))
        }));
        Ok(Response::new(stream))
    }

    #[expect(
        clippy::expect_used,
        reason = "This benchmark uses fixed local workload inputs; failure indicates a defect in its benchmark fixture."
    )]
    async fn begin_blob_transfer(
        &self,
        request: Request<pb::BlobTransferStart>,
    ) -> Result<Response<pb::BlobTransferSession>, Status> {
        let start = request.into_inner();
        self.counters
            .blob_encoded_bytes
            .fetch_add(start.encode_to_vec().len(), Ordering::Relaxed);
        self.counters
            .blob_transfer_starts
            .fetch_add(1, Ordering::Relaxed);
        let bytes = if start.direction == BLOB_TRANSFER_DOWNLOAD {
            self.provider
                .blobs
                .blobs
                .lock()
                .expect("fixture blobs lock")
                .get(&start.hash)
                .cloned()
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        let accepted =
            start.direction == BLOB_TRANSFER_UPLOAD || bytes.len() as u64 == start.total_size;
        let (next_sequence, received_bytes) = if accepted {
            let mut transfers = self.transfers.lock().expect("fixture transfer lock");
            if let Some(existing) = transfers.get(&start.transfer_id) {
                let same_metadata = existing.start.direction == start.direction
                    && existing.start.hash == start.hash
                    && existing.start.total_size == start.total_size
                    && existing.start.content_type == start.content_type
                    && existing.start.schema_version == start.schema_version;
                if !same_metadata {
                    return Err(Status::already_exists(
                        "blob transfer id conflicts with existing metadata",
                    ));
                }
                (
                    existing.progress.next_sequence(),
                    existing.progress.received_bytes(),
                )
            } else {
                let progress = fixture_transfer_progress();
                let next_sequence = progress.next_sequence();
                let received_bytes = progress.received_bytes();
                transfers.insert(
                    start.transfer_id.clone(),
                    FixtureTransfer {
                        start: start.clone(),
                        bytes,
                        progress,
                    },
                );
                (next_sequence, received_bytes)
            }
        } else {
            (0, 0)
        };
        if !accepted {
            self.counters
                .blob_transfer_rejections
                .fetch_add(1, Ordering::Relaxed);
        }
        Ok(Response::new(pb::BlobTransferSession {
            transfer_id: start.transfer_id,
            accepted,
            hash: start.hash,
            total_size: start.total_size,
            location: if start.location.is_empty() {
                "memory://fixture".into()
            } else {
                start.location
            },
            content_type: start.content_type,
            schema_version: start.schema_version,
            chunk_size: BLOB_CHUNK_BYTES as u32,
            credit_bytes: BLOB_IN_FLIGHT_BYTES,
            next_sequence,
            received_bytes,
            message: if accepted {
                String::new()
            } else {
                "fixture blob was not found".into()
            },
        }))
    }

    #[expect(
        clippy::expect_used,
        reason = "This benchmark uses fixed local workload inputs; failure indicates a defect in its benchmark fixture."
    )]
    async fn upload_blob_chunk(
        &self,
        request: Request<pb::BlobTransferChunk>,
    ) -> Result<Response<pb::BlobTransferAck>, Status> {
        let chunk = request.into_inner();
        self.counters
            .blob_encoded_bytes
            .fetch_add(chunk.encode_to_vec().len(), Ordering::Relaxed);
        let mut transfers = self.transfers.lock().expect("fixture transfer lock");
        let state = transfers
            .get_mut(&chunk.transfer_id)
            .ok_or_else(|| Status::not_found("blob transfer not found"))?;
        if state.start.direction != BLOB_TRANSFER_UPLOAD {
            return Err(Status::invalid_argument("invalid blob upload chunk"));
        }
        let disposition = state
            .progress
            .accept(
                chunk.sequence,
                chunk.offset,
                &chunk.payload,
                &chunk.chunk_hash,
            )
            .map_err(|_| Status::invalid_argument("invalid blob upload chunk"))?;
        if disposition == BlobTransferChunkDisposition::Accepted {
            state.bytes.extend_from_slice(&chunk.payload);
            self.counters
                .blob_logical_bytes
                .fetch_add(chunk.payload.len(), Ordering::Relaxed);
            self.counters.blob_chunks.fetch_add(1, Ordering::Relaxed);
            self.counters
                .blob_chunk_bytes
                .fetch_add(chunk.payload.len(), Ordering::Relaxed);
        }
        Ok(Response::new(pb::BlobTransferAck {
            transfer_id: chunk.transfer_id,
            highest_contiguous_sequence: chunk.sequence,
            received_bytes: state.progress.received_bytes(),
            credit_bytes: BLOB_IN_FLIGHT_BYTES,
            complete: false,
            message: String::new(),
        }))
    }

    #[expect(
        clippy::expect_used,
        reason = "This benchmark uses fixed local workload inputs; failure indicates a defect in its benchmark fixture."
    )]
    async fn download_blob_chunk(
        &self,
        request: Request<pb::BlobTransferChunkRequest>,
    ) -> Result<Response<pb::BlobTransferChunk>, Status> {
        let request = request.into_inner();
        self.counters
            .blob_encoded_bytes
            .fetch_add(request.encode_to_vec().len(), Ordering::Relaxed);
        let mut transfers = self.transfers.lock().expect("fixture transfer lock");
        let state = transfers
            .get(&request.transfer_id)
            .ok_or_else(|| Status::not_found("blob transfer not found"))?;
        if state.start.direction != BLOB_TRANSFER_DOWNLOAD {
            return Err(Status::invalid_argument("invalid blob download sequence"));
        }
        if request.sequence != state.progress.next_sequence() {
            return Err(Status::failed_precondition(
                "blob download sequence is not contiguous",
            ));
        }
        let offset = state.progress.received_bytes() as usize;
        if offset >= state.bytes.len() {
            return Err(Status::out_of_range("blob download is complete"));
        }
        let end = (offset + usize::try_from(request.max_bytes).unwrap_or(BLOB_CHUNK_BYTES))
            .min(offset + BLOB_CHUNK_BYTES)
            .min(state.bytes.len());
        let payload = state.bytes[offset..end].to_vec();
        let chunk_hash = BlobRef::content_hash(&payload);
        let state = transfers
            .get_mut(&request.transfer_id)
            .expect("fixture transfer remains present");
        state
            .progress
            .accept(request.sequence, offset as u64, &payload, &chunk_hash)
            .map_err(|_| Status::internal("fixture download progress failed"))?;
        self.counters.blob_chunks.fetch_add(1, Ordering::Relaxed);
        self.counters
            .blob_chunk_bytes
            .fetch_add(payload.len(), Ordering::Relaxed);
        self.counters
            .blob_logical_bytes
            .fetch_add(payload.len(), Ordering::Relaxed);
        let response = pb::BlobTransferChunk {
            transfer_id: request.transfer_id,
            sequence: request.sequence,
            offset: offset as u64,
            chunk_hash,
            payload,
        };
        self.counters
            .blob_encoded_bytes
            .fetch_add(response.encode_to_vec().len(), Ordering::Relaxed);
        Ok(Response::new(response))
    }

    #[expect(
        clippy::expect_used,
        reason = "This benchmark uses fixed local workload inputs; failure indicates a defect in its benchmark fixture."
    )]
    async fn complete_blob_transfer(
        &self,
        request: Request<pb::BlobTransferComplete>,
    ) -> Result<Response<pb::BlobTransferResult>, Status> {
        let complete = request.into_inner();
        let mut transfers = self.transfers.lock().expect("fixture transfer lock");
        let state = transfers
            .remove(&complete.transfer_id)
            .ok_or_else(|| Status::not_found("blob transfer not found"))?;
        let valid = (state.start.direction == BLOB_TRANSFER_UPLOAD
            || state.start.direction == BLOB_TRANSFER_DOWNLOAD)
            && complete.final_size == state.bytes.len() as u64
            && complete.final_hash == BlobRef::content_hash(&state.bytes)
            && complete.final_hash == state.start.hash;
        if !valid {
            return Err(Status::invalid_argument(
                "blob upload final integrity check failed",
            ));
        }
        if state.start.direction == BLOB_TRANSFER_UPLOAD {
            self.provider
                .blobs
                .blobs
                .lock()
                .expect("fixture blobs lock")
                .insert(complete.final_hash.clone(), state.bytes.clone());
        }
        self.counters
            .blob_transfer_completions
            .fetch_add(1, Ordering::Relaxed);
        Ok(Response::new(blob_transfer_result(
            &state.start,
            &state.bytes,
        )))
    }

    #[expect(
        clippy::expect_used,
        reason = "This benchmark uses fixed local workload inputs; failure indicates a defect in its benchmark fixture."
    )]
    async fn abort_blob_transfer(
        &self,
        request: Request<pb::BlobTransferAbort>,
    ) -> Result<Response<()>, Status> {
        self.transfers
            .lock()
            .expect("fixture transfer lock")
            .remove(&request.into_inner().transfer_id);
        Ok(Response::new(()))
    }

    async fn open_stream(
        &self,
        request: Request<tonic::Streaming<pb::PortStreamCommand>>,
    ) -> Result<Response<Self::OpenStreamStream>, Status> {
        let mut commands = request.into_inner();
        let (sender, receiver) = mpsc::channel(64);
        let counters = self.counters.clone();
        tokio::spawn(async move {
            let mut credit = 0u32;
            let mut sequence = 0u64;
            while let Ok(Some(command)) = commands.message().await {
                match command.command {
                    Some(pb::port_stream_command::Command::Open(open_command)) => {
                        credit = open_command.initial_credit;
                        if sender
                            .send(Ok(pb::PortStreamEvent {
                                event: Some(pb::port_stream_event::Event::Opened(
                                    pb::StreamOpened {
                                        stream_id: "fixture-stream".into(),
                                    },
                                )),
                            }))
                            .await
                            .is_err()
                        {
                            return;
                        }
                    }
                    Some(pb::port_stream_command::Command::Credit(credit_command)) => {
                        counters.credits_received.fetch_add(1, Ordering::Relaxed);
                        credit = credit.saturating_add(credit_command.amount);
                    }
                    Some(pb::port_stream_command::Command::Ack(ack_command)) => {
                        counters.acks_received.fetch_add(1, Ordering::Relaxed);
                        if sequence == STREAM_ITEMS && ack_command.sequence == sequence {
                            let _ = sender
                                .send(Ok(pb::PortStreamEvent {
                                    event: Some(pb::port_stream_event::Event::Completed(
                                        pb::StreamCompleted { sequence },
                                    )),
                                }))
                                .await;
                            return;
                        }
                        credit = credit.saturating_add(1);
                    }
                    Some(pb::port_stream_command::Command::Cancel(_)) => {
                        let _ = sender
                            .send(Ok(pb::PortStreamEvent {
                                event: Some(pb::port_stream_event::Event::Error(pb::PortError {
                                    code: "CANCELLED".into(),
                                    message: "stream cancelled by the client".into(),
                                    kind: "cancel".into(),
                                    retryable: true,
                                    terminal: false,
                                    details_json: Vec::new(),
                                    correlation_id: String::new(),
                                })),
                            }))
                            .await;
                        return;
                    }
                    Some(pb::port_stream_command::Command::Close(_)) => {
                        let _ = sender
                            .send(Ok(pb::PortStreamEvent {
                                event: Some(pb::port_stream_event::Event::Completed(
                                    pb::StreamCompleted { sequence },
                                )),
                            }))
                            .await;
                        return;
                    }
                    None => return,
                }
                while credit > 0 && sequence < STREAM_ITEMS {
                    sequence += 1;
                    credit -= 1;
                    counters.items_sent.fetch_add(1, Ordering::Relaxed);
                    if sender
                        .send(Ok(pb::PortStreamEvent {
                            event: Some(pb::port_stream_event::Event::Item(pb::StreamItem {
                                sequence,
                                payload_json: serde_json::to_vec(&payload(STREAM_ITEM_BYTES))
                                    .unwrap_or_default(),
                            })),
                        }))
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
            }
        });
        let stream = Box::pin(stream::unfold(receiver, |mut receiver| async move {
            receiver.recv().await.map(|event| (event, receiver))
        }));
        Ok(Response::new(stream))
    }

    async fn capabilities(
        &self,
        _request: Request<pb::CapabilitiesRequest>,
    ) -> Result<Response<pb::CapabilitiesResponse>, Status> {
        Ok(Response::new(pb::CapabilitiesResponse {
            port: vec![
                "blobStorePort".into(),
                "jobConsumer".into(),
                "executionStore".into(),
            ],
            capability: vec![
                "blob.reference.v1".into(),
                "blob.transfer.stream.v1".into(),
                "blob.transfer.unary.v1".into(),
                "blob.transfer.resume.v1".into(),
            ],
        }))
    }

    async fn health(
        &self,
        _request: Request<pb::HealthRequest>,
    ) -> Result<Response<pb::HealthResponse>, Status> {
        Ok(Response::new(pb::HealthResponse {
            ok: true,
            status: "ready".into(),
            reason: String::new(),
        }))
    }
}

fn blob_transfer_error(message: &str, retryable: bool) -> pb::BlobTransferEvent {
    pb::BlobTransferEvent {
        event: Some(pb::blob_transfer_event::Event::Error(pb::PortError {
            code: "BLOB_TRANSFER_FAILED".into(),
            message: message.into(),
            kind: "blob_transfer".into(),
            retryable,
            terminal: !retryable,
            details_json: Vec::new(),
            correlation_id: String::new(),
        })),
    }
}

fn blob_transfer_result(start: &pb::BlobTransferStart, bytes: &[u8]) -> pb::BlobTransferResult {
    pb::BlobTransferResult {
        accepted: true,
        transfer_id: start.transfer_id.clone(),
        hash: BlobRef::content_hash(bytes),
        size: bytes.len() as u64,
        location: if start.location.is_empty() {
            "memory://fixture".into()
        } else {
            start.location.clone()
        },
        content_type: start.content_type.clone(),
        schema_version: start.schema_version,
        message: String::new(),
    }
}

fn fixture_service(
    counters: Arc<TransportCounters>,
    blobs: Arc<FixtureBlobs>,
    transfers: Arc<Mutex<HashMap<String, FixtureTransfer>>>,
) -> FixturePortService {
    FixturePortService {
        counters,
        provider: FixtureProvider {
            blobs,
            blobs_puts: AtomicUsize::new(0),
            blobs_gets: AtomicUsize::new(0),
        },
        transfers,
    }
}

fn encode_connect_response<T: Message>(
    result: Result<Response<T>, Status>,
) -> (StatusCode, Vec<u8>) {
    match result {
        Ok(response) => (StatusCode::OK, response.into_inner().encode_to_vec()),
        Err(error) => (StatusCode::BAD_REQUEST, error.message().as_bytes().to_vec()),
    }
}

#[expect(
    clippy::expect_used,
    reason = "This benchmark uses fixed local workload inputs; failure indicates a defect in its benchmark fixture."
)]
async fn spawn_tonic_server(
    counters: Arc<TransportCounters>,
) -> Result<(String, JoinHandle<()>), String> {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .map_err(|_error| format!("bind tonic fixture server: {error}", error = "<redacted>"))?;
    let address = listener
        .local_addr()
        .map_err(|_error| format!("fixture server address: {error}", error = "<redacted>"))?;
    let service = FixturePortService {
        counters,
        provider: FixtureProvider::default(),
        transfers: Arc::new(Mutex::new(HashMap::new())),
    };
    let handle = tokio::spawn(async move {
        Server::builder()
            .add_service(pb::port_bridge_service_server::PortBridgeServiceServer::new(service))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .expect("tonic fixture server");
    });
    Ok((format!("http://{address}"), handle))
}

#[expect(
    clippy::expect_used,
    reason = "This benchmark uses fixed local workload inputs; failure indicates a defect in its benchmark fixture."
)]
async fn spawn_connect_server(
    counters: Arc<TransportCounters>,
) -> Result<(String, JoinHandle<()>), String> {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .map_err(|_error| format!("bind connect fixture server: {error}", error = "<redacted>"))?;
    let address = listener
        .local_addr()
        .map_err(|_error| format!("fixture server address: {error}", error = "<redacted>"))?;
    let provider = Arc::new(FixtureProvider::default());
    let provider_invoke = provider.clone();
    let counters_invoke = counters.clone();
    let transfers = Arc::new(Mutex::new(HashMap::new()));
    let app = Router::new()
        .route(
            "/flektor.port_bridge.v1.PortBridgeService/Invoke",
            post(move |body: Bytes| {
                let provider = provider_invoke.clone();
                let counters = counters_invoke.clone();
                async move {
                    let request = pb::PortRequest::decode(body.as_ref())
                        .expect("fixture connect request decodes");
                    let encoded = request.encode_to_vec();
                    counters.requests.fetch_add(1, Ordering::Relaxed);
                    counters.record_operation(&request);
                    counters
                        .request_bytes
                        .fetch_add(encoded.len(), Ordering::Relaxed);
                    let reply = provider.reply(&request);
                    let encoded_reply = reply.encode_to_vec();
                    counters
                        .reply_bytes
                        .fetch_add(encoded_reply.len(), Ordering::Relaxed);
                    ([("content-type", "application/proto")], encoded_reply)
                }
            }),
        )
        .route(
            "/flektor.port_bridge.v1.PortBridgeService/BeginBlobTransfer",
            post({
                let blobs = provider.blobs.clone();
                let transfers = transfers.clone();
                let counters = counters.clone();
                move |body: Bytes| {
                    let blobs = blobs.clone();
                    let transfers = transfers.clone();
                    let counters = counters.clone();
                    async move {
                        let request = pb::BlobTransferStart::decode(body.as_ref())
                            .expect("fixture connect blob start decodes");
                        let service = fixture_service(counters, blobs, transfers);
                        encode_connect_response(
                            service.begin_blob_transfer(Request::new(request)).await,
                        )
                    }
                }
            }),
        )
        .route(
            "/flektor.port_bridge.v1.PortBridgeService/UploadBlobChunk",
            post({
                let blobs = provider.blobs.clone();
                let transfers = transfers.clone();
                let counters = counters.clone();
                move |body: Bytes| {
                    let blobs = blobs.clone();
                    let transfers = transfers.clone();
                    let counters = counters.clone();
                    async move {
                        let request = pb::BlobTransferChunk::decode(body.as_ref())
                            .expect("fixture connect blob chunk decodes");
                        let service = fixture_service(counters, blobs, transfers);
                        encode_connect_response(
                            service.upload_blob_chunk(Request::new(request)).await,
                        )
                    }
                }
            }),
        )
        .route(
            "/flektor.port_bridge.v1.PortBridgeService/DownloadBlobChunk",
            post({
                let blobs = provider.blobs.clone();
                let transfers = transfers.clone();
                let counters = counters.clone();
                move |body: Bytes| {
                    let blobs = blobs.clone();
                    let transfers = transfers.clone();
                    let counters = counters.clone();
                    async move {
                        let request = pb::BlobTransferChunkRequest::decode(body.as_ref())
                            .expect("fixture connect blob chunk request decodes");
                        let service = fixture_service(counters, blobs, transfers);
                        encode_connect_response(
                            service.download_blob_chunk(Request::new(request)).await,
                        )
                    }
                }
            }),
        )
        .route(
            "/flektor.port_bridge.v1.PortBridgeService/CompleteBlobTransfer",
            post({
                let blobs = provider.blobs.clone();
                let transfers = transfers.clone();
                let counters = counters.clone();
                move |body: Bytes| {
                    let blobs = blobs.clone();
                    let transfers = transfers.clone();
                    let counters = counters.clone();
                    async move {
                        let request = pb::BlobTransferComplete::decode(body.as_ref())
                            .expect("fixture connect blob complete decodes");
                        let service = fixture_service(counters, blobs, transfers);
                        encode_connect_response(
                            service.complete_blob_transfer(Request::new(request)).await,
                        )
                    }
                }
            }),
        )
        .route(
            "/flektor.port_bridge.v1.PortBridgeService/AbortBlobTransfer",
            post({
                let transfers = transfers.clone();
                let counters = counters.clone();
                let blobs = provider.blobs.clone();
                move |body: Bytes| {
                    let transfers = transfers.clone();
                    let counters = counters.clone();
                    let blobs = blobs.clone();
                    async move {
                        let request = pb::BlobTransferAbort::decode(body.as_ref())
                            .expect("fixture connect blob abort decodes");
                        let service = fixture_service(counters, blobs, transfers);
                        match service.abort_blob_transfer(Request::new(request)).await {
                            Ok(_) => (StatusCode::OK, Vec::new()),
                            Err(error) => {
                                (StatusCode::BAD_REQUEST, error.message().as_bytes().to_vec())
                            }
                        }
                    }
                }
            }),
        )
        .route(
            "/flektor.port_bridge.v1.PortBridgeService/Capabilities",
            post(|| async {
                (
                    StatusCode::OK,
                    pb::CapabilitiesResponse {
                        port: vec![
                            "blobStorePort".into(),
                            "jobConsumer".into(),
                            "executionStore".into(),
                        ],
                        capability: vec![
                            "blob.reference.v1".into(),
                            "blob.transfer.unary.v1".into(),
                        ],
                    }
                    .encode_to_vec(),
                )
            }),
        )
        .route(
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
    let handle = tokio::spawn(async move {
        axum::serve(
            listener,
            app.layer(DefaultBodyLimit::max(OFFLOAD_MAX_BYTES + 1_048_576)),
        )
        .await
        .expect("connect fixture server");
    });
    Ok((format!("http://{address}/"), handle))
}

struct ProcessMeter {
    system: System,
    pid: Pid,
}

impl ProcessMeter {
    fn new() -> Option<Self> {
        let pid = get_current_pid().ok()?;
        Some(Self {
            system: System::new().ok()?,
            pid,
        })
    }

    fn sample(&mut self) -> (f64, u64) {
        self.system.refresh_processes_specifics(
            ProcessesToUpdate::Some(&[self.pid]),
            true,
            ProcessRefreshKind::nothing().with_memory().with_cpu(),
        );
        self.system.process(self.pid).map_or((0.0, 0), |process| {
            (f64::from(process.cpu_usage()), process.memory())
        })
    }
}

struct MemorySampler {
    handle: JoinHandle<()>,
    peak: Arc<AtomicU64>,
}

impl MemorySampler {
    fn start() -> Self {
        let mut meter = ProcessMeter::new();
        let initial_rss = meter.as_mut().map_or(0, |meter| meter.sample().1);
        let peak = Arc::new(AtomicU64::new(initial_rss));
        let peak_for_task = peak.clone();
        let handle = tokio::spawn(async move {
            let Some(mut meter) = meter else {
                return;
            };
            let mut ticker = interval(Duration::from_millis(25));
            ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
            loop {
                ticker.tick().await;
                let (_, rss) = meter.sample();
                peak_for_task.fetch_max(rss, Ordering::Relaxed);
            }
        });
        Self { handle, peak }
    }

    fn stop(self) -> u64 {
        self.handle.abort();
        self.peak.load(Ordering::Relaxed)
    }
}

struct UnaryTiming {
    samples: Vec<u128>,
    time_to_first: Duration,
    time_to_last: Duration,
}

async fn measure_concurrent<F, Fut>(
    concurrency: usize,
    iterations: usize,
    op: F,
) -> Result<UnaryTiming, String>
where
    F: Fn() -> Fut + Clone + Send + Sync + 'static,
    Fut: Future<Output = Result<(), String>> + Send + 'static,
{
    let started = Instant::now();
    let mut workers = Vec::with_capacity(concurrency);
    for _ in 0..concurrency {
        let op = op.clone();
        workers.push(tokio::spawn(async move {
            let mut samples = Vec::with_capacity(iterations);
            let mut completions = Vec::with_capacity(iterations);
            for _ in 0..iterations {
                let call_started = Instant::now();
                op().await?;
                samples.push(call_started.elapsed().as_nanos());
                completions.push(Instant::now());
            }
            Ok::<(Vec<u128>, Vec<Instant>), String>((samples, completions))
        }));
    }
    let mut samples = Vec::with_capacity(concurrency * iterations);
    let mut completions = Vec::with_capacity(concurrency * iterations);
    for worker in workers {
        let (mut worker_samples, mut worker_completions) =
            worker.await.map_err(|error| error.to_string())??;
        samples.append(&mut worker_samples);
        completions.append(&mut worker_completions);
    }
    let time_to_first = completions
        .iter()
        .min()
        .map(|first| first.duration_since(started))
        .unwrap_or_default();
    let time_to_last = completions
        .iter()
        .max()
        .map(|last| last.duration_since(started))
        .unwrap_or_default();
    Ok(UnaryTiming {
        samples,
        time_to_first,
        time_to_last,
    })
}

struct InProcessBlobStore {
    blobs: Mutex<HashMap<String, Vec<u8>>>,
    puts: AtomicUsize,
    gets: AtomicUsize,
    put_bytes: AtomicUsize,
    get_bytes: AtomicUsize,
}

impl InProcessBlobStore {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            blobs: Mutex::new(HashMap::new()),
            puts: AtomicUsize::new(0),
            gets: AtomicUsize::new(0),
            put_bytes: AtomicUsize::new(0),
            get_bytes: AtomicUsize::new(0),
        })
    }
}

#[async_trait]
impl BlobStorePort for InProcessBlobStore {
    #[expect(
        clippy::expect_used,
        reason = "This benchmark uses fixed local workload inputs; failure indicates a defect in its benchmark fixture."
    )]
    async fn put_if_absent(
        &self,
        _context: &NodeContext,
        blob: BlobInput,
    ) -> Result<BlobRef, CoreError> {
        let hash = BlobRef::content_hash(&blob.bytes);
        self.blobs
            .lock()
            .expect("blob lock")
            .entry(hash.clone())
            .or_insert(blob.bytes.clone());
        self.puts.fetch_add(1, Ordering::Relaxed);
        self.put_bytes
            .fetch_add(blob.bytes.len(), Ordering::Relaxed);
        Ok(BlobRef {
            hash,
            size: blob.bytes.len() as u64,
            location: "memory://fixture".into(),
            content_type: blob.content_type,
            schema_version: blob.schema_version,
        })
    }

    #[expect(
        clippy::expect_used,
        reason = "This benchmark uses fixed local workload inputs; failure indicates a defect in its benchmark fixture."
    )]
    async fn get(&self, _context: &NodeContext, reference: &BlobRef) -> Result<Vec<u8>, CoreError> {
        self.gets.fetch_add(1, Ordering::Relaxed);
        let bytes = self
            .blobs
            .lock()
            .expect("blob lock")
            .get(&reference.hash)
            .cloned()
            .ok_or_else(|| CoreError::Blob {
                reason: "fixture blob not found".into(),
            })?;
        self.get_bytes.fetch_add(bytes.len(), Ordering::Relaxed);
        Ok(bytes)
    }

    async fn delete(&self, _context: &NodeContext, _reference: &BlobRef) -> Result<(), CoreError> {
        Ok(())
    }
}

fn unary_request(port: &str, operation: &str, args: Value) -> ContractPortBridgeRequest {
    ContractPortBridgeRequest::new(&NodeContext::new(), port, operation, args)
}

fn to_client_request(request: ContractPortBridgeRequest) -> PortBridgeRequest {
    PortBridgeRequest {
        version: request.version,
        call_id: request.call_id,
        port: request.port,
        operation: request.operation,
        args: request.args,
        context: PortBridgeCallContext {
            request_id: request.context.request_id,
            correlation_id: request.context.correlation_id,
            idempotency_key: request.context.idempotency_key,
            attempt: request.context.attempt,
            deadline_at: request
                .context
                .deadline_at
                .map(|value| value.timestamp_millis().max(0) as u64),
            trace_context: request.context.trace_context,
            principal: request.context.principal,
            baggage: request.context.baggage,
            metadata: request.context.metadata,
        },
    }
}

fn stream_request(port: &str, operation: &str, args: Value) -> PortBridgeRequest {
    to_client_request(unary_request(port, operation, args))
}

fn blob_config() -> BlobOffloadConfig {
    BlobOffloadConfig {
        enabled: true,
        threshold_bytes: OFFLOAD_THRESHOLD_BYTES,
        max_bytes: OFFLOAD_MAX_BYTES,
        max_depth: 64,
        hydration_mode: BlobHydrationMode::Eager,
        max_outputs: 1024,
        transfer: Default::default(),
    }
}

struct TimingMetadata<'a> {
    lane: &'a str,
    boundary: &'a str,
    throughput: f64,
    cpu: f64,
    rss: u64,
    peak_rss: u64,
    cache_state: &'a str,
}

#[expect(
    clippy::expect_used,
    reason = "This benchmark uses fixed local workload inputs; failure indicates a defect in its benchmark fixture."
)]
fn timing_json(mut base: Value, timing: &UnaryTiming, metadata: TimingMetadata<'_>) -> Value {
    let mut samples = timing.samples.clone();
    let p50 = percentile(&mut samples, 50);
    let p95 = percentile(&mut samples, 95);
    let p99 = percentile(&mut samples, 99);
    let object = base.as_object_mut().expect("measurement object");
    object.insert("lane".into(), json!(metadata.lane));
    object.insert("boundary".into(), json!(metadata.boundary));
    object.insert("cacheState".into(), json!(metadata.cache_state));
    object.insert("p50Micros".into(), json!(p50 as f64 / 1_000.0));
    object.insert("p95Micros".into(), json!(p95 as f64 / 1_000.0));
    object.insert("p99Micros".into(), json!(p99 as f64 / 1_000.0));
    object.insert(
        "timeToFirstMicros".into(),
        json!(timing.time_to_first.as_micros() as f64),
    );
    object.insert(
        "timeToLastMicros".into(),
        json!(timing.time_to_last.as_micros() as f64),
    );
    object.insert("throughputOpsPerSecond".into(), json!(metadata.throughput));
    object.insert("cpuPercent".into(), json!(metadata.cpu));
    object.insert("rssBytes".into(), json!(metadata.rss));
    object.insert("peakRssBytes".into(), json!(metadata.peak_rss));
    object.insert("providerIncluded".into(), json!(true));
    object.insert("clockRefreshesExcluded".into(), json!(true));
    json!(object.clone())
}

fn is_transport_message_limit_error(error: &CoreError, server_requests: usize) -> bool {
    server_requests == 0 && matches!(error, CoreError::Store { .. })
}

struct LaneContext {
    transport: Arc<dyn PortBridgeTransport>,
    counters: Arc<TransportCounters>,
    endpoint: String,
    server: Option<JoinHandle<()>>,
}

impl LaneContext {
    fn in_process() -> Self {
        let counters = Arc::new(TransportCounters::default());
        Self {
            transport: Arc::new(InProcessTransport {
                counters: counters.clone(),
                provider: FixtureProvider::default(),
            }),
            counters,
            endpoint: "in-process".into(),
            server: None,
        }
    }

    async fn tonic() -> Result<Self, String> {
        let counters = Arc::new(TransportCounters::default());
        let (endpoint, server) = spawn_tonic_server(counters.clone()).await?;
        let client = PortBridgeClient::connect(endpoint.clone())
            .await
            .map_err(|_error| format!("tonic client connect: {error}", error = "<redacted>"))?;
        Ok(Self {
            transport: Arc::new(client),
            counters,
            endpoint,
            server: Some(server),
        })
    }

    async fn connect() -> Result<Self, String> {
        let counters = Arc::new(TransportCounters::default());
        let (endpoint, server) = spawn_connect_server(counters.clone()).await?;
        let client = ConnectPortBridgeClient::connect(endpoint.clone())
            .map_err(|_error| format!("connect client connect: {error}", error = "<redacted>"))?;
        let mut ready_error = None;
        for _ in 0..100 {
            match client.health().await {
                Ok(health) if health.ok => {
                    ready_error = None;
                    break;
                }
                Ok(health) => {
                    ready_error = Some(format!(
                        "connect fixture reported unhealthy status: {}",
                        health.status
                    ));
                    break;
                }
                Err(error) => {
                    ready_error = Some(error.to_string());
                    yield_now().await;
                }
            }
        }
        if let Some(_error) = ready_error {
            return Err(format!(
                "connect fixture readiness failed: {error}",
                error = "<redacted>"
            ));
        }
        PortBridgeTransport::invoke(
            &client,
            unary_request("bench.port", "invoke", payload(1_024)),
        )
        .await
        .map_err(|_error| {
            format!(
                "connect fixture unary readiness failed: {error}",
                error = "<redacted>"
            )
        })?;
        counters.reset();
        Ok(Self {
            transport: Arc::new(client),
            counters,
            endpoint,
            server: Some(server),
        })
    }
}

impl Drop for LaneContext {
    fn drop(&mut self) {
        if let Some(server) = self.server.take() {
            server.abort();
        }
    }
}

async fn measure_unary_lane(
    lane_context: &LaneContext,
    lane_name: &str,
    boundary: &str,
    payload_bytes: usize,
    concurrency: usize,
    meter: &mut Option<ProcessMeter>,
) -> Result<Value, String> {
    let iterations = iterations_for(payload_bytes);
    let warmup = (iterations / 20).max(3);
    let request = unary_request("bench.port", "invoke", payload(payload_bytes));
    for _ in 0..warmup {
        lane_context
            .transport
            .invoke(request.clone())
            .await
            .map_err(|_error| {
                format!(
                    "{lane_name} payload={payload_bytes} warmup: {error}",
                    error = "<redacted>"
                )
            })?;
    }
    lane_context.counters.reset();
    let sampler = MemorySampler::start();
    let transport = lane_context.transport.clone();
    let request_for_op = request.clone();
    let op = move || {
        let transport = transport.clone();
        let request = request_for_op.clone();
        async move {
            transport
                .invoke(request)
                .await
                .map(|_| ())
                .map_err(|error| error.to_string())
        }
    };
    let timing = measure_concurrent(concurrency, iterations, op).await?;
    let expected = concurrency * iterations;
    let observed = lane_context.counters.requests.load(Ordering::Relaxed);
    if observed != expected {
        return Err(format!(
            "{lane_name} server observed {observed} requests, expected {expected}"
        ));
    }
    let attempted = concurrency * iterations;
    let completed = timing.samples.len();
    let total_nanos = timing.time_to_last.as_nanos().max(1);
    let throughput = completed as f64 / (total_nanos as f64 / 1_000_000_000.0);
    let (cpu, rss) = meter.as_mut().map_or((0.0, 0), ProcessMeter::sample);
    let peak_rss = sampler.stop();
    Ok(timing_json(
        json!({
            "payload": payload_name(payload_bytes),
            "payloadBytes": payload_bytes,
            "concurrency": concurrency,
            "iterations": iterations,
            "attemptedOperations": attempted,
            "completedOperations": completed,
            "serverRequests": observed,
            "encodedRequestBytes": lane_context.counters.request_bytes.load(Ordering::Relaxed),
            "encodedReplyBytes": lane_context.counters.reply_bytes.load(Ordering::Relaxed),
            "clockRefreshesExcluded": true,
        }),
        &timing,
        TimingMetadata {
            lane: lane_name,
            boundary,
            throughput,
            cpu,
            rss,
            peak_rss,
            cache_state: "warmed process; fixture server already started; no connection or channel construction during measurement",
        },
    ))
}

async fn tonic_message_limit_probe(lane_context: &LaneContext) -> Result<Value, String> {
    lane_context.counters.reset();
    let request = unary_request("bench.port", "invoke", payload(16_777_216));
    match lane_context.transport.invoke(request).await {
        Ok(_) => {
            Err("the 16 MiB accepted maximum unexpectedly passed the tonic transport limit".into())
        }
        Err(error)
            if is_transport_message_limit_error(
                &error,
                lane_context.counters.requests.load(Ordering::Relaxed),
            ) =>
        {
            Ok(json!({
                "lane": "tonic_http2_unary",
                "boundary": "real loopback Tonic HTTP/2 unary port invocation",
                "payload": "16_mib",
                "payloadBytes": 16_777_216,
                "limitProbe": "tonic default message limit rejects the accepted maximum payload",
                "messageSizeLimitExceeded": true,
                "attemptedOperations": 1,
                "completedOperations": 0,
                "serverRequests": lane_context.counters.requests.load(Ordering::Relaxed),
                "encodedRequestBytes": lane_context.counters.request_bytes.load(Ordering::Relaxed),
                "encodedReplyBytes": lane_context.counters.reply_bytes.load(Ordering::Relaxed),
                "error": error.to_string(),
                "providerIncluded": true,
                "clockRefreshesExcluded": true,
                "cacheState": "warmed process; fixture server already started"
            }))
        }
        Err(_error) => Err(format!(
            "unexpected Tonic limit probe result: {error}",
            error = "<redacted>"
        )),
    }
}

#[expect(
    clippy::expect_used,
    reason = "This benchmark uses fixed local workload inputs; failure indicates a defect in its benchmark fixture."
)]
async fn blob_offload_measurement(
    lane_name: &str,
    boundary: &str,
    store: &dyn BlobStorePort,
    payload_bytes: usize,
    meter: &mut Option<ProcessMeter>,
) -> Result<Value, String> {
    let iterations = if payload_bytes >= 16_777_216 { 5 } else { 20 };
    let context = NodeContext::new();
    let config = blob_config();
    let value = payload(payload_bytes);
    let serialized = serde_json::to_vec(&value).expect("payload serializes");
    let mut samples = Vec::with_capacity(iterations);
    for _ in 0..iterations {
        let started = Instant::now();
        let reference = offload_output_value(store, &context, &value, &config)
            .await
            .map_err(|_error| {
                format!("{lane_name} offload failed: {error}", error = "<redacted>")
            })?;
        samples.push(started.elapsed().as_nanos());
        black_box(reference);
    }
    let p50 = percentile(&mut samples, 50);
    let p95 = percentile(&mut samples, 95);
    let p99 = percentile(&mut samples, 99);
    let (cpu, rss) = meter.as_mut().map_or((0.0, 0), ProcessMeter::sample);
    let offloaded = serialized.len() >= config.threshold_bytes;
    Ok(json!({
        "lane": lane_name,
        "boundary": boundary,
        "payload": payload_name(payload_bytes),
        "payloadBytes": payload_bytes,
        "offloaded": offloaded,
        "serializedBytes": serialized.len(),
        "inlineBytes": if offloaded { 0 } else { serialized.len() },
        "iterations": iterations,
        "p50Micros": p50 as f64 / 1_000.0,
        "p95Micros": p95 as f64 / 1_000.0,
        "p99Micros": p99 as f64 / 1_000.0,
        "cpuPercent": cpu,
        "rssBytes": rss,
        "providerIncluded": true,
        "clockRefreshesExcluded": true,
        "cacheState": "warmed process; in-memory store; no network"
    }))
}

async fn blob_hydration_measurement(
    lane_name: &str,
    boundary: &str,
    store: &dyn BlobStorePort,
    reference_value: &Value,
    payload_bytes: usize,
    meter: &mut Option<ProcessMeter>,
) -> Result<Value, String> {
    let iterations = if payload_bytes >= 16_777_216 { 5 } else { 20 };
    let context = NodeContext::new();
    let config = blob_config();
    let mut samples = Vec::with_capacity(iterations);
    let mut total_hydrated_bytes = 0usize;
    for _ in 0..iterations {
        let mut hydrated_bytes = 0usize;
        let started = Instant::now();
        let materialized = materialize_output_value(
            store,
            &context,
            reference_value,
            &config,
            &mut hydrated_bytes,
        )
        .await
        .map_err(|_error| {
            format!(
                "{lane_name} hydration failed: {error}",
                error = "<redacted>"
            )
        })?;
        samples.push(started.elapsed().as_nanos());
        total_hydrated_bytes = total_hydrated_bytes.saturating_add(hydrated_bytes);
        black_box(materialized);
    }
    let p50 = percentile(&mut samples, 50);
    let p95 = percentile(&mut samples, 95);
    let p99 = percentile(&mut samples, 99);
    let (cpu, rss) = meter.as_mut().map_or((0.0, 0), ProcessMeter::sample);
    Ok(json!({
        "lane": lane_name,
        "boundary": boundary,
        "payload": payload_name(payload_bytes),
        "payloadBytes": payload_bytes,
        "hydratedBytes": total_hydrated_bytes / iterations,
        "iterations": iterations,
        "p50Micros": p50 as f64 / 1_000.0,
        "p95Micros": p95 as f64 / 1_000.0,
        "p99Micros": p99 as f64 / 1_000.0,
        "cpuPercent": cpu,
        "rssBytes": rss,
        "providerIncluded": true,
        "clockRefreshesExcluded": true,
        "cacheState": "warmed process; in-memory store; no network"
    }))
}

async fn measure_remote_blob_lanes(
    lane_context: &LaneContext,
    payload_bytes: usize,
    transport_name: &str,
    transport_protocol: &str,
    boundary: &str,
    meter: &mut Option<ProcessMeter>,
) -> Result<Vec<Value>, String> {
    let offload_lane = format!("blob_offload_remote_{transport_name}");
    let hydration_lane = format!("blob_hydration_remote_{transport_name}");
    let store = Arc::new(RemoteBlobStorePort::new(lane_context.transport.clone()));
    let context = NodeContext::new();
    let config = blob_config();
    let value = payload(payload_bytes);
    let serialized_bytes = serde_json::to_vec(&value)
        .map_err(|_error| {
            format!(
                "remote blob payload serialization failed: {error}",
                error = "<redacted>"
            )
        })?
        .len();
    let offloaded = serialized_bytes >= config.threshold_bytes;
    let iterations = if payload_bytes >= 1_048_576 { 10 } else { 20 };
    let chunked = offloaded && serialized_bytes > 256 * 1024;
    let mut samples = Vec::with_capacity(iterations);
    let mut reference_value = Value::Null;
    lane_context.counters.reset();
    for _ in 0..iterations {
        let started = Instant::now();
        match offload_output_value(&*store, &context, &value, &config).await {
            Ok(reference) => reference_value = reference,
            Err(_error) => {
                return Err(format!(
                    "remote offload failed: {error}",
                    error = "<redacted>"
                ));
            }
        }
        samples.push(started.elapsed().as_nanos());
    }
    let observed = lane_context.counters.requests.load(Ordering::Relaxed);
    let expected_remote_requests = if offloaded && !chunked { iterations } else { 0 };
    if observed != expected_remote_requests {
        return Err(format!(
            "remote blob server observed {observed} offload requests, expected {expected_remote_requests}"
        ));
    }
    let offload_request_bytes = lane_context.counters.request_bytes.load(Ordering::Relaxed);
    let offload_reply_bytes = lane_context.counters.reply_bytes.load(Ordering::Relaxed);
    let offload_transfer_starts = lane_context
        .counters
        .blob_transfer_starts
        .load(Ordering::Relaxed);
    let offload_chunks = lane_context.counters.blob_chunks.load(Ordering::Relaxed);
    let offload_chunk_bytes = lane_context
        .counters
        .blob_chunk_bytes
        .load(Ordering::Relaxed);
    let offload_transfer_completions = lane_context
        .counters
        .blob_transfer_completions
        .load(Ordering::Relaxed);
    let offload_logical_bytes = lane_context
        .counters
        .blob_logical_bytes
        .load(Ordering::Relaxed);
    let offload_encoded_bytes = lane_context
        .counters
        .blob_encoded_bytes
        .load(Ordering::Relaxed);
    let offload_transfer_rejections = lane_context
        .counters
        .blob_transfer_rejections
        .load(Ordering::Relaxed);
    lane_context.counters.reset();
    let mut hydration_samples = Vec::with_capacity(iterations);
    let mut total_hydrated_bytes = 0usize;
    for _ in 0..iterations {
        let mut hydrated_bytes = 0usize;
        let started = Instant::now();
        materialize_output_value(
            &*store,
            &context,
            &reference_value,
            &config,
            &mut hydrated_bytes,
        )
        .await
        .map_err(|_error| format!("remote hydration failed: {error}", error = "<redacted>"))?;
        hydration_samples.push(started.elapsed().as_nanos());
        total_hydrated_bytes = total_hydrated_bytes.saturating_add(hydrated_bytes);
    }
    let hydration_observed = lane_context.counters.requests.load(Ordering::Relaxed);
    if hydration_observed != expected_remote_requests {
        return Err(format!(
            "remote blob server observed {hydration_observed} hydration requests, expected {expected_remote_requests}"
        ));
    }
    let hydration_request_bytes = lane_context.counters.request_bytes.load(Ordering::Relaxed);
    let hydration_reply_bytes = lane_context.counters.reply_bytes.load(Ordering::Relaxed);
    let (cpu, rss) = meter.as_mut().map_or((0.0, 0), ProcessMeter::sample);
    let offload_p50 = percentile(&mut samples, 50);
    let offload_p95 = percentile(&mut samples, 95);
    let offload_p99 = percentile(&mut samples, 99);
    let hydration_p50 = percentile(&mut hydration_samples, 50);
    let hydration_p95 = percentile(&mut hydration_samples, 95);
    let hydration_p99 = percentile(&mut hydration_samples, 99);
    let cache_state = format!(
        "warmed process; fixture server already started; RemoteBlobStorePort over real {transport_protocol}"
    );
    Ok(vec![
        json!({
            "lane": offload_lane,
            "boundary": boundary,
            "payload": payload_name(payload_bytes),
            "payloadBytes": payload_bytes,
            "offloaded": offloaded,
            "serializedBytes": serialized_bytes,
            "inlineBytes": if offloaded { 0 } else { serialized_bytes },
            "putCount": expected_remote_requests,
            "iterations": iterations,
            "serverRequests": observed,
            "blobTransferStarts": offload_transfer_starts,
            "blobChunks": offload_chunks,
            "blobChunkBytes": offload_chunk_bytes,
            "blobLogicalBytes": offload_logical_bytes,
            "blobEncodedBytes": offload_encoded_bytes,
            "blobTransferRejections": offload_transfer_rejections,
            "blobTransferCompletions": offload_transfer_completions,
            "encodedRequestBytes": offload_request_bytes,
            "encodedReplyBytes": offload_reply_bytes,
            "p50Micros": offload_p50 as f64 / 1_000.0,
            "p95Micros": offload_p95 as f64 / 1_000.0,
            "p99Micros": offload_p99 as f64 / 1_000.0,
            "cpuPercent": cpu,
            "rssBytes": rss,
            "providerIncluded": true,
            "clockRefreshesExcluded": true,
            "cacheState": cache_state.clone()
        }),
        json!({
            "lane": hydration_lane,
            "boundary": boundary,
            "payload": payload_name(payload_bytes),
            "payloadBytes": payload_bytes,
            "hydratedBytes": total_hydrated_bytes / iterations,
            "getCount": expected_remote_requests,
            "iterations": iterations,
            "serverRequests": hydration_observed,
            "blobTransferStarts": lane_context.counters.blob_transfer_starts.load(Ordering::Relaxed),
            "blobChunks": lane_context.counters.blob_chunks.load(Ordering::Relaxed),
            "blobChunkBytes": lane_context.counters.blob_chunk_bytes.load(Ordering::Relaxed),
            "blobLogicalBytes": lane_context.counters.blob_logical_bytes.load(Ordering::Relaxed),
            "blobEncodedBytes": lane_context.counters.blob_encoded_bytes.load(Ordering::Relaxed),
            "blobTransferRejections": lane_context.counters.blob_transfer_rejections.load(Ordering::Relaxed),
            "blobTransferCompletions": lane_context.counters.blob_transfer_completions.load(Ordering::Relaxed),
            "encodedRequestBytes": hydration_request_bytes,
            "encodedReplyBytes": hydration_reply_bytes,
            "p50Micros": hydration_p50 as f64 / 1_000.0,
            "p95Micros": hydration_p95 as f64 / 1_000.0,
            "p99Micros": hydration_p99 as f64 / 1_000.0,
            "cpuPercent": cpu,
            "rssBytes": rss,
            "providerIncluded": true,
            "clockRefreshesExcluded": true,
            "cacheState": cache_state
        }),
    ])
}

async fn measure_stream_lane(
    client: PortBridgeClient,
    counters: Arc<TransportCounters>,
    meter: &mut Option<ProcessMeter>,
) -> Result<Value, String> {
    let initial_credit = 8u32;
    counters.reset();
    let request = stream_request("bench.port", "stream", payload(STREAM_ITEM_BYTES));
    let (mut stream, control) = client
        .open_stream_with_policy(
            request,
            initial_credit,
            PortBridgeStreamPolicy {
                auto_credit: false,
                auto_ack: false,
            },
        )
        .await
        .map_err(|_error| format!("open stream: {error}", error = "<redacted>"))?;
    let started = Instant::now();
    let mut items = 0u64;
    let mut total_payload_bytes = 0usize;
    let mut first_item_at = None;
    let mut last_item_at = None;
    while let Some(event) = stream.next().await {
        match event.map_err(|error| error.to_string())? {
            PortBridgeStreamEvent::Opened { .. } => {}
            PortBridgeStreamEvent::Item { sequence, payload } => {
                if items == 0 {
                    first_item_at = Some(started.elapsed());
                }
                items += 1;
                total_payload_bytes += serde_json::to_vec(&payload)
                    .map(|bytes| bytes.len())
                    .unwrap_or(0);
                last_item_at = Some(started.elapsed());
                control
                    .credit(1)
                    .await
                    .map_err(|_error| format!("stream credit: {error}", error = "<redacted>"))?;
                control
                    .ack(sequence)
                    .await
                    .map_err(|_error| format!("stream ack: {error}", error = "<redacted>"))?;
            }
            PortBridgeStreamEvent::Completed { sequence } => {
                if sequence != STREAM_ITEMS {
                    return Err(format!(
                        "stream completed at sequence {sequence}, expected {STREAM_ITEMS}"
                    ));
                }
                break;
            }
            PortBridgeStreamEvent::Error(error) => {
                return Err(format!("stream error {}: {}", error.code, "<redacted>"));
            }
        }
    }
    let elapsed = started.elapsed();
    let server_items = counters.items_sent.load(Ordering::Relaxed);
    if server_items != STREAM_ITEMS as usize {
        return Err(format!(
            "fixture server sent {server_items} items, expected {STREAM_ITEMS}"
        ));
    }
    if items != STREAM_ITEMS {
        return Err(format!(
            "client observed {items} items, expected {STREAM_ITEMS}"
        ));
    }
    let (cpu, rss) = meter.as_mut().map_or((0.0, 0), ProcessMeter::sample);
    let consumer_delay = last_item_at
        .and_then(|last| first_item_at.map(|first| last - first))
        .unwrap_or_default();
    Ok(json!({
        "lane": "tonic_http2_stream",
        "boundary": "real loopback Tonic HTTP/2 port stream with explicit credit and acknowledgements",
        "initialCredit": initial_credit,
        "items": STREAM_ITEMS,
        "itemBytes": STREAM_ITEM_BYTES,
        "totalPayloadBytes": total_payload_bytes,
        "itemsObserved": items,
        "serverItemsSent": server_items,
        "creditsSent": items,
        "acksSent": items,
        "serverCreditsReceived": counters.credits_received.load(Ordering::Relaxed),
        "serverAcksReceived": counters.acks_received.load(Ordering::Relaxed),
        "consumerDelayMicros": consumer_delay.as_micros() as f64,
        "totalStreamMicros": elapsed.as_micros() as f64,
        "throughputItemsPerSecond": items as f64 / (elapsed.as_micros() as f64 / 1_000_000.0),
        "cpuPercent": cpu,
        "rssBytes": rss,
        "providerIncluded": true,
        "clockRefreshesExcluded": true,
        "cacheState": "warmed process; fixture server already started; explicit credit and ack commands"
    }))
}

fn report_profile_progress(
    lane: &str,
    operations: usize,
    last_report: &mut Option<Instant>,
    counters: &TransportCounters,
) {
    if last_report.is_some_and(|reported| reported.elapsed() < Duration::from_secs(10)) {
        return;
    }
    let progress = format!(
        "PROFILE_PROGRESS lane={lane} operations={operations} receiverRequests={} receiverTransfers={} receiverChunks={} receiverItems={} receiverAcks={} receiverCredits={}\n",
        counters.requests.load(Ordering::Relaxed),
        counters.blob_transfer_starts.load(Ordering::Relaxed),
        counters.blob_chunks.load(Ordering::Relaxed),
        counters.items_sent.load(Ordering::Relaxed),
        counters.acks_received.load(Ordering::Relaxed),
        counters.credits_received.load(Ordering::Relaxed),
    );
    if let Ok(path) = var("FLEKTOR_PROFILE_HEARTBEAT_PATH") {
        let _ = fs::write(path, &progress);
    }
    eprint!("{progress}");
    *last_report = Some(Instant::now());
}

async fn profile_remote_blob_lane(
    lane_context: &LaneContext,
    lane: &str,
    payload_bytes: usize,
    duration: Duration,
) -> Result<(), String> {
    let store = RemoteBlobStorePort::new(lane_context.transport.clone());
    let context = NodeContext::new();
    let config = blob_config();
    let value = payload(payload_bytes);
    let expected_hydrated_bytes = serde_json::to_vec(&value)
        .map_err(|_error| {
            format!(
                "profile blob payload serialization: {error}",
                error = "<redacted>"
            )
        })?
        .len();
    let hydration = lane.starts_with("blob_hydration_");
    let reference = if hydration {
        Some(
            offload_output_value(&store, &context, &value, &config)
                .await
                .map_err(|_error| {
                    format!(
                        "prepare profile blob for hydration: {error}",
                        error = "<redacted>"
                    )
                })?,
        )
    } else {
        None
    };
    lane_context.counters.reset();
    let deadline = Instant::now() + duration;
    let mut last_report = None;
    let mut operations = 0usize;
    while Instant::now() < deadline {
        if let Some(reference) = reference.as_ref() {
            let mut hydrated_bytes = 0usize;
            let materialized =
                materialize_output_value(&store, &context, reference, &config, &mut hydrated_bytes)
                    .await
                    .map_err(|_error| {
                        format!("profile blob hydration: {error}", error = "<redacted>")
                    })?;
            if hydrated_bytes != expected_hydrated_bytes {
                return Err(format!(
                    "profile hydration returned {hydrated_bytes} bytes for the fixture payload"
                ));
            }
            black_box(materialized);
        } else {
            let reference = offload_output_value(&store, &context, &value, &config)
                .await
                .map_err(|_error| format!("profile blob offload: {error}", error = "<redacted>"))?;
            black_box(reference);
        }
        operations += 1;
        report_profile_progress(lane, operations, &mut last_report, &lane_context.counters);
    }
    Ok(())
}

async fn profile_unary_lane(
    lane_context: &LaneContext,
    lane: &str,
    payload_bytes: usize,
    concurrency: usize,
    duration: Duration,
) -> Result<(), String> {
    let request = unary_request("bench.port", "invoke", payload(payload_bytes));
    let deadline = Instant::now() + duration;
    let mut last_report = None;
    let mut operations = 0usize;
    while Instant::now() < deadline {
        for _ in 0..concurrency {
            lane_context
                .transport
                .invoke(request.clone())
                .await
                .map_err(|_error| {
                    format!("profile unary invocation: {error}", error = "<redacted>")
                })?;
            operations += 1;
        }
        report_profile_progress(lane, operations, &mut last_report, &lane_context.counters);
    }
    Ok(())
}

async fn profile_streaming_lane(
    lane_context: &LaneContext,
    duration: Duration,
) -> Result<(), String> {
    let client = PortBridgeClient::connect(lane_context.endpoint.clone())
        .await
        .map_err(|_error| {
            format!(
                "profile stream client connect: {error}",
                error = "<redacted>"
            )
        })?;
    let mut meter = None;
    let mut last_report = None;
    let mut operations = 0usize;
    let deadline = Instant::now() + duration;
    while Instant::now() < deadline {
        black_box(
            measure_stream_lane(client.clone(), lane_context.counters.clone(), &mut meter).await?,
        );
        operations += 1;
        report_profile_progress(
            "streaming_tonic",
            operations,
            &mut last_report,
            &lane_context.counters,
        );
    }
    Ok(())
}

struct TimedConsumer {
    inner: Arc<dyn JobConsumer>,
    samples: Arc<Mutex<Vec<u128>>>,
}

#[async_trait]
impl JobConsumer for TimedConsumer {
    #[expect(
        clippy::expect_used,
        reason = "This benchmark uses fixed local workload inputs; failure indicates a defect in its benchmark fixture."
    )]
    async fn receive_batch(
        &self,
        context: &NodeContext,
        limit: usize,
    ) -> Result<Vec<JobDelivery>, CoreError> {
        let started = Instant::now();
        let result = self.inner.receive_batch(context, limit).await;
        self.samples
            .lock()
            .expect("receive samples lock")
            .push(started.elapsed().as_nanos());
        result
    }
}

fn slow_processing_work(rounds: usize) {
    let mut bytes = b"flektor-deterministic-provider-work".to_vec();
    for round in 0..rounds {
        let digest = Sha256::digest(&bytes);
        bytes = digest.to_vec();
        black_box(round);
    }
    black_box(bytes);
}

#[expect(
    clippy::expect_used,
    reason = "This benchmark uses fixed local workload inputs; failure indicates a defect in its benchmark fixture."
)]
async fn measure_queue_lane(
    receive_limit: usize,
    workload: &str,
    meter: &mut Option<ProcessMeter>,
) -> Result<Value, String> {
    let jobs = if workload == "empty_polling" {
        Vec::new()
    } else {
        (0..QUEUE_JOBS as u64).map(fixture_job).collect()
    };
    let fixture = FixtureConsumer::new(jobs);
    let samples = Arc::new(Mutex::new(Vec::new()));
    let timed = TimedConsumer {
        inner: fixture.clone(),
        samples: samples.clone(),
    };
    let model = BatchingModel::new(
        Arc::new(timed),
        BatchingModelOptions {
            receive_limit,
            concurrency: 32,
            max_batches: if workload == "empty_polling" {
                Some(64)
            } else {
                None
            },
            max_empty_receives: if workload == "empty_polling" {
                None
            } else {
                Some(1)
            },
            ..BatchingModelOptions::default()
        },
    )
    .map_err(|_error| format!("batching model: {error}", error = "<redacted>"))?;
    let workload_for_handler = workload.to_owned();
    let handler = move |_| {
        let workload = workload_for_handler.clone();
        async move {
            if workload == "slow_processing" {
                slow_processing_work(256);
            }
            Ok(())
        }
    };
    let started = Instant::now();
    let outcome = model
        .run(&NodeContext::new(), CancellationToken::new(), handler)
        .await
        .map_err(|_error| format!("batching model run: {error}", error = "<redacted>"))?;
    let elapsed = started.elapsed();
    let (cpu, rss) = meter.as_mut().map_or((0.0, 0), ProcessMeter::sample);
    let mut receive_samples = samples.lock().expect("receive samples lock").clone();
    let p50 = percentile(&mut receive_samples, 50);
    let p95 = percentile(&mut receive_samples, 95);
    let p99 = percentile(&mut receive_samples, 99);
    Ok(json!({
        "lane": "queue_receive_batch",
        "boundary": "JobConsumer::receive_batch fixture driven by the worker batching model",
        "workload": workload,
        "receiveLimit": receive_limit,
        "concurrency": 32,
        "jobs": if workload == "empty_polling" { 0 } else { QUEUE_JOBS },
        "batches": outcome.batches,
        "emptyReceives": outcome.empty_receives,
        "batchSizesReturned": outcome.batch_sizes,
        "deliveriesReceived": outcome.deliveries_received,
        "deliveriesAcked": outcome.deliveries_acked,
        "deliveriesRetried": outcome.deliveries_retried,
        "deliveriesReturned": outcome.deliveries_returned,
        "inFlightPeak": outcome.in_flight_peak,
        "receiveCalls": fixture.receive_calls(),
        "deliveriesGranted": fixture.deliveries_granted(),
        "acknowledgements": fixture.acknowledgements(),
        "retries": fixture.retries(),
        "receiveP50Micros": p50 as f64 / 1_000.0,
        "receiveP95Micros": p95 as f64 / 1_000.0,
        "receiveP99Micros": p99 as f64 / 1_000.0,
        "throughputDeliveriesPerSecond": outcome.deliveries_received as f64 / (elapsed.as_micros() as f64 / 1_000_000.0),
        "timeToLastMicros": elapsed.as_micros() as f64,
        "cpuPercent": cpu,
        "rssBytes": rss,
        "providerIncluded": true,
        "clockRefreshesExcluded": true,
        "cacheState": "warmed process; deterministic fixture queue; production worker loop unchanged"
    }))
}

#[tokio::main]
async fn main() -> Result<(), String> {
    let output = args()
        .skip_while(|arg| arg != "--output")
        .nth(1)
        .unwrap_or_else(|| "target/ipc-results.json".into());
    let mut measurements = Vec::new();
    let mut meter = ProcessMeter::new();
    if let Some(meter) = meter.as_mut() {
        meter.sample();
    }

    let in_process = LaneContext::in_process();
    for payload_bytes in UNARY_PAYLOADS {
        for concurrency in CONCURRENCIES {
            if !selected_lane("port_bridge_in_process")
                || !selected_payload(payload_bytes)
                || !selected_concurrency(concurrency)
                || (payload_bytes >= OFFLOAD_MAX_BYTES && concurrency > 1)
            {
                continue;
            }
            measurements.push(
                measure_unary_lane(
                    &in_process,
                    "port_bridge_in_process",
                    "direct in-process PortBridgeTransport fixture (protobuf round trip, no network)",
                    payload_bytes,
                    concurrency,
                    &mut meter,
                )
                .await?,
            );
        }
    }

    let tonic = LaneContext::tonic().await?;
    for payload_bytes in UNARY_PAYLOADS {
        if payload_bytes >= 16_777_216 {
            if selected_lane("tonic_http2_unary") && selected_payload(payload_bytes) {
                measurements.push(tonic_message_limit_probe(&tonic).await?);
            }
            continue;
        }
        for concurrency in CONCURRENCIES {
            if !selected_lane("tonic_http2_unary")
                || !selected_payload(payload_bytes)
                || !selected_concurrency(concurrency)
            {
                continue;
            }
            measurements.push(
                measure_unary_lane(
                    &tonic,
                    "tonic_http2_unary",
                    "real loopback Tonic HTTP/2 unary port invocation",
                    payload_bytes,
                    concurrency,
                    &mut meter,
                )
                .await?,
            );
        }
    }

    let connect = if selected_lane("connect_http11_unary")
        || selected_lane("blob_offload_remote_connect_http11")
        || selected_lane("blob_hydration_remote_connect_http11")
    {
        Some(LaneContext::connect().await?)
    } else {
        None
    };
    if matches!(var("FLEKTOR_PROFILE_STEADY_STATE").as_deref(), Ok("1")) {
        let lane = var("FLEKTOR_BENCH_LANE").unwrap_or_default();
        let duration = Duration::from_secs(
            var("FLEKTOR_PROFILE_WORKLOAD_SECONDS")
                .ok()
                .and_then(|value| value.parse().ok())
                .filter(|value| *value > 0)
                .unwrap_or(90),
        );
        if lane == "streaming_tonic" {
            profile_streaming_lane(&tonic, duration).await?;
        } else if lane == "tonic_http2_unary" || lane == "connect_http11_unary" {
            let payload_bytes = var("FLEKTOR_BENCH_PAYLOAD_BYTES")
                .ok()
                .and_then(|value| value.parse().ok())
                .filter(|value| *value > 0)
                .unwrap_or(1_024);
            let concurrency = var("FLEKTOR_BENCH_CONCURRENCY")
                .ok()
                .and_then(|value| value.parse().ok())
                .filter(|value| *value > 0)
                .unwrap_or(1);
            if lane == "tonic_http2_unary" {
                profile_unary_lane(&tonic, &lane, payload_bytes, concurrency, duration).await?;
            } else {
                let connect = connect
                    .as_ref()
                    .ok_or_else(|| "Connect profile lane was not initialized".to_owned())?;
                profile_unary_lane(connect, &lane, payload_bytes, concurrency, duration).await?;
            }
        } else if lane.starts_with("blob_offload_remote_tonic_")
            || lane.starts_with("blob_hydration_remote_tonic_")
        {
            let payload_bytes = var("FLEKTOR_BENCH_PAYLOAD_BYTES")
                .ok()
                .and_then(|value| value.parse().ok())
                .filter(|value| *value > 0)
                .unwrap_or(16_777_216);
            profile_remote_blob_lane(&tonic, &lane, payload_bytes, duration).await?;
        } else if lane.starts_with("blob_offload_remote_connect_")
            || lane.starts_with("blob_hydration_remote_connect_")
        {
            let connect = connect
                .as_ref()
                .ok_or_else(|| "Connect profile lane was not initialized".to_owned())?;
            let payload_bytes = var("FLEKTOR_BENCH_PAYLOAD_BYTES")
                .ok()
                .and_then(|value| value.parse().ok())
                .filter(|value| *value > 0)
                .unwrap_or(16_777_216);
            profile_remote_blob_lane(connect, &lane, payload_bytes, duration).await?;
        } else {
            return Err(format!("unsupported IPC profiling lane: {lane}"));
        }
        return Ok(());
    }
    if selected_lane("connect_http11_unary") {
        let connect = connect
            .as_ref()
            .ok_or_else(|| "Connect lane was not initialized".to_owned())?;
        for payload_bytes in UNARY_PAYLOADS {
            for concurrency in CONCURRENCIES {
                if !selected_payload(payload_bytes)
                    || !selected_concurrency(concurrency)
                    || (payload_bytes >= OFFLOAD_MAX_BYTES && concurrency > 1)
                {
                    continue;
                }
                measurements.push(
                    measure_unary_lane(
                        connect,
                        "connect_http11_unary",
                        "real loopback Connect HTTP/1.1 unary port invocation",
                        payload_bytes,
                        concurrency,
                        &mut meter,
                    )
                    .await?,
                );
            }
        }
    }

    if selected_lane("streaming_tonic") {
        let stream_client = PortBridgeClient::connect(tonic.endpoint.clone())
            .await
            .map_err(|_error| format!("stream client connect: {error}", error = "<redacted>"))?;
        measurements
            .push(measure_stream_lane(stream_client, tonic.counters.clone(), &mut meter).await?);
    }

    let in_process_store = InProcessBlobStore::new();
    for payload_bytes in BLOB_PAYLOADS {
        if selected_lane("blob_offload_in_process") || selected_lane("blob_hydration_in_process") {
            if !selected_payload(payload_bytes) {
                continue;
            }
            if selected_lane("blob_offload_in_process") {
                measurements.push(blob_offload_measurement(
                    "blob_offload_in_process",
                    "snapshot offload through production offload_output_value with an in-process BlobStorePort",
                    &*in_process_store,
                    payload_bytes,
                    &mut meter,
                )
                .await?);
            }
            let context = NodeContext::new();
            let config = blob_config();
            let value = payload(payload_bytes);
            let reference = offload_output_value(&*in_process_store, &context, &value, &config)
                .await
                .map_err(|_error| format!("in-process offload: {error}", error = "<redacted>"))?;
            if selected_lane("blob_hydration_in_process") {
                measurements.push(blob_hydration_measurement(
                    "blob_hydration_in_process",
                    "later hydration through production materialize_output_value with an in-process BlobStorePort",
                    &*in_process_store,
                    &reference,
                    payload_bytes,
                    &mut meter,
                )
                .await?);
            }
        }
    }

    for payload_bytes in BLOB_PAYLOADS {
        if !selected_payload(payload_bytes)
            || (!selected_lane("blob_offload_remote_tonic_http2")
                && !selected_lane("blob_hydration_remote_tonic_http2")
                && !selected_lane("blob_offload_remote_connect_http11")
                && !selected_lane("blob_hydration_remote_connect_http11"))
        {
            continue;
        }
        if selected_lane("blob_offload_remote_tonic_http2")
            || selected_lane("blob_hydration_remote_tonic_http2")
        {
            measurements.extend(
                measure_remote_blob_lanes(
                    &tonic,
                    payload_bytes,
                    "tonic_http2",
                    "HTTP/2",
                    "real loopback Tonic HTTP/2 port bridge blob transfer",
                    &mut meter,
                )
                .await?,
            );
        }
        if (selected_lane("blob_offload_remote_connect_http11")
            || selected_lane("blob_hydration_remote_connect_http11"))
            && let Some(connect) = connect.as_ref()
        {
            measurements.extend(
                measure_remote_blob_lanes(
                    connect,
                    payload_bytes,
                    "connect_http11",
                    "HTTP/1.1",
                    "real loopback Connect HTTP/1.1 port bridge blob transfer",
                    &mut meter,
                )
                .await?,
            );
        }
    }

    for workload in ["continuously_available", "empty_polling", "slow_processing"] {
        for receive_limit in [1usize, 4, 8, 32] {
            if selected_lane("queue_receive_batch") {
                measurements.push(measure_queue_lane(receive_limit, workload, &mut meter).await?);
            }
        }
    }

    let result = json!({
        "schemaVersion": SCHEMA_VERSION,
        "benchmark": BENCHMARK_NAME,
        "workloadRevision": WORKLOAD_REVISION,
        "provider": "deterministic-fixture-port-bridge-provider",
        "featureSet": var("FLEKTOR_BENCH_FEATURES").unwrap_or_else(|_| "unknown".into()),
        "profile": profile_name(),
        "rustc": command_output("rustc", &["--version"]),
        "targetTriple": target_triple(),
        "git": git_metadata(),
        "platform": {
            "os": OS,
            "arch": ARCH,
        },
        "offloadDefaults": {
            "thresholdBytes": OFFLOAD_THRESHOLD_BYTES,
            "maxBytes": OFFLOAD_MAX_BYTES,
            "enabled": false,
        },
        "workerDefaults": {
            "admittedReceiveBatchSize": 1,
        },
        "measurements": measurements
    });
    if let Some(parent) = Path::new(&output).parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent).map_err(|_error| {
            format!("benchmark output directory: {error}", error = "<redacted>")
        })?;
    }
    fs::write(
        &output,
        serde_json::to_vec_pretty(&result)
            .map_err(|_error| format!("benchmark JSON: {error}", error = "<redacted>"))?,
    )
    .map_err(|_error| format!("benchmark results write: {error}", error = "<redacted>"))?;
    println!(
        "wrote {output} with {} measurements",
        result["measurements"].as_array().map(Vec::len).unwrap_or(0)
    );
    Ok(())
}

#[cfg(test)]
#[path = "ipc_benchmark_tests.rs"]
mod tests;
