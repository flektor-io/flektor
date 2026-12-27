//! Replays equivalent blob downloads through the Connect and JSON PortBridge clients and pins the
//! baseline of each one: call order, completion calls and error classification.

use crate::contracts::port_bridge::PortBridgeTransport;
use crate::contracts::ports::{BLOB_SCHEMA_VERSION, BlobRef, BlobTransferConfig};
use crate::domain::context::NodeContext;
use crate::domain::error::{CoreError, ErrorCode, ErrorPhase, FlektorError};
use crate::transport_impl::engine_service::port_bridge::{
    ConnectPortBridgeClient, JsonPortBridgeClient, pb,
};
use axum::Router;
use axum::body::Bytes;
use axum::http::{StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use prost::Message;
use serde_json::{Value, json};
use std::future::pending;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio::time::timeout;

const CHUNK: usize = 64 * 1024;
const BEGIN: &str = "BeginBlobTransfer";
const DOWNLOAD: &str = "DownloadBlobChunk";
const COMPLETE: &str = "CompleteBlobTransfer";
const REMOTE_DETAIL: &str = "remote-detail-7f3a";

#[derive(Clone, Copy, Debug, PartialEq)]
enum Codec {
    Connect,
    Json,
}

const CODECS: [Codec; 2] = [Codec::Connect, Codec::Json];

#[derive(Clone, Copy, PartialEq)]
enum Fault {
    None,
    RejectedSession,
    ResumedSession,
    ChunkHash,
    TransferId,
    Sequence,
    Offset,
    RejectedCompletion,
    Stall,
}

struct Remote {
    codec: Codec,
    chunks: Vec<Vec<u8>>,
    fault: Fault,
    transfer_id: Mutex<String>,
    calls: Mutex<Vec<String>>,
}

impl Remote {
    async fn answer(&self, method: &str, body: &[u8]) -> Response {
        self.calls
            .lock()
            .expect("calls lock")
            .push(method.to_owned());
        match method {
            BEGIN => self.session(body),
            DOWNLOAD => {
                if self.fault == Fault::Stall {
                    pending::<()>().await;
                }
                self.chunk(body)
            }
            COMPLETE => self.completion(),
            _ => StatusCode::NOT_FOUND.into_response(),
        }
    }

    fn session(&self, body: &[u8]) -> Response {
        let accepted = self.fault != Fault::RejectedSession;
        let received = if self.fault == Fault::ResumedSession {
            1
        } else {
            0
        };
        let message = if accepted { "" } else { REMOTE_DETAIL };
        match self.codec {
            Codec::Connect => {
                let start = pb::BlobTransferStart::decode(body).expect("start");
                *self.transfer_id.lock().expect("id lock") = start.transfer_id.clone();
                protobuf(&pb::BlobTransferSession {
                    transfer_id: start.transfer_id,
                    accepted,
                    message: message.into(),
                    received_bytes: received,
                    ..Default::default()
                })
            }
            Codec::Json => {
                let start: Value = serde_json::from_slice(body).expect("start");
                let id = start["transferId"].as_str().expect("transfer id");
                *self.transfer_id.lock().expect("id lock") = id.to_owned();
                axum::Json(json!({
                    "transferId": id,
                    "accepted": accepted,
                    "message": message,
                    "nextSequence": 0,
                    "receivedBytes": received,
                }))
                .into_response()
            }
        }
    }

    fn chunk(&self, body: &[u8]) -> Response {
        let sequence = match self.codec {
            Codec::Connect => {
                pb::BlobTransferChunkRequest::decode(body)
                    .expect("chunk request")
                    .sequence
            }
            Codec::Json => {
                serde_json::from_slice::<Value>(body).expect("chunk request")["sequence"]
                    .as_u64()
                    .expect("sequence")
            }
        };
        let index = sequence as usize;
        // A remote that ran out of data answers with an empty chunk.
        let payload = self.chunks.get(index).cloned().unwrap_or_default();
        let hash = if self.fault == Fault::ChunkHash {
            BlobRef::content_hash(b"something else")
        } else {
            BlobRef::content_hash(&payload)
        };
        match self.codec {
            Codec::Connect => {
                let mut transfer_id = self.transfer_id.lock().expect("id lock").clone();
                if self.fault == Fault::TransferId {
                    transfer_id.push('x');
                }
                let offset: usize = self.chunks.iter().take(index).map(Vec::len).sum();
                protobuf(&pb::BlobTransferChunk {
                    transfer_id,
                    sequence: sequence + u64::from(self.fault == Fault::Sequence),
                    offset: offset as u64 + u64::from(self.fault == Fault::Offset),
                    payload,
                    chunk_hash: hash,
                })
            }
            // The JSON chunk reply has no transfer id, sequence or offset field.
            Codec::Json => ([("x-flektor-chunk-hash", hash)], payload).into_response(),
        }
    }

    fn completion(&self) -> Response {
        let accepted = self.fault != Fault::RejectedCompletion;
        let transfer_id = self.transfer_id.lock().expect("id lock").clone();
        match self.codec {
            Codec::Connect => protobuf(&pb::BlobTransferResult {
                transfer_id,
                accepted,
                ..Default::default()
            }),
            Codec::Json => axum::Json(json!({
                "accepted": accepted,
                "hash": "",
                "size": 0,
                "location": "",
                "contentType": "",
                "schemaVersion": 1,
            }))
            .into_response(),
        }
    }
}

fn protobuf(message: &impl Message) -> Response {
    (
        [("content-type", "application/proto")],
        message.encode_to_vec(),
    )
        .into_response()
}

async fn serve(remote: Arc<Remote>) -> (String, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let endpoint = format!("http://{}", listener.local_addr().expect("address"));
    let app = Router::new().fallback(move |uri: Uri, body: Bytes| {
        let remote = Arc::clone(&remote);
        async move {
            let method = uri.path().rsplit('/').next().unwrap_or_default().to_owned();
            remote.answer(&method, &body).await
        }
    });
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve");
    });
    (endpoint, server)
}

fn client(codec: Codec, endpoint: &str) -> Box<dyn PortBridgeTransport> {
    let config = BlobTransferConfig {
        chunk_bytes: CHUNK,
        ..BlobTransferConfig::default()
    };
    match codec {
        Codec::Connect => Box::new(
            ConnectPortBridgeClient::connect(endpoint)
                .expect("client")
                .with_blob_transfer_config(config)
                .expect("config"),
        ),
        Codec::Json => Box::new(
            JsonPortBridgeClient::connect(endpoint)
                .expect("client")
                .with_blob_transfer_config(config)
                .expect("config"),
        ),
    }
}

fn reference(bytes: &[u8]) -> BlobRef {
    BlobRef {
        hash: BlobRef::content_hash(bytes),
        size: bytes.len() as u64,
        location: "test://blob".into(),
        content_type: "application/octet-stream".into(),
        schema_version: BLOB_SCHEMA_VERSION,
    }
}

struct Replay {
    result: Result<Vec<u8>, CoreError>,
    calls: Vec<String>,
}

async fn replay(codec: Codec, chunks: &[Vec<u8>], expected: &BlobRef, fault: Fault) -> Replay {
    let remote = Arc::new(Remote {
        codec,
        chunks: chunks.to_vec(),
        fault,
        transfer_id: Mutex::default(),
        calls: Mutex::default(),
    });
    let (endpoint, server) = serve(Arc::clone(&remote)).await;
    let result = client(codec, &endpoint)
        .get_blob(&NodeContext::new(), expected)
        .await;
    server.abort();
    let calls = remote.calls.lock().expect("calls lock").clone();
    Replay { result, calls }
}

/// Both clients report every transfer failure with the same stable classification and redact the
/// error's own display.
fn assert_stable_failure(replay: &Replay) {
    let error = replay.result.as_ref().expect_err("download must fail");
    let envelope = FlektorError::from_core(error, ErrorPhase::NodeRun);
    assert_eq!(envelope.code, ErrorCode::StoreFailed);
    assert_eq!(error.to_string(), "store error: <redacted>");
}

fn reason(replay: &Replay) -> &str {
    match &replay.result {
        Err(CoreError::Store { reason }) => reason,
        other => panic!("expected a store error, got {other:?}"),
    }
}

/// The check that rejected the transfer, as each client words it.
fn final_check(codec: Codec) -> &'static str {
    match codec {
        Codec::Connect => "port bridge protocol error: <redacted>",
        Codec::Json => "JSON blob download final integrity check failed",
    }
}

fn chunk_check(codec: Codec) -> &'static str {
    match codec {
        Codec::Connect => "port bridge protocol error: <redacted>",
        Codec::Json => "JSON blob download chunk integrity check failed",
    }
}

#[tokio::test]
async fn empty_object_completes_without_requesting_a_chunk() {
    for codec in CODECS {
        let outcome = replay(codec, &[], &reference(b""), Fault::None).await;

        assert_eq!(outcome.result.expect("empty blob"), b"", "{codec:?}");
        assert_eq!(outcome.calls, [BEGIN, COMPLETE], "{codec:?}");
    }
}

#[tokio::test]
async fn multi_chunk_object_requests_chunks_in_order_and_completes_once() {
    let chunks = [vec![1; CHUNK], vec![2; CHUNK], vec![3; 17]];
    let bytes = chunks.concat();
    for codec in CODECS {
        let outcome = replay(codec, &chunks, &reference(&bytes), Fault::None).await;

        assert_eq!(outcome.result.expect("blob"), bytes, "{codec:?}");
        assert_eq!(
            outcome.calls,
            [BEGIN, DOWNLOAD, DOWNLOAD, DOWNLOAD, COMPLETE],
            "{codec:?}"
        );
    }
}

#[tokio::test]
async fn short_object_stops_at_the_empty_chunk() {
    let chunks = [b"abc".to_vec()];
    for codec in CODECS {
        let outcome = replay(codec, &chunks, &reference(b"abcd"), Fault::None).await;

        assert_stable_failure(&outcome);
        assert_eq!(reason(&outcome), chunk_check(codec), "{codec:?}");
        assert_eq!(outcome.calls, [BEGIN, DOWNLOAD, DOWNLOAD], "{codec:?}");
    }
}

/// Connect rejects an oversized chunk on arrival; JSON only notices at the final check. Both do the
/// same remote calls here because the oversized chunk is also the last one.
#[tokio::test]
async fn oversized_object_fails_before_completion() {
    let chunks = [b"abcd".to_vec()];
    for codec in CODECS {
        let outcome = replay(codec, &chunks, &reference(b"abc"), Fault::None).await;

        assert_stable_failure(&outcome);
        assert_eq!(reason(&outcome), final_check(codec), "{codec:?}");
        assert_eq!(outcome.calls, [BEGIN, DOWNLOAD], "{codec:?}");
    }
}

#[tokio::test]
async fn valid_chunk_hashes_with_a_wrong_final_hash_never_complete() {
    let chunks = [vec![1; CHUNK], vec![2; 5]];
    let mut expected = reference(&chunks.concat());
    expected.hash = BlobRef::content_hash(b"another object");
    for codec in CODECS {
        let outcome = replay(codec, &chunks, &expected, Fault::None).await;

        assert_stable_failure(&outcome);
        assert_eq!(reason(&outcome), final_check(codec), "{codec:?}");
        assert_eq!(outcome.calls, [BEGIN, DOWNLOAD, DOWNLOAD], "{codec:?}");
    }
}

#[tokio::test]
async fn wrong_chunk_hash_never_completes() {
    let chunks = [b"abc".to_vec()];
    for codec in CODECS {
        let outcome = replay(codec, &chunks, &reference(b"abc"), Fault::ChunkHash).await;

        assert_stable_failure(&outcome);
        assert_eq!(reason(&outcome), chunk_check(codec), "{codec:?}");
        assert_eq!(outcome.calls, [BEGIN, DOWNLOAD], "{codec:?}");
    }
}

/// Baseline difference: the JSON client uses the remote session message as the error reason, which
/// reaches the error envelope. Connect discards it.
#[tokio::test]
async fn rejected_session_stops_after_begin() {
    for codec in CODECS {
        let outcome = replay(codec, &[], &reference(b"abc"), Fault::RejectedSession).await;

        assert_stable_failure(&outcome);
        let error = outcome.result.as_ref().expect_err("rejected");
        let envelope = FlektorError::from_core(error, ErrorPhase::NodeRun);
        assert_eq!(
            envelope.message.contains(REMOTE_DETAIL),
            codec == Codec::Json,
            "{codec:?}"
        );
        assert_eq!(outcome.calls, [BEGIN], "{codec:?}");
    }
}

/// Baseline difference: Connect refuses a resume point it did not ask for before moving any data.
/// JSON never compares it, so it accepts the object when the bytes still arrive whole and otherwise
/// stops early and fails at the final check.
#[tokio::test]
async fn unrequested_resume_point_is_only_rejected_up_front_by_connect() {
    let whole = [b"abc".to_vec()];
    let split = [vec![1; CHUNK], vec![2; 1]];

    let connect = replay(
        Codec::Connect,
        &whole,
        &reference(b"abc"),
        Fault::ResumedSession,
    )
    .await;
    let json_whole = replay(
        Codec::Json,
        &whole,
        &reference(b"abc"),
        Fault::ResumedSession,
    )
    .await;
    let json_split = replay(
        Codec::Json,
        &split,
        &reference(&split.concat()),
        Fault::ResumedSession,
    )
    .await;

    assert_stable_failure(&connect);
    assert_eq!(connect.calls, [BEGIN]);
    assert_eq!(json_whole.result.expect("JSON returns the bytes"), b"abc");
    assert_eq!(json_whole.calls, [BEGIN, DOWNLOAD, COMPLETE]);
    assert_stable_failure(&json_split);
    assert_eq!(reason(&json_split), final_check(Codec::Json));
    assert_eq!(json_split.calls, [BEGIN, DOWNLOAD]);
}

/// These fields exist only on the protobuf chunk, so there is no JSON equivalent to replay.
#[tokio::test]
async fn connect_only_chunk_fields_are_checked_on_arrival() {
    let chunks = [b"abc".to_vec()];
    for fault in [Fault::TransferId, Fault::Sequence, Fault::Offset] {
        let outcome = replay(Codec::Connect, &chunks, &reference(b"abc"), fault).await;

        assert_stable_failure(&outcome);
        assert_eq!(outcome.calls, [BEGIN, DOWNLOAD]);
    }
}

/// Baseline difference: the JSON client ignores `accepted` in the download completion reply.
#[tokio::test]
async fn rejected_completion_fails_only_on_connect() {
    let chunks = [b"abc".to_vec()];
    let expected = reference(b"abc");

    let connect = replay(
        Codec::Connect,
        &chunks,
        &expected,
        Fault::RejectedCompletion,
    )
    .await;
    let json = replay(Codec::Json, &chunks, &expected, Fault::RejectedCompletion).await;

    assert_stable_failure(&connect);
    assert_eq!(connect.calls, [BEGIN, DOWNLOAD, COMPLETE]);
    assert_eq!(json.result.expect("JSON returns the bytes"), b"abc");
    assert_eq!(json.calls, [BEGIN, DOWNLOAD, COMPLETE]);
}

/// Baseline difference: only Connect turns the context deadline into a request timeout. The JSON
/// client is still waiting long after the deadline passed.
#[tokio::test]
async fn deadline_bounds_a_stalled_chunk_only_on_connect() {
    for codec in CODECS {
        let remote = Arc::new(Remote {
            codec,
            chunks: vec![b"abc".to_vec()],
            fault: Fault::Stall,
            transfer_id: Mutex::default(),
            calls: Mutex::default(),
        });
        let (endpoint, server) = serve(Arc::clone(&remote)).await;
        let mut context = NodeContext::new();
        context.execution.deadline_at = Some(context.clock.now() + Duration::from_millis(500));

        let waited = timeout(
            Duration::from_secs(3),
            client(codec, &endpoint).get_blob(&context, &reference(b"abc")),
        )
        .await;

        server.abort();
        let calls = remote.calls.lock().expect("calls lock").clone();
        assert_eq!(calls, [BEGIN, DOWNLOAD], "{codec:?}");
        match codec {
            Codec::Connect => {
                let result = waited.expect("Connect returns at the deadline");
                assert_stable_failure(&Replay { result, calls });
            }
            Codec::Json => assert!(waited.is_err(), "JSON has no client-side deadline"),
        }
    }
}
