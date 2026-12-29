//! Durable stream control exercised through real engine jobs, scripted providers, and a test clock.

use crate::application::operators::BuiltinOperators;
use crate::contracts::ports::{
    ARTIFACT_SCHEMA_VERSION, ARTIFACT_STREAM_PROVIDER_ID, ArtifactManifest, ArtifactOwner,
    ArtifactPart, ArtifactPartitions, ArtifactProducer, ArtifactRef, ArtifactRetention,
    ArtifactScope, ArtifactStorePort, ArtifactStream, ArtifactWriteHandle, ArtifactWriteMetadata,
    JobConsumer, RuntimePorts, StreamAckRequest, StreamDestinationCapabilities,
    StreamDestinationPort, StreamFinalReceipt, StreamFinishRequest, StreamMode,
    StreamPartitionAction, StreamPartitionControlRequest, StreamPauseRequest, StreamProviderError,
    StreamProviderErrorClass, StreamReadRequest, StreamReadResult, StreamReceipt,
    StreamSourceCapabilities, StreamSourceCapabilitiesRequest, StreamSourcePort, StreamWindow,
    StreamWriteRequest,
};
use crate::domain::context::{Clock, ExecutionRef, NodeContext};
use crate::domain::error::CoreError;
use crate::domain::node::{NodeDefinition, Operation};
use crate::domain::state::{StreamRunPhase, StreamRunState, StreamWindowStatus};
use crate::domain::utils::{JsonMap, Version};
use crate::domain::workflow::{Workflow, WorkflowDocument};
use crate::engine::{Engine, ExecutionView, NodeStatus, Options, StartOptions, WorkflowStatus};
use crate::local::volatile::{
    VolatileClock, VolatileExecutionStore, VolatileJobQueue, VolatileScheduler,
};
use async_trait::async_trait;
use futures::stream::empty as StreamEmpty;
use serde_json::{Value, json};
use std::collections::VecDeque;
use std::future::pending as FuturePending;
use std::sync::{Arc, Mutex};
use std::time::Duration;

const MAX_JOBS: usize = 400;

type Scripted<T> = Result<T, StreamProviderError>;

fn transient(code: &str) -> StreamProviderError {
    StreamProviderError {
        schema_version: 1,
        code: code.into(),
        class: StreamProviderErrorClass::Transient,
        retry_after_ms: None,
    }
}

fn permanent(code: &str) -> StreamProviderError {
    StreamProviderError {
        class: StreamProviderErrorClass::Permanent,
        ..transient(code)
    }
}

fn window(partition_id: &str, sequence: u64) -> StreamWindow {
    StreamWindow {
        schema_version: 1,
        delivery_id: format!("{partition_id}-{sequence}"),
        partition_id: partition_id.into(),
        sequence,
        cursor_before: format!("{partition_id}@{}", sequence.saturating_sub(1)),
        cursor_after: format!("{partition_id}@{sequence}"),
        payload_reference: format!("payload-{partition_id}-{sequence}"),
        byte_count: 10,
        record_count: Some(2),
    }
}

fn read(partition_id: &str, sequence: u64) -> Scripted<StreamReadResult> {
    Ok(StreamReadResult::Window {
        window: window(partition_id, sequence),
        source_cursor_after: format!("read:{partition_id}:{sequence}"),
    })
}

struct ScriptedSource {
    reads: Mutex<VecDeque<Scripted<StreamReadResult>>>,
    after_script: StreamReadResult,
    supports_pause: bool,
    stalls: bool,
    acknowledge_error: Option<StreamProviderError>,
    read_cursors: Mutex<Vec<Option<String>>>,
    acknowledged: Mutex<Vec<(String, u64)>>,
    pauses: Mutex<Vec<bool>>,
    partition_actions: Mutex<Vec<(String, StreamPartitionAction)>>,
}

impl ScriptedSource {
    fn new(reads: impl IntoIterator<Item = Scripted<StreamReadResult>>) -> Self {
        Self {
            reads: Mutex::new(reads.into_iter().collect()),
            after_script: StreamReadResult::EndOfStream,
            supports_pause: true,
            stalls: false,
            acknowledge_error: None,
            read_cursors: Mutex::default(),
            acknowledged: Mutex::default(),
            pauses: Mutex::default(),
            partition_actions: Mutex::default(),
        }
    }
}

#[async_trait]
impl StreamSourcePort for ScriptedSource {
    async fn preflight(
        &self,
        _context: &NodeContext,
        request: StreamSourceCapabilitiesRequest,
    ) -> Scripted<StreamSourceCapabilities> {
        request.validate().map_err(|_| permanent("BAD_REQUEST"))?;
        Ok(StreamSourceCapabilities {
            schema_version: 1,
            durable: true,
            replayable: true,
            supports_finite: true,
            supports_continuous: true,
            supports_pause: self.supports_pause,
            supports_ack: true,
            max_window_bytes: 1_024,
            max_records_per_window: 100,
        })
    }

    async fn read_window(
        &self,
        _context: &NodeContext,
        request: StreamReadRequest,
    ) -> Scripted<StreamReadResult> {
        self.read_cursors.lock().unwrap().push(request.cursor);
        if self.stalls {
            FuturePending::<()>().await;
        }
        let scripted = self.reads.lock().unwrap().pop_front();
        scripted.unwrap_or_else(|| Ok(self.after_script.clone()))
    }

    async fn acknowledge(&self, _context: &NodeContext, request: StreamAckRequest) -> Scripted<()> {
        if let Some(error) = &self.acknowledge_error {
            return Err(error.clone());
        }
        self.acknowledged
            .lock()
            .unwrap()
            .push((request.partition_id, request.through_sequence));
        Ok(())
    }

    async fn set_paused(
        &self,
        _context: &NodeContext,
        request: StreamPauseRequest,
    ) -> Scripted<()> {
        self.pauses.lock().unwrap().push(request.paused);
        Ok(())
    }

    async fn control_partition(
        &self,
        _context: &NodeContext,
        request: StreamPartitionControlRequest,
    ) -> Scripted<()> {
        self.partition_actions
            .lock()
            .unwrap()
            .push((request.partition_id, request.action));
        Ok(())
    }
}

#[derive(Default)]
struct ScriptedDestination {
    commit_errors: Mutex<VecDeque<StreamProviderError>>,
    mismatched_receipt: bool,
    empty_final_receipt: bool,
    writes: Mutex<Vec<StreamWriteRequest>>,
    finishes: Mutex<Vec<StreamFinishRequest>>,
}

impl ScriptedDestination {
    fn failing(errors: impl IntoIterator<Item = StreamProviderError>) -> Self {
        Self {
            commit_errors: Mutex::new(errors.into_iter().collect()),
            ..Self::default()
        }
    }
}

#[async_trait]
impl StreamDestinationPort for ScriptedDestination {
    async fn preflight(
        &self,
        _context: &NodeContext,
        _request: StreamSourceCapabilitiesRequest,
    ) -> Scripted<StreamDestinationCapabilities> {
        Ok(StreamDestinationCapabilities {
            schema_version: 1,
            durable: true,
            idempotent_commit: true,
            supports_finite: true,
            supports_continuous: true,
            max_window_bytes: 1_024,
            max_records_per_window: 100,
        })
    }

    async fn commit_window(
        &self,
        context: &NodeContext,
        request: StreamWriteRequest,
    ) -> Scripted<StreamReceipt> {
        self.writes.lock().unwrap().push(request.clone());
        if let Some(error) = self.commit_errors.lock().unwrap().pop_front() {
            return Err(error);
        }
        let receipt_id = format!("receipt-{}", request.delivery_id);
        Ok(StreamReceipt {
            schema_version: 1,
            delivery_id: if self.mismatched_receipt {
                "another-delivery".into()
            } else {
                request.delivery_id
            },
            idempotency_key: request.idempotency_key,
            receipt_id,
            output_reference: Some(request.output_reference),
            committed_at: context.now(),
        })
    }

    async fn finish(
        &self,
        _context: &NodeContext,
        request: StreamFinishRequest,
    ) -> Scripted<StreamFinalReceipt> {
        let manifest_reference = request.manifest_reference.clone();
        self.finishes.lock().unwrap().push(request);
        Ok(StreamFinalReceipt {
            schema_version: 1,
            receipt_id: if self.empty_final_receipt {
                String::new()
            } else {
                "final".into()
            },
            manifest_reference,
        })
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ManifestFault {
    Part,
    Finish,
}

#[derive(Default)]
struct ManifestStore {
    fault: Option<ManifestFault>,
    open: Mutex<Option<ArtifactWriteMetadata>>,
    entries: Mutex<Vec<Value>>,
    cancelled: Mutex<usize>,
}

impl ManifestStore {
    fn template() -> ArtifactRef {
        ArtifactRef {
            schema_version: ARTIFACT_SCHEMA_VERSION,
            artifact_id: "art_destination".into(),
            scope: ArtifactScope::new("tenant", "streams").expect("scope"),
            digest: ArtifactScope::content_hash(b"destination"),
            byte_size: 1,
            content_type: "application/vnd.flektor.snapshot+json".into(),
            format: "snapshot_json".into(),
            schema_fingerprint: ArtifactScope::content_hash(b"schema"),
            partitions: ArtifactPartitions {
                count: 1,
                manifest_digest: ArtifactScope::content_hash(b"destination"),
            },
            producer: ArtifactProducer {
                workflow_id: "workflow".into(),
                version: "1.0.0".into(),
                execution_id: "execution".into(),
                node_id: "destination".into(),
                attempt: 1,
            },
            retention: ArtifactRetention {
                class: "test".into(),
                expires_at: None,
            },
        }
    }

    fn unavailable() -> CoreError {
        CoreError::Message {
            message: "artifact store unavailable".into(),
        }
    }
}

#[async_trait]
impl ArtifactStorePort for ManifestStore {
    async fn begin_write(
        &self,
        _context: &NodeContext,
        metadata: ArtifactWriteMetadata,
    ) -> Result<ArtifactWriteHandle, CoreError> {
        metadata.validate()?;
        let handle = ArtifactWriteHandle {
            handle_id: metadata.idempotency_key.clone(),
            scope: metadata.scope.clone(),
        };
        *self.open.lock().unwrap() = Some(metadata);
        Ok(handle)
    }

    async fn write_part(
        &self,
        _context: &NodeContext,
        _handle: &ArtifactWriteHandle,
        bytes: Vec<u8>,
    ) -> Result<ArtifactPart, CoreError> {
        if self.fault == Some(ManifestFault::Part) {
            return Err(Self::unavailable());
        }
        let part = ArtifactPart {
            digest: ArtifactScope::content_hash(&bytes),
            byte_size: bytes.len() as u64,
            ordinal: 0,
        };
        self.entries
            .lock()
            .unwrap()
            .push(serde_json::from_slice(&bytes).expect("manifest entry"));
        Ok(part)
    }

    async fn finish_write(
        &self,
        _context: &NodeContext,
        _handle: &ArtifactWriteHandle,
        manifest: ArtifactManifest,
    ) -> Result<ArtifactRef, CoreError> {
        if self.fault == Some(ManifestFault::Finish) {
            return Err(Self::unavailable());
        }
        manifest.validate()?;
        let metadata = self.open.lock().unwrap().take().expect("open write");
        Ok(ArtifactRef {
            artifact_id: format!("art_entry_{}", self.entries.lock().unwrap().len()),
            digest: manifest.digest()?,
            producer: metadata.producer,
            ..Self::template()
        })
    }

    async fn cancel_write(
        &self,
        _context: &NodeContext,
        _handle: &ArtifactWriteHandle,
    ) -> Result<(), CoreError> {
        *self.cancelled.lock().unwrap() += 1;
        Ok(())
    }

    async fn open_read(
        &self,
        _context: &NodeContext,
        _reference: &ArtifactRef,
    ) -> Result<ArtifactStream, CoreError> {
        Ok(Box::pin(StreamEmpty()))
    }

    async fn describe(
        &self,
        _context: &NodeContext,
        reference: &ArtifactRef,
    ) -> Result<ArtifactRef, CoreError> {
        Ok(reference.clone())
    }

    async fn pin(
        &self,
        _context: &NodeContext,
        _reference: &ArtifactRef,
        _owner: ArtifactOwner,
    ) -> Result<(), CoreError> {
        Ok(())
    }

    async fn release(
        &self,
        _context: &NodeContext,
        _reference: &ArtifactRef,
        _owner: ArtifactOwner,
    ) -> Result<(), CoreError> {
        Ok(())
    }

    async fn collect_garbage(
        &self,
        _context: &NodeContext,
        _now: &str,
    ) -> Result<usize, CoreError> {
        Ok(0)
    }
}

fn endpoint(provider: &str) -> Value {
    json!({"schemaVersion": 1, "provider": provider, "configuration": {}})
}

fn stream_input(mode: StreamMode, limits: &Value) -> Value {
    let mut complete = json!({
        "schemaVersion": 1,
        "maxWindowBytes": 1_024,
        "maxInFlightBytes": 8_192,
        "maxInFlightWindows": 4,
        "maxConcurrency": 2,
        "maxRetries": 2,
    });
    let overrides = limits.as_object().expect("limit overrides").clone();
    complete
        .as_object_mut()
        .expect("limit object")
        .extend(overrides);
    json!({
        "mode": mode,
        "source": endpoint("scripted-source"),
        "destination": endpoint("scripted-destination"),
        "limits": complete,
    })
}

struct StreamHarness {
    engine: Engine,
    queue: Arc<VolatileJobQueue>,
    clock: Arc<VolatileClock>,
    source: Arc<ScriptedSource>,
    destination: Arc<ScriptedDestination>,
    context: NodeContext,
    execution: ExecutionRef,
}

impl StreamHarness {
    async fn start(input: Value, source: ScriptedSource, destination: ScriptedDestination) -> Self {
        Self::start_with(input, source, destination, |_| {}).await
    }

    async fn start_with(
        input: Value,
        source: ScriptedSource,
        destination: ScriptedDestination,
        configure: impl FnOnce(&mut RuntimePorts),
    ) -> Self {
        let queue = VolatileJobQueue::new_with_manual_time(64);
        let clock = Arc::new(VolatileClock::default());
        let source = Arc::new(source);
        let destination = Arc::new(destination);
        let mut ports = RuntimePorts {
            scheduler: Some(VolatileScheduler::new(queue.clone(), Some(clock.clone()))),
            stream_source: Some(source.clone()),
            stream_destination: Some(destination.clone()),
            ..RuntimePorts::default()
        };
        configure(&mut ports);
        let engine = Engine::new(Options {
            store: VolatileExecutionStore::new(Some(queue.clone())),
            queue: queue.clone(),
            registry: Arc::new(BuiltinOperators::with_builtins().expect("registry")),
            cache: None,
            clock: Some(clock.clone()),
            id_gen: None,
            ports,
            claim_lease: Duration::from_secs(30),
            owner_id: "stream-run-tests".into(),
            planner: Default::default(),
        })
        .expect("engine");
        let mut context = NodeContext::new();
        context.clock = clock.clone();
        let document = WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                id: "stream-run".into(),
                entry: vec!["stream".into()],
                ..Workflow::default()
            },
            vec![NodeDefinition {
                id: "stream".into(),
                operation: Operation::Stream,
                input: input.as_object().expect("stream input").clone(),
                ..NodeDefinition::default()
            }],
        );
        let started = engine
            .start_view_with_options(
                &context,
                document,
                JsonMap::new(),
                JsonMap::new(),
                StartOptions::default(),
            )
            .await
            .expect("start stream execution");
        Self {
            engine,
            queue,
            clock,
            source,
            destination,
            context,
            execution: started.execution,
        }
    }

    /// Runs one job, moving the clock to the next wake when nothing is due.
    async fn step(&self) -> Result<bool, CoreError> {
        let mut deliveries = self.queue.receive_batch(&self.context, 1).await?;
        if deliveries.is_empty()
            && let Some(due_at) = self.queue.next_due_at()
        {
            self.clock.advance_to(due_at);
            deliveries = self.queue.receive_batch(&self.context, 1).await?;
        }
        let Some(delivery) = deliveries.pop() else {
            return Ok(false);
        };
        self.engine.handle_job(&self.context, delivery.job).await?;
        Ok(true)
    }

    async fn drain(&self) -> Result<(), CoreError> {
        for _ in 0..MAX_JOBS {
            if !self.step().await? {
                return Ok(());
            }
        }
        panic!("stream did not settle within {MAX_JOBS} jobs");
    }

    async fn run_until(&self, reached: impl Fn(&StreamRunState) -> bool) {
        for _ in 0..MAX_JOBS {
            let view = self.view().await;
            if view.control.stream_runs.values().any(&reached) {
                return;
            }
            assert!(self.step().await.expect("job"), "stream stopped early");
        }
        panic!("stream did not reach the expected state within {MAX_JOBS} jobs");
    }

    async fn view(&self) -> ExecutionView {
        self.engine
            .load(&self.context, &self.execution)
            .await
            .expect("load execution")
            .expect("execution exists")
    }

    async fn run_state(&self) -> StreamRunState {
        let view = self.view().await;
        view.control
            .stream_runs
            .values()
            .next()
            .cloned()
            .expect("stream run")
    }
}

#[tokio::test]
async fn a_finite_stream_commits_and_acknowledges_every_window_in_order() {
    // Arrange
    let harness = StreamHarness::start(
        stream_input(StreamMode::Finite, &json!({})),
        ScriptedSource::new([read("a", 1), read("b", 1), read("a", 2), read("a", 3)]),
        ScriptedDestination::default(),
    )
    .await;

    // Act
    harness.drain().await.expect("stream completes");

    // Assert
    let view = harness.view().await;
    let run = harness.run_state().await;
    let output = &view.nodes["stream"].output["completed"];
    assert_eq!(view.status, WorkflowStatus::Succeeded);
    assert_eq!(run.phase, StreamRunPhase::Completed);
    assert!(run.pending_windows.is_empty());
    assert_eq!(run.partitions["a"].acknowledged_sequence, Some(3));
    assert_eq!(run.partitions["b"].acknowledged_sequence, Some(1));
    assert_eq!(output["windowsCommitted"], 4);
    assert_eq!(output["windowsAcknowledged"], 4);
    assert_eq!(output["bytesProcessed"], 40);
    assert_eq!(output["receipt"]["receiptId"], "final");
    assert_eq!(harness.destination.writes.lock().unwrap().len(), 4);
    assert_eq!(harness.destination.finishes.lock().unwrap().len(), 1);
    let cursors = harness.source.read_cursors.lock().unwrap();
    assert_eq!(cursors.first(), Some(&None));
    assert_eq!(cursors.last(), Some(&Some("read:a:3".to_owned())));
}

#[tokio::test]
async fn a_stream_body_decides_the_reference_written_to_the_destination() {
    // Arrange
    let mut input = stream_input(StreamMode::Finite, &json!({}));
    input["body"] = json!([{
        "id": "transform",
        "operation": "mapping",
        "input": {"outputReference": "transformed", "byteCount": 7, "recordCount": 1}
    }]);
    let harness = StreamHarness::start(
        input,
        ScriptedSource::new([read("a", 1)]),
        ScriptedDestination::default(),
    )
    .await;

    // Act
    harness.drain().await.expect("stream completes");

    // Assert
    let writes = harness.destination.writes.lock().unwrap();
    assert_eq!(writes[0].output_reference, "transformed");
    assert_eq!(writes[0].byte_count, 7);
    assert_eq!(writes[0].record_count, Some(1));
}

#[tokio::test]
async fn invalid_stream_bodies_fail_their_partition_with_a_stable_code() {
    // Arrange
    let cases = [
        (
            json!({"id": "step", "operation": "mapping", "input": {"value": 1}}),
            "STREAM_OUTPUT_REFERENCE_REQUIRED",
        ),
        (
            json!({"id": "step", "operation": "mapping",
                "input": {"outputReference": "x".repeat(2_000)}}),
            "STREAM_RESULT_TOO_LARGE",
        ),
        (
            json!({"id": "step", "operation": "mapping",
                "input": {"outputReference": "out", "byteCount": 5_000}}),
            "INVALID_STREAM_OUTPUT",
        ),
        (
            json!({"id": "step", "operation": "assert", "input": {"condition": false}}),
            "STREAM_PROCESSING_FAILED",
        ),
    ];

    for (step, code) in cases {
        let mut input = stream_input(StreamMode::Finite, &json!({}));
        input["body"] = json!([step]);
        let harness = StreamHarness::start(
            input,
            ScriptedSource::new([read("a", 1)]),
            ScriptedDestination::default(),
        )
        .await;

        // Act
        harness.drain().await.expect("stream settles");

        // Assert
        let run = harness.run_state().await;
        assert_eq!(run.partitions["a"].error_code.as_deref(), Some(code));
        assert_eq!(run.error_code.as_deref(), Some("STREAM_PARTITION_FAILED"));
        assert_eq!(harness.view().await.status, WorkflowStatus::Failed);
    }
}

#[tokio::test]
async fn a_failed_partition_does_not_stop_the_others_but_fails_the_finite_stream() {
    // Arrange
    let harness = StreamHarness::start(
        stream_input(StreamMode::Finite, &json!({"maxConcurrency": 1})),
        ScriptedSource::new([read("a", 1), read("b", 1)]),
        ScriptedDestination::failing([permanent("REJECTED")]),
    )
    .await;

    // Act
    harness.drain().await.expect("stream settles");

    // Assert
    let view = harness.view().await;
    let run = harness.run_state().await;
    assert_eq!(view.nodes["stream"].status, NodeStatus::Failed);
    assert_eq!(run.phase, StreamRunPhase::Failed);
    assert_eq!(run.windows_failed, 1);
    assert_eq!(run.windows_acknowledged, 1);
    assert!(run.partitions["a"].paused);
    assert_eq!(run.partitions["a"].error_code.as_deref(), Some("REJECTED"));
    assert_eq!(run.partitions["b"].acknowledged_sequence, Some(1));
    assert_eq!(
        *harness.source.partition_actions.lock().unwrap(),
        [("a".to_owned(), StreamPartitionAction::Pause)]
    );
    assert!(harness.destination.finishes.lock().unwrap().is_empty());
}

#[tokio::test]
async fn transient_failures_retry_with_the_same_idempotency_key() {
    // Arrange
    let delayed = StreamProviderError {
        retry_after_ms: Some(2_500),
        ..transient("BUSY")
    };
    let harness = StreamHarness::start(
        stream_input(StreamMode::Finite, &json!({})),
        ScriptedSource::new([Err(transient("SOURCE_BUSY")), read("a", 1)]),
        ScriptedDestination::failing([transient("BUSY"), delayed]),
    )
    .await;
    let started_at = harness.clock.now();

    // Act
    harness.drain().await.expect("stream completes");

    // Assert
    let run = harness.run_state().await;
    let writes = harness.destination.writes.lock().unwrap();
    assert_eq!(run.phase, StreamRunPhase::Completed);
    assert_eq!(run.windows_retried, 2);
    assert_eq!(writes.len(), 3);
    assert!(
        writes
            .iter()
            .all(|write| write.idempotency_key == writes[0].idempotency_key)
    );
    assert_eq!(
        (harness.clock.now() - started_at).num_milliseconds(),
        100 + 100 + 2_500
    );
}

#[tokio::test]
async fn exhausted_retries_report_the_last_provider_code() {
    // Arrange
    let source_harness = StreamHarness::start(
        stream_input(StreamMode::Finite, &json!({"maxRetries": 1})),
        ScriptedSource::new([Err(transient("SOURCE_BUSY")), Err(transient("SOURCE_BUSY"))]),
        ScriptedDestination::default(),
    )
    .await;
    let destination_harness = StreamHarness::start(
        stream_input(StreamMode::Finite, &json!({"maxRetries": 1})),
        ScriptedSource::new([read("a", 1)]),
        ScriptedDestination::failing([transient("BUSY"), transient("BUSY")]),
    )
    .await;

    // Act
    source_harness.drain().await.expect("source settles");
    destination_harness
        .drain()
        .await
        .expect("destination settles");

    // Assert
    let source_run = source_harness.run_state().await;
    let destination_run = destination_harness.run_state().await;
    assert_eq!(source_run.error_code.as_deref(), Some("SOURCE_BUSY"));
    assert_eq!(
        destination_run.partitions["a"].error_code.as_deref(),
        Some("BUSY")
    );
    assert_eq!(destination_run.phase, StreamRunPhase::Failed);
}

#[tokio::test]
async fn permanent_or_invalid_source_results_fail_the_stream() {
    // Arrange
    let mut oversized = window("a", 1);
    oversized.byte_count = 1_025;
    let invalid = Ok(StreamReadResult::Window {
        window: oversized,
        source_cursor_after: "after".into(),
    });
    let cases = [
        (Err(permanent("SOURCE_GONE")), "SOURCE_GONE"),
        (invalid, "INVALID_SOURCE_RESULT"),
    ];

    for (result, code) in cases {
        let harness = StreamHarness::start(
            stream_input(StreamMode::Finite, &json!({})),
            ScriptedSource::new([result]),
            ScriptedDestination::default(),
        )
        .await;

        // Act
        harness.drain().await.expect("stream settles");

        // Assert
        let run = harness.run_state().await;
        assert_eq!(run.error_code.as_deref(), Some(code));
        assert_eq!(harness.view().await.status, WorkflowStatus::Failed);
    }
}

#[tokio::test]
async fn invalid_receipts_are_never_recorded_as_committed() {
    // Arrange
    let window_harness = StreamHarness::start(
        stream_input(StreamMode::Finite, &json!({})),
        ScriptedSource::new([read("a", 1)]),
        ScriptedDestination {
            mismatched_receipt: true,
            ..ScriptedDestination::default()
        },
    )
    .await;
    let final_harness = StreamHarness::start(
        stream_input(StreamMode::Finite, &json!({})),
        ScriptedSource::new([read("a", 1)]),
        ScriptedDestination {
            empty_final_receipt: true,
            ..ScriptedDestination::default()
        },
    )
    .await;

    // Act
    window_harness.drain().await.expect("window settles");
    final_harness.drain().await.expect("finish settles");

    // Assert
    let window_run = window_harness.run_state().await;
    let final_run = final_harness.run_state().await;
    assert_eq!(window_run.windows_committed, 0);
    assert_eq!(
        window_run.partitions["a"].error_code.as_deref(),
        Some("INVALID_DESTINATION_RECEIPT")
    );
    assert_eq!(
        final_run.error_code.as_deref(),
        Some("INVALID_FINAL_RECEIPT")
    );
}

#[tokio::test]
async fn rate_limits_spread_reads_and_commits_over_time() {
    // Arrange
    let harness = StreamHarness::start(
        stream_input(
            StreamMode::Finite,
            &json!({"maxSourceRatePerSecond": 1, "maxDestinationRatePerSecond": 1}),
        ),
        ScriptedSource::new([read("a", 1), read("a", 2), read("a", 3)]),
        ScriptedDestination::default(),
    )
    .await;
    let started_at = harness.clock.now();

    // Act
    harness.drain().await.expect("stream completes");

    // Assert
    assert_eq!(harness.run_state().await.phase, StreamRunPhase::Completed);
    assert_eq!(harness.destination.writes.lock().unwrap().len(), 3);
    assert!((harness.clock.now() - started_at).num_milliseconds() >= 3_000);
}

#[tokio::test]
async fn a_continuous_stream_pauses_its_source_while_it_has_no_credits() {
    // Arrange
    let harness = StreamHarness::start(
        stream_input(
            StreamMode::Continuous,
            &json!({"maxInFlightWindows": 1, "maxConcurrency": 1}),
        ),
        ScriptedSource {
            after_script: StreamReadResult::Idle {
                retry_after_ms: 500,
            },
            ..ScriptedSource::new([
                read("a", 1),
                Ok(StreamReadResult::EndOfStream),
                read("a", 2),
            ])
        },
        ScriptedDestination::failing([transient("BUSY")]),
    )
    .await;

    // Act
    harness.run_until(|run| run.windows_acknowledged == 2).await;

    // Assert
    let run = harness.run_state().await;
    assert_eq!(run.phase, StreamRunPhase::Active);
    assert!(!run.source_eof);
    assert_eq!(harness.view().await.status, WorkflowStatus::Running);
}

#[tokio::test]
async fn pausing_and_resuming_an_execution_keeps_every_window() {
    // Arrange
    let harness = StreamHarness::start(
        stream_input(StreamMode::Continuous, &json!({})),
        ScriptedSource {
            after_script: StreamReadResult::Idle {
                retry_after_ms: 500,
            },
            ..ScriptedSource::new([read("a", 1), read("a", 2)])
        },
        ScriptedDestination::default(),
    )
    .await;
    harness.run_until(|run| run.windows_read == 1).await;

    // Act
    harness
        .engine
        .pause(&harness.context, &harness.execution, "maintenance")
        .await
        .expect("pause execution");
    harness.drain().await.expect("stale jobs are ignored");
    let paused = harness.run_state().await;
    let writes_while_paused = harness.destination.writes.lock().unwrap().len();
    harness
        .engine
        .resume(&harness.context, &harness.execution)
        .await
        .expect("resume execution");
    harness.run_until(|run| run.windows_acknowledged == 2).await;

    // Assert
    assert!(paused.source_paused);
    assert_eq!(writes_while_paused, 0);
    assert_eq!(*harness.source.pauses.lock().unwrap(), [true, false]);
    assert_eq!(harness.destination.writes.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn cancelling_an_execution_stops_a_continuous_stream() {
    // Arrange
    let harness = StreamHarness::start(
        stream_input(StreamMode::Continuous, &json!({})),
        ScriptedSource {
            after_script: StreamReadResult::Idle {
                retry_after_ms: 500,
            },
            ..ScriptedSource::new([read("a", 1)])
        },
        ScriptedDestination::default(),
    )
    .await;
    harness.run_until(|run| run.windows_acknowledged == 1).await;

    // Act
    let cancelled = harness
        .engine
        .cancel(&harness.context, &harness.execution, "stop")
        .await
        .expect("cancel execution");
    harness.drain().await.expect("stale jobs are ignored");

    // Assert
    let run = harness.run_state().await;
    assert_eq!(cancelled.status, WorkflowStatus::Cancelled);
    assert_eq!(run.phase, StreamRunPhase::Cancelled);
    assert_eq!(*harness.source.pauses.lock().unwrap(), [true]);
}

#[tokio::test(start_paused = true)]
async fn a_stalled_source_times_out_and_exhausts_its_retries() {
    // Arrange
    let harness = StreamHarness::start(
        stream_input(
            StreamMode::Finite,
            &json!({"deadlineMs": 50, "maxRetries": 1}),
        ),
        ScriptedSource {
            stalls: true,
            ..ScriptedSource::new([])
        },
        ScriptedDestination::default(),
    )
    .await;

    // Act
    harness.drain().await.expect("stream settles");

    // Assert
    let run = harness.run_state().await;
    assert_eq!(run.error_code.as_deref(), Some("PROVIDER_TIMEOUT"));
    assert_eq!(harness.source.read_cursors.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn noncontiguous_windows_and_too_many_partitions_are_rejected() {
    // Arrange
    let gap = StreamHarness::start(
        stream_input(StreamMode::Finite, &json!({})),
        ScriptedSource::new([read("a", 1), read("a", 3)]),
        ScriptedDestination::default(),
    )
    .await;
    let partitions = StreamHarness::start(
        stream_input(
            StreamMode::Finite,
            &json!({"maxPartitions": 1, "maxInFlightWindows": 1, "maxConcurrency": 1}),
        ),
        ScriptedSource::new([read("a", 1), read("b", 1)]),
        ScriptedDestination::default(),
    )
    .await;

    // Act
    let gap_error = gap.drain().await.expect_err("gap is rejected");
    let partition_error = partitions
        .drain()
        .await
        .expect_err("second partition is rejected");

    // Assert
    assert!(format!("{gap_error:?}").contains("acknowledged checkpoint"));
    assert!(format!("{partition_error:?}").contains("partition count"));
}

#[tokio::test]
async fn a_failed_acknowledgement_keeps_the_committed_window_pending() {
    // Arrange
    let harness = StreamHarness::start(
        stream_input(StreamMode::Finite, &json!({})),
        ScriptedSource {
            acknowledge_error: Some(transient("ACK_LOST")),
            ..ScriptedSource::new([read("a", 1)])
        },
        ScriptedDestination::default(),
    )
    .await;

    // Act
    let error = harness.drain().await.expect_err("acknowledgement fails");

    // Assert
    let run = harness.run_state().await;
    assert!(format!("{error:?}").contains("ACK_LOST"));
    assert_eq!(
        run.pending_windows["a-1"].status,
        StreamWindowStatus::Committed
    );
    assert_eq!(run.windows_acknowledged, 0);
}

fn artifact_input() -> Value {
    let mut input = stream_input(StreamMode::Finite, &json!({}));
    input["destination"] = json!({
        "schemaVersion": 1,
        "provider": ARTIFACT_STREAM_PROVIDER_ID,
        "configuration": {"artifactRef": ManifestStore::template()},
    });
    input
}

#[tokio::test]
async fn an_artifact_destination_receives_a_linked_manifest_of_every_window() {
    // Arrange
    let store = Arc::new(ManifestStore::default());
    let harness = StreamHarness::start_with(
        artifact_input(),
        ScriptedSource::new([read("a", 1), read("a", 2)]),
        ScriptedDestination::default(),
        |ports| ports.artifact_store = Some(store.clone()),
    )
    .await;

    // Act
    harness.drain().await.expect("stream completes");

    // Assert
    let run = harness.run_state().await;
    let entries = store.entries.lock().unwrap();
    let finishes = harness.destination.finishes.lock().unwrap();
    assert_eq!(run.phase, StreamRunPhase::Completed);
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0]["previous"], Value::Null);
    assert!(entries[1]["previous"].is_string());
    assert_eq!(entries[1]["deliveryId"], "a-2");
    assert!(finishes[0].manifest_reference.is_some());
    assert_eq!(finishes[0].manifest_reference, run.manifest_reference);
}

#[tokio::test]
async fn a_failed_manifest_write_is_cancelled_and_not_acknowledged() {
    // Arrange
    for fault in [ManifestFault::Part, ManifestFault::Finish] {
        let store = Arc::new(ManifestStore {
            fault: Some(fault),
            ..ManifestStore::default()
        });
        let harness = StreamHarness::start_with(
            artifact_input(),
            ScriptedSource::new([read("a", 1)]),
            ScriptedDestination::default(),
            |ports| ports.artifact_store = Some(store.clone()),
        )
        .await;

        // Act
        let result = harness.drain().await;

        // Assert
        assert!(result.is_err());
        assert_eq!(*store.cancelled.lock().unwrap(), 1);
        assert!(harness.source.acknowledged.lock().unwrap().is_empty());
        assert!(harness.run_state().await.manifest_reference.is_none());
    }
}

#[tokio::test]
async fn missing_ports_and_incompatible_providers_never_start_a_stream() {
    // Arrange
    let without_store = StreamHarness::start(
        artifact_input(),
        ScriptedSource::new([]),
        ScriptedDestination::default(),
    )
    .await;
    let without_pause = StreamHarness::start(
        stream_input(StreamMode::Continuous, &json!({})),
        ScriptedSource {
            supports_pause: false,
            ..ScriptedSource::new([])
        },
        ScriptedDestination::default(),
    )
    .await;

    for harness in [without_store, without_pause] {
        // Act
        let _ = harness.drain().await;

        // Assert
        let view = harness.view().await;
        assert!(view.control.stream_runs.is_empty());
        assert!(harness.source.read_cursors.lock().unwrap().is_empty());
        assert_ne!(view.status, WorkflowStatus::Succeeded);
    }
}
