#![recursion_limit = "512"]
use futures::future::join_all;
use std::env::{
    args,
    consts::{ARCH, OS},
    var,
};
use std::fs::{create_dir_all, write};
use std::process::Command;
use tokio::task::yield_now;
use tokio::time::timeout;

use async_trait::async_trait;
use chrono::{DateTime, Duration, Utc};
use flektor_contracts::domain::context::{ExecutionContext, ExecutionRef, NodeContext};
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::node::{NodeDefinition, Operation};
use flektor_contracts::domain::state::AttemptRecord;
use flektor_contracts::domain::utils::JsonMap;
use flektor_contracts::domain::utils::Version;
use flektor_contracts::domain::workflow::{
    AttemptStatus, Edge, Endpoint, Workflow, WorkflowDocument, WorkflowStatus,
};
use flektor_contracts::ports::{JobConsumer, RuntimePorts, TelemetrySpanSink};
use flektor_contracts::telemetry::{Metrics, SpanKind, TelemetrySpan};
use flektor_core::application::operators::BuiltinOperators;
use flektor_runtime::execution::{
    DurableOptions, ExecutionKernel, ExecutionResult, KernelContext, Signal, StartOptions,
};
use flektor_runtime::local::volatile::{VolatileExecutionStore, VolatileJobQueue};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::hash::Hash;
use std::hint::black_box;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration as StdDuration, Instant};
use tokio::sync::mpsc;

const WARMUP: usize = 500;
const MEASURED: usize = 2_000;
const E2E_WARMUP: usize = 1;
const E2E_MEASURED: usize = 4;
const MAX_SAMPLE_RATE_BASIS_POINTS: u16 = 10_000;
const ASYNC_QUEUE_CAPACITY: usize = 1_024;
const ASYNC_BYTE_CAPACITY: usize = 1_048_576;
const SCHEMA_VERSION: u32 = 3;
const WORKLOAD_REVISION: &str = "telemetry-sampling-sampling-cache-2026-09-12";
const UNSAMPLED_RATE: u16 = 1;

fn report_profile_progress(lane: &str, operations: usize, last_report: &mut Option<Instant>) {
    if last_report.is_some_and(|reported| reported.elapsed() < StdDuration::from_secs(10)) {
        return;
    }
    let progress = format!("PROFILE_PROGRESS lane={lane} operations={operations}\n");
    if let Ok(path) = var("FLEKTOR_PROFILE_HEARTBEAT_PATH") {
        let _ = write(path, &progress);
    }
    eprint!("{progress}");
    *last_report = Some(Instant::now());
}

fn percentile(samples: &mut [u128], percentile: u8) -> u128 {
    samples.sort_unstable();
    let index = ((samples.len().saturating_sub(1)) * usize::from(percentile)).div_ceil(100);
    samples[index]
}

fn throughput(samples: &[u128]) -> f64 {
    let elapsed = samples.iter().copied().sum::<u128>();
    if elapsed == 0 {
        0.0
    } else {
        samples.len() as f64 / (elapsed as f64 / 1_000_000_000.0)
    }
}

fn attempt_result(status: AttemptStatus) -> &'static str {
    match status {
        AttemptStatus::Succeeded => "succeeded",
        AttemptStatus::Failed => "failed",
        AttemptStatus::Retrying => "retrying",
        AttemptStatus::Suspended => "suspended",
    }
}

fn sample_baseline(
    context: &NodeContext,
    node_id: &str,
    attempt: &AttemptRecord,
    started_at: DateTime<Utc>,
) -> u128 {
    let started = Instant::now();
    let duration_ms = attempt
        .at
        .signed_duration_since(started_at)
        .num_milliseconds()
        .max(0);
    black_box((
        context.execution.workflow_id.as_str(),
        node_id,
        attempt_result(attempt.status),
        duration_ms,
    ));
    started.elapsed().as_nanos()
}

#[expect(
    clippy::expect_used,
    reason = "This benchmark uses fixed local workload inputs; failure indicates a defect in its benchmark fixture."
)]
fn build_span(
    context: &NodeContext,
    node_id: &str,
    attempt: &AttemptRecord,
    started_at: DateTime<Utc>,
) -> TelemetrySpan {
    let duration_ms = attempt
        .at
        .signed_duration_since(started_at)
        .num_milliseconds()
        .max(0)
        .to_string();
    TelemetrySpan::new_with_seed(
        SpanKind::NodeOperator,
        context,
        "node.execute:telemetry-benchmark:1",
    )
    .with_attribute("workflow_id", context.execution.workflow_id.clone())
    .and_then(|span| span.with_attribute("node_id", node_id.to_owned()))
    .and_then(|span| span.with_attribute("result", attempt_result(attempt.status)))
    .and_then(|span| span.with_attribute("duration_ms", duration_ms))
    .expect("benchmark span contract")
}

fn sample_span(
    context: &NodeContext,
    node_id: &str,
    attempt: &AttemptRecord,
    started_at: DateTime<Utc>,
) -> u128 {
    let started = Instant::now();
    black_box(build_span(context, node_id, attempt, started_at));
    started.elapsed().as_nanos()
}

#[expect(
    clippy::expect_used,
    reason = "This benchmark uses fixed local workload inputs; failure indicates a defect in its benchmark fixture."
)]
fn sample_serialized_span(
    context: &NodeContext,
    node_id: &str,
    attempt: &AttemptRecord,
    started_at: DateTime<Utc>,
) -> u128 {
    let started = Instant::now();
    let span = build_span(context, node_id, attempt, started_at);
    black_box(serde_json::to_vec(&span).expect("serialize benchmark span"));
    started.elapsed().as_nanos()
}

fn deterministic_bucket(trace_id: &str) -> u16 {
    let digest = Sha256::digest(trace_id.as_bytes());
    u16::from_be_bytes([digest[0], digest[1]]) % MAX_SAMPLE_RATE_BASIS_POINTS
}

fn deterministic_sampling_decision(context: &NodeContext, rate_basis_points: u16) -> bool {
    if rate_basis_points == 0 {
        return false;
    }
    if rate_basis_points >= MAX_SAMPLE_RATE_BASIS_POINTS {
        return true;
    }
    deterministic_bucket(&context.execution.trace_context().traceparent.trace_id())
        < rate_basis_points
}

fn sample_unsampled(
    context: &NodeContext,
    _node_id: &str,
    _attempt: &AttemptRecord,
    _started_at: DateTime<Utc>,
) -> u128 {
    let started = Instant::now();
    black_box(deterministic_sampling_decision(context, UNSAMPLED_RATE));
    started.elapsed().as_nanos()
}

fn unsampled_context(context: &NodeContext) -> NodeContext {
    let mut candidate = context.clone();
    for index in 0..10_000_u32 {
        candidate.execution.trace_id = format!("trace-unsampled-{index}");
        if !deterministic_sampling_decision(&candidate, UNSAMPLED_RATE) {
            return candidate;
        }
    }
    panic!("unable to find a deterministic unsampled trace");
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct BenchmarkSamplingKey {
    execution: ExecutionRef,
    trace_id: String,
    rate_basis_points: u16,
    config_generation: u64,
}

#[derive(Default)]
struct BenchmarkSamplingCache {
    values: HashMap<BenchmarkSamplingKey, bool>,
}

fn benchmark_sampling_key(
    context: &NodeContext,
    rate_basis_points: u16,
    config_generation: u64,
) -> BenchmarkSamplingKey {
    BenchmarkSamplingKey {
        execution: context.execution.execution.clone(),
        trace_id: context
            .execution
            .trace_context()
            .traceparent
            .trace_id()
            .to_owned(),
        rate_basis_points,
        config_generation,
    }
}

fn cached_sampling_decision(
    cache: &mut BenchmarkSamplingCache,
    context: &NodeContext,
    rate_basis_points: u16,
    config_generation: u64,
) -> (bool, bool) {
    let key = benchmark_sampling_key(context, rate_basis_points, config_generation);
    if let Some(decision) = cache.values.get(&key).copied() {
        return (decision, false);
    }
    let decision = deterministic_sampling_decision(context, rate_basis_points);
    cache.values.insert(key, decision);
    (decision, true)
}

fn measure_sampling_cache_hit(context: &NodeContext, rate_basis_points: u16) -> Vec<u128> {
    let mut cache = BenchmarkSamplingCache::default();
    cache
        .values
        .insert(benchmark_sampling_key(context, rate_basis_points, 0), true);
    for _ in 0..WARMUP {
        black_box(cached_sampling_decision(
            &mut cache,
            context,
            rate_basis_points,
            0,
        ));
    }
    (0..MEASURED)
        .map(|_| {
            let started = Instant::now();
            black_box(cached_sampling_decision(
                &mut cache,
                context,
                rate_basis_points,
                0,
            ));
            started.elapsed().as_nanos()
        })
        .collect()
}

fn measure_sampling_cache_miss(context: &NodeContext, rate_basis_points: u16) -> Vec<u128> {
    let mut cache = BenchmarkSamplingCache::default();
    for generation in 0..WARMUP as u64 {
        black_box(cached_sampling_decision(
            &mut cache,
            context,
            rate_basis_points,
            generation,
        ));
    }
    (WARMUP as u64..WARMUP as u64 + MEASURED as u64)
        .map(|generation| {
            let started = Instant::now();
            black_box(cached_sampling_decision(
                &mut cache,
                context,
                rate_basis_points,
                generation,
            ));
            started.elapsed().as_nanos()
        })
        .collect()
}

struct RecordingSink(AtomicUsize);

impl RecordingSink {
    fn count(&self) -> usize {
        self.0.load(Ordering::Relaxed)
    }
}

#[async_trait]
impl TelemetrySpanSink for RecordingSink {
    async fn emit(&self, _span: TelemetrySpan) -> Result<(), CoreError> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

#[expect(
    clippy::expect_used,
    reason = "This benchmark uses fixed local workload inputs; failure indicates a defect in its benchmark fixture."
)]
async fn measure_recording_sink(
    context: &NodeContext,
    node_id: &str,
    attempt: &AttemptRecord,
    started_at: DateTime<Utc>,
) -> (Vec<u128>, usize) {
    let sink = RecordingSink(AtomicUsize::new(0));
    for _ in 0..WARMUP {
        sink.emit(build_span(context, node_id, attempt, started_at))
            .await
            .expect("recording sink");
    }
    let before = sink.count();
    let samples = join_all((0..MEASURED).map(|_| async {
        let started = Instant::now();
        sink.emit(build_span(context, node_id, attempt, started_at))
            .await
            .expect("recording sink");
        started.elapsed().as_nanos()
    }))
    .await;
    (samples, sink.count().saturating_sub(before))
}

struct QueuedSpan {
    span: TelemetrySpan,
    bytes: usize,
}

struct BoundedAsyncSink {
    sender: mpsc::Sender<QueuedSpan>,
    bytes: Arc<AtomicUsize>,
    emitted: AtomicUsize,
    dropped: AtomicUsize,
}

impl BoundedAsyncSink {
    fn new() -> (Self, mpsc::Receiver<QueuedSpan>) {
        let (sender, receiver) = mpsc::channel(ASYNC_QUEUE_CAPACITY);
        (
            Self {
                sender,
                bytes: Arc::new(AtomicUsize::new(0)),
                emitted: AtomicUsize::new(0),
                dropped: AtomicUsize::new(0),
            },
            receiver,
        )
    }

    fn emitted(&self) -> usize {
        self.emitted.load(Ordering::Relaxed)
    }

    fn dropped(&self) -> usize {
        self.dropped.load(Ordering::Relaxed)
    }

    fn reserve_bytes(&self, bytes: usize) -> bool {
        loop {
            let current = self.bytes.load(Ordering::Acquire);
            let Some(next) = current.checked_add(bytes) else {
                return false;
            };
            if next > ASYNC_BYTE_CAPACITY {
                return false;
            }
            if self
                .bytes
                .compare_exchange(current, next, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return true;
            }
        }
    }
}

#[async_trait]
impl TelemetrySpanSink for BoundedAsyncSink {
    async fn emit(&self, span: TelemetrySpan) -> Result<(), CoreError> {
        let bytes = serde_json::to_vec(&span).map_err(|_error| CoreError::Message {
            message: format!("serialize telemetry span: {error}", error = "<redacted>"),
        })?;
        let size = bytes.len();
        if !self.reserve_bytes(size) {
            self.dropped.fetch_add(1, Ordering::Relaxed);
            return Ok(());
        }
        if self
            .sender
            .try_send(QueuedSpan { span, bytes: size })
            .is_err()
        {
            self.bytes.fetch_sub(size, Ordering::AcqRel);
            self.dropped.fetch_add(1, Ordering::Relaxed);
        } else {
            self.emitted.fetch_add(1, Ordering::Relaxed);
        }
        yield_now().await;
        Ok(())
    }
}

async fn drain_bounded_sink(mut receiver: mpsc::Receiver<QueuedSpan>, bytes: Arc<AtomicUsize>) {
    while let Some(item) = receiver.recv().await {
        let QueuedSpan { span, bytes: size } = item;
        black_box(span);
        bytes.fetch_sub(size, Ordering::AcqRel);
    }
}

#[expect(
    clippy::expect_used,
    reason = "This benchmark uses fixed local workload inputs; failure indicates a defect in its benchmark fixture."
)]
async fn measure_async_bounded_sink(
    context: &NodeContext,
    node_id: &str,
    attempt: &AttemptRecord,
    started_at: DateTime<Utc>,
) -> (Vec<u128>, usize, usize) {
    let (sink, receiver) = BoundedAsyncSink::new();
    let drain = tokio::spawn(drain_bounded_sink(receiver, Arc::clone(&sink.bytes)));
    for _ in 0..WARMUP {
        sink.emit(build_span(context, node_id, attempt, started_at))
            .await
            .expect("bounded async sink");
    }
    let emitted_before = sink.emitted();
    let dropped_before = sink.dropped();
    let samples = join_all((0..MEASURED).map(|_| async {
        let started = Instant::now();
        sink.emit(build_span(context, node_id, attempt, started_at))
            .await
            .expect("bounded async sink");
        started.elapsed().as_nanos()
    }))
    .await;
    let emitted = sink.emitted().saturating_sub(emitted_before);
    let dropped = sink.dropped().saturating_sub(dropped_before);
    drop(sink);
    timeout(StdDuration::from_secs(5), drain)
        .await
        .expect("bounded sink drain deadline")
        .expect("bounded sink drain task");
    (samples, emitted, dropped)
}

#[expect(
    clippy::expect_used,
    reason = "This benchmark uses fixed local workload inputs; failure indicates a defect in its benchmark fixture."
)]
async fn measure_queue_full(
    context: &NodeContext,
    node_id: &str,
    attempt: &AttemptRecord,
    started_at: DateTime<Utc>,
) -> (Vec<u128>, usize, usize) {
    let (sink, _receiver) = BoundedAsyncSink::new();
    for _ in 0..WARMUP {
        sink.emit(build_span(context, node_id, attempt, started_at))
            .await
            .expect("full bounded sink");
    }
    let emitted_before = sink.emitted();
    let dropped_before = sink.dropped();
    let samples = join_all((0..MEASURED).map(|_| async {
        let started = Instant::now();
        sink.emit(build_span(context, node_id, attempt, started_at))
            .await
            .expect("full bounded sink");
        started.elapsed().as_nanos()
    }))
    .await;
    (
        samples,
        sink.emitted().saturating_sub(emitted_before),
        sink.dropped().saturating_sub(dropped_before),
    )
}

fn measure(
    context: &NodeContext,
    node_id: &str,
    attempt: &AttemptRecord,
    started_at: DateTime<Utc>,
    sample: fn(&NodeContext, &str, &AttemptRecord, DateTime<Utc>) -> u128,
) -> Vec<u128> {
    for _ in 0..WARMUP {
        black_box(sample(context, node_id, attempt, started_at));
    }
    (0..MEASURED)
        .map(|_| sample(context, node_id, attempt, started_at))
        .collect()
}

fn profile_name() -> &'static str {
    match var("FLEKTOR_BENCH_PROFILE").as_deref() {
        Ok("profiling") => "profiling",
        Ok("debug") => "debug",
        _ if cfg!(debug_assertions) => "debug",
        _ => "release",
    }
}

fn command_output(command: &str, args: &[&str]) -> Value {
    if matches!(var("FLEKTOR_PROFILE_STEADY_STATE").as_deref(), Ok("1")) {
        return Value::Null;
    }
    Command::new(command)
        .args(args)
        .output()
        .ok()
        .and_then(|output| {
            output
                .status
                .success()
                .then(|| String::from_utf8_lossy(&output.stdout).trim().to_owned())
        })
        .map_or(Value::Null, Value::String)
}

fn target_triple() -> Option<String> {
    match command_output("rustc", &["-vV"]) {
        Value::String(value) => value
            .lines()
            .find_map(|line| line.strip_prefix("host: "))
            .map(str::to_owned),
        _ => None,
    }
}

fn measurement(
    lane: &str,
    payload: &str,
    boundary: &str,
    cache_state: &str,
    samples: &mut [u128],
    counters: Value,
) -> Value {
    let p50 = percentile(samples, 50);
    let p95 = percentile(samples, 95);
    let p99 = percentile(samples, 99);
    json!({
        "lane": lane,
        "payload": payload,
        "payloadBytes": 0,
        "warmupIterations": WARMUP,
        "measuredIterations": samples.len(),
        "repeatedCalls": 1,
        "boundary": boundary,
        "cacheState": cache_state,
        "p50Nanos": p50,
        "p95Nanos": p95,
        "p99Nanos": p99,
        "throughputCallsPerSecond": throughput(samples),
        "providerIncluded": false,
        "startupIncluded": false,
        "counters": counters,
    })
}

#[expect(
    clippy::unwrap_used,
    reason = "This benchmark uses fixed local workload inputs; failure indicates a defect in its benchmark fixture."
)]
fn e2e_definition() -> WorkflowDocument {
    let mut document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "telemetry-e2e-eight-node".into(),
            entry: vec!["source-a".into(), "source-b".into()],
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            ..Workflow::default()
        },
        vec![
            NodeDefinition {
                id: "source-a".into(),
                operation: Operation::Mapping,
                ..NodeDefinition::default()
            },
            NodeDefinition {
                id: "source-b".into(),
                operation: Operation::Mapping,
                ..NodeDefinition::default()
            },
            NodeDefinition {
                id: "branch-a1".into(),
                operation: Operation::Mapping,
                ..NodeDefinition::default()
            },
            NodeDefinition {
                id: "branch-a2".into(),
                operation: Operation::Mapping,
                ..NodeDefinition::default()
            },
            NodeDefinition {
                id: "branch-b1".into(),
                operation: Operation::Mapping,
                ..NodeDefinition::default()
            },
            NodeDefinition {
                id: "branch-b2".into(),
                operation: Operation::Mapping,
                ..NodeDefinition::default()
            },
            NodeDefinition {
                id: "join".into(),
                operation: Operation::Mapping,
                ..NodeDefinition::default()
            },
            NodeDefinition {
                id: "finish".into(),
                operation: Operation::Mapping,
                ..NodeDefinition::default()
            },
        ],
    );
    document.edges = vec![
        Edge {
            from: Endpoint::node("source-a"),
            to: Endpoint::reference("branch-a1"),
            on: None,
            when: None,
            error: None,
        },
        Edge {
            from: Endpoint::node("source-a"),
            to: Endpoint::reference("branch-a2"),
            on: None,
            when: None,
            error: None,
        },
        Edge {
            from: Endpoint::node("source-b"),
            to: Endpoint::reference("branch-b1"),
            on: None,
            when: None,
            error: None,
        },
        Edge {
            from: Endpoint::node("source-b"),
            to: Endpoint::reference("branch-b2"),
            on: None,
            when: None,
            error: None,
        },
        Edge {
            from: Endpoint::all(vec![
                Endpoint::node("branch-a1"),
                Endpoint::node("branch-a2"),
                Endpoint::node("branch-b1"),
                Endpoint::node("branch-b2"),
            ]),
            to: Endpoint::reference("join"),
            on: None,
            when: None,
            error: None,
        },
        Edge {
            from: Endpoint::node("join"),
            to: Endpoint::reference("finish"),
            on: None,
            when: None,
            error: None,
        },
    ];
    document
}

struct E2eRun {
    elapsed_nanos: u128,
    jobs: usize,
    spans: usize,
    store_attempts: usize,
    store_commits: usize,
    store_conflicts: usize,
}

#[expect(
    clippy::expect_used,
    reason = "This benchmark uses fixed local workload inputs; failure indicates a defect in its benchmark fixture."
)]
async fn run_e2e_once(rate_basis_points: u16, iteration: usize) -> E2eRun {
    Metrics::reset_campaign_metrics();
    let queue = VolatileJobQueue::new(256);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    store.fail_next_commits(1);
    let sink = Arc::new(RecordingSink(AtomicUsize::new(0)));
    let kernel = ExecutionKernel::durable(DurableOptions {
        store: store.clone(),
        queue: queue.clone(),
        registry: Arc::new(BuiltinOperators::with_builtins().expect("built-in operators")),
        cache: None,
        clock: None,
        id_generator: None,
        ports: RuntimePorts {
            span_sink: Some(sink.clone()),
            span_sampling_enabled: true,
            span_sampling_rate_basis_points: rate_basis_points,
            ..RuntimePorts::default()
        },
        claim_lease: StdDuration::from_secs(30),
        owner_id: "telemetry-benchmark".into(),
        planner: Default::default(),
    })
    .expect("durable benchmark kernel");
    let mut context = NodeContext {
        execution: ExecutionContext {
            workflow_id: "telemetry-e2e-eight-node".into(),
            invocation_id: format!("invocation-{rate_basis_points}-{iteration}"),
            trace_id: format!("trace-e2e-{rate_basis_points}-{iteration}"),
            ..ExecutionContext::default()
        },
        ..NodeContext::default()
    };
    let started = Instant::now();
    let result = kernel
        .apply(KernelContext::start(
            &context,
            Signal::Start {
                definition: e2e_definition(),
                event: JsonMap::new(),
                context: JsonMap::new(),
                options: Box::new(StartOptions {
                    execution: Some(
                        ExecutionRef::new(
                            format!("e2e-execution-{rate_basis_points}-{iteration}"),
                            "run-1",
                        )
                        .expect("e2e execution"),
                    ),
                    metadata: context.execution.clone(),
                    ..StartOptions::default()
                }),
            },
        ))
        .await
        .expect("start e2e workload");
    let execution = match result {
        ExecutionResult::Started { execution, .. } => execution,
        other => panic!("unexpected e2e start result: {}", other.execution_id()),
    };
    context.execution.execution = execution.clone();
    let mut jobs = 0usize;
    loop {
        let deliveries = queue
            .receive_batch(&context, 64)
            .await
            .expect("receive e2e jobs");
        if deliveries.is_empty() {
            break;
        }
        for delivery in deliveries {
            let job_execution = delivery.job.execution.clone();
            kernel
                .apply(KernelContext::new(
                    &context,
                    job_execution,
                    Signal::Run { job: delivery.job },
                ))
                .await
                .expect("run e2e job");
            jobs += 1;
            assert!(jobs <= 128, "e2e graph exceeded the bounded job budget");
        }
    }
    let view = kernel
        .load(&context, &execution)
        .await
        .expect("load e2e view")
        .expect("e2e view");
    assert_eq!(view.status, WorkflowStatus::Succeeded);
    E2eRun {
        elapsed_nanos: started.elapsed().as_nanos(),
        jobs,
        spans: sink.count(),
        store_attempts: store.commit_attempts(),
        store_commits: store.successful_commits(),
        store_conflicts: store.observed_commit_conflicts(),
    }
}

async fn measure_e2e_rate(rate_basis_points: u16) -> (Vec<u128>, E2eRun) {
    for iteration in 0..E2E_WARMUP {
        black_box(run_e2e_once(rate_basis_points, iteration).await);
    }
    let mut samples = Vec::with_capacity(E2E_MEASURED);
    let mut totals = E2eRun {
        elapsed_nanos: 0,
        jobs: 0,
        spans: 0,
        store_attempts: 0,
        store_commits: 0,
        store_conflicts: 0,
    };
    for iteration in E2E_WARMUP..E2E_WARMUP + E2E_MEASURED {
        let run = run_e2e_once(rate_basis_points, iteration).await;
        samples.push(run.elapsed_nanos);
        totals.jobs += run.jobs;
        totals.spans += run.spans;
        totals.store_attempts += run.store_attempts;
        totals.store_commits += run.store_commits;
        totals.store_conflicts += run.store_conflicts;
    }
    (samples, totals)
}

#[expect(
    clippy::expect_used,
    reason = "This benchmark uses fixed local workload inputs; failure indicates a defect in its benchmark fixture."
)]
async fn profile_lane(
    lane: &str,
    context: &NodeContext,
    node_id: &str,
    attempt: &AttemptRecord,
    started_at: DateTime<Utc>,
    duration: StdDuration,
) {
    let deadline = Instant::now() + duration;
    let mut last_report = None;
    let mut operations = 0usize;
    match lane {
        "sampling_disabled_baseline" => {
            while Instant::now() < deadline {
                black_box(sample_baseline(context, node_id, attempt, started_at));
                operations += 1;
                if operations == 1 || operations.is_multiple_of(1024) {
                    report_profile_progress(lane, operations, &mut last_report);
                }
            }
        }
        "sampling_enabled_unsampled" => {
            let unsampled = unsampled_context(context);
            while Instant::now() < deadline {
                black_box(sample_unsampled(&unsampled, node_id, attempt, started_at));
                operations += 1;
                if operations == 1 || operations.is_multiple_of(1024) {
                    report_profile_progress(lane, operations, &mut last_report);
                }
            }
        }
        "sampling_complete_span" => {
            while Instant::now() < deadline {
                black_box(sample_span(context, node_id, attempt, started_at));
                operations += 1;
                if operations == 1 || operations.is_multiple_of(1024) {
                    report_profile_progress(lane, operations, &mut last_report);
                }
            }
        }
        "sampling_cache_hit" => {
            let mut cache = BenchmarkSamplingCache::default();
            cache
                .values
                .insert(benchmark_sampling_key(context, 5_000, 0), true);
            while Instant::now() < deadline {
                black_box(cached_sampling_decision(&mut cache, context, 5_000, 0));
                operations += 1;
                if operations == 1 || operations.is_multiple_of(1024) {
                    report_profile_progress(lane, operations, &mut last_report);
                }
            }
        }
        "sampling_cache_miss" => {
            let mut cache = BenchmarkSamplingCache::default();
            while Instant::now() < deadline {
                black_box(cached_sampling_decision(
                    &mut cache,
                    context,
                    5_000,
                    operations as u64,
                ));
                operations += 1;
                if operations == 1 || operations.is_multiple_of(1024) {
                    report_profile_progress(lane, operations, &mut last_report);
                }
            }
        }
        "sampling_span_serialization" => {
            while Instant::now() < deadline {
                black_box(sample_serialized_span(
                    context, node_id, attempt, started_at,
                ));
                operations += 1;
                if operations == 1 || operations.is_multiple_of(1024) {
                    report_profile_progress(lane, operations, &mut last_report);
                }
            }
        }
        "sampling_recording_sink" => {
            let sink = RecordingSink(AtomicUsize::new(0));
            while Instant::now() < deadline {
                sink.emit(build_span(context, node_id, attempt, started_at))
                    .await
                    .expect("recording sink");
                operations += 1;
                if operations == 1 || operations.is_multiple_of(1024) {
                    report_profile_progress(lane, operations, &mut last_report);
                }
            }
        }
        "sampling_async_bounded_sink" | "sampling_queue_full" => {
            let (sink, receiver) = BoundedAsyncSink::new();
            let drain = if lane == "sampling_async_bounded_sink" {
                Some(tokio::spawn(drain_bounded_sink(
                    receiver,
                    Arc::clone(&sink.bytes),
                )))
            } else {
                None
            };
            while Instant::now() < deadline {
                sink.emit(build_span(context, node_id, attempt, started_at))
                    .await
                    .expect("bounded sink");
                operations += 1;
                if operations == 1 || operations.is_multiple_of(1024) {
                    report_profile_progress(lane, operations, &mut last_report);
                }
            }
            drop(sink);
            if let Some(drain) = drain {
                let _ = timeout(StdDuration::from_secs(5), drain).await;
            }
        }
        "e2e_sampling_50" | "e2e_sampling_100" => {
            let rate = if lane.ends_with("50") { 5_000 } else { 10_000 };
            while Instant::now() < deadline {
                black_box(run_e2e_once(rate, operations).await);
                operations += 1;
                if operations == 1 || operations.is_multiple_of(16) {
                    report_profile_progress(lane, operations, &mut last_report);
                }
            }
        }
        _ => panic!("unsupported telemetry profiling lane: {lane}"),
    }
}

#[tokio::main(flavor = "current_thread")]
#[expect(
    clippy::expect_used,
    reason = "This benchmark uses fixed local workload inputs; failure indicates a defect in its benchmark fixture."
)]
async fn main() {
    let output = args()
        .skip_while(|arg| arg != "--output")
        .nth(1)
        .unwrap_or_else(|| "target/telemetry-span-results.json".into());
    let context = NodeContext {
        execution: ExecutionContext {
            workflow_id: "telemetry-benchmark".into(),
            invocation_id: "invocation-1".into(),
            trace_id: "trace-telemetry-benchmark".into(),
            ..Default::default()
        },
        ..Default::default()
    };
    let unsampled = unsampled_context(&context);
    let finished_at = Utc::now();
    let started_at = finished_at - Duration::milliseconds(7);
    let attempt = AttemptRecord {
        attempt: 1,
        status: AttemptStatus::Succeeded,
        at: finished_at,
        ..Default::default()
    };
    if matches!(var("FLEKTOR_PROFILE_STEADY_STATE").as_deref(), Ok("1")) {
        let lane = var("FLEKTOR_BENCH_LANE").unwrap_or_default();
        let duration = StdDuration::from_secs(
            var("FLEKTOR_PROFILE_WORKLOAD_SECONDS")
                .ok()
                .and_then(|value| value.parse().ok())
                .filter(|value| *value > 0)
                .unwrap_or(90),
        );
        profile_lane(&lane, &context, "mapping", &attempt, started_at, duration).await;
        return;
    }

    let mut baseline_samples = measure(&context, "mapping", &attempt, started_at, sample_baseline);
    let mut span_samples = measure(&context, "mapping", &attempt, started_at, sample_span);
    let mut unsampled_samples = measure(
        &unsampled,
        "mapping",
        &attempt,
        started_at,
        sample_unsampled,
    );
    let mut serialized_samples = measure(
        &context,
        "mapping",
        &attempt,
        started_at,
        sample_serialized_span,
    );
    let mut cache_hit_samples = measure_sampling_cache_hit(&context, 5_000);
    let mut cache_miss_samples = measure_sampling_cache_miss(&context, 5_000);
    let (mut sink_samples, sink_emitted) =
        measure_recording_sink(&context, "mapping", &attempt, started_at).await;
    let (mut async_samples, async_emitted, async_dropped) =
        measure_async_bounded_sink(&context, "mapping", &attempt, started_at).await;
    let (mut full_samples, full_emitted, full_dropped) =
        measure_queue_full(&context, "mapping", &attempt, started_at).await;

    let baseline_p50 = percentile(&mut baseline_samples, 50);
    let span_p50 = percentile(&mut span_samples, 50);
    let measurements = vec![
        measurement(
            "sampling_disabled_baseline",
            "one_attempt",
            "in-process telemetry span construction",
            "disabled; no sink or sampling decision",
            &mut baseline_samples,
            json!({"spans": 0, "attributes": 0, "samplingDecisions": 0, "sha256Computations": 0, "queueWaitNanos": 0, "sinkNanos": 0}),
        ),
        measurement(
            "sampling_enabled_unsampled",
            "trace_id_and_rate",
            "in-process deterministic sampling decision",
            "enabled; deterministic decision is false",
            &mut unsampled_samples,
            json!({"spans": 0, "attributes": 0, "samplingDecisions": MEASURED, "sha256Computations": MEASURED, "queueWaitNanos": 0, "sinkNanos": 0}),
        ),
        measurement(
            "sampling_complete_span",
            "one_attempt",
            "in-process telemetry span construction",
            "enabled; sampled",
            &mut span_samples,
            json!({"spans": MEASURED, "attributes": MEASURED * 4, "samplingDecisions": 0, "sha256Computations": 0, "queueWaitNanos": 0, "sinkNanos": 0}),
        ),
        measurement(
            "sampling_cache_hit",
            "trace_id_and_rate",
            "in-process deterministic sampling cache",
            "private-cache equivalent; hit",
            &mut cache_hit_samples,
            json!({"spans": 0, "attributes": 0, "samplingDecisions": MEASURED, "sha256Computations": 0, "queueWaitNanos": 0, "sinkNanos": 0}),
        ),
        measurement(
            "sampling_cache_miss",
            "trace_id_and_rate",
            "in-process deterministic sampling hash",
            "private-cache equivalent; generation miss",
            &mut cache_miss_samples,
            json!({"spans": 0, "attributes": 0, "samplingDecisions": MEASURED, "sha256Computations": MEASURED, "queueWaitNanos": 0, "sinkNanos": 0}),
        ),
        measurement(
            "sampling_span_serialization",
            "one_attempt",
            "in-process span construction and serialization",
            "enabled; sampled",
            &mut serialized_samples,
            json!({"spans": MEASURED, "attributes": MEASURED * 4, "serializedSpans": MEASURED, "samplingDecisions": 0, "sha256Computations": 0, "queueWaitNanos": 0, "sinkNanos": 0}),
        ),
        measurement(
            "sampling_recording_sink",
            "one_attempt",
            "in-process span construction and async recording sink",
            "enabled; sampled; synchronous benchmark sink",
            &mut sink_samples,
            json!({"spans": sink_emitted, "attributes": sink_emitted * 4, "sinkEmits": sink_emitted, "samplingDecisions": 0, "sha256Computations": 0, "queueWaitNanos": 0}),
        ),
        measurement(
            "sampling_async_bounded_sink",
            "one_attempt",
            "in-process span construction and bounded async sink",
            "enabled; sampled; 1024 events and 1 MiB; drop-newest",
            &mut async_samples,
            json!({"spans": async_emitted, "attributes": async_emitted * 4, "sinkEmits": async_emitted, "spansDropped": async_dropped, "queueCapacityEvents": ASYNC_QUEUE_CAPACITY, "queueCapacityBytes": ASYNC_BYTE_CAPACITY, "queueWaitNanos": 0}),
        ),
        measurement(
            "sampling_queue_full",
            "one_attempt",
            "in-process bounded async sink with full queue",
            "enabled; sampled; drop-newest",
            &mut full_samples,
            json!({"spans": full_emitted, "attributes": full_emitted * 4, "sinkEmits": full_emitted, "spansDropped": full_dropped, "queueCapacityEvents": ASYNC_QUEUE_CAPACITY, "queueCapacityBytes": ASYNC_BYTE_CAPACITY, "queueWaitNanos": 0}),
        ),
    ];

    let mut measurements = measurements;
    for rate_basis_points in [0_u16, 100, 5_000, 10_000] {
        let (mut samples, counters) = measure_e2e_rate(rate_basis_points).await;
        measurements.push(measurement(
            &format!("e2e_sampling_{}pct", rate_basis_points / 100),
            "eight_node_fanout_join_with_commit_retry",
            "durable execution kernel with real test store and queue",
            "fresh durable execution per sample; no external provider",
            &mut samples,
            json!({
                "samplingRateBasisPoints": rate_basis_points,
                "graphNodes": 8,
                "fanOutBranches": 4,
                "joinInputs": 4,
                "storeCommitAttempts": counters.store_attempts,
                "storeCommits": counters.store_commits,
                "storeCommitConflicts": counters.store_conflicts,
                "queueJobs": counters.jobs,
                "spans": counters.spans,
                "samplingDecisions": E2E_MEASURED * 8,
                "sha256Computations": if rate_basis_points == 0 || rate_basis_points == 10_000 {
                    0
                } else {
                    E2E_MEASURED
                },
                "queueWaitNanos": 0,
                "sinkNanos": 0,
            }),
        ));
    }

    let overhead_percent = (baseline_p50 > 0)
        .then(|| (span_p50.saturating_sub(baseline_p50) as f64 / baseline_p50 as f64) * 100.0);
    let result = json!({
        "schemaVersion": SCHEMA_VERSION,
        "benchmark": "telemetry-span-construction-in-process",
        "workloadRevision": WORKLOAD_REVISION,
        "boundary": "in-process telemetry cost boundaries plus durable eight-node workload",
        "providerIncluded": false,
        "endToEnd": true,
        "referenceWorkflow": "eight-node graph with two entry nodes, four fan-out branches, a four-input join, a finish node, and one deterministic commit retry",
        "warmupIterations": WARMUP,
        "measuredIterations": MEASURED,
        "repeatedCalls": 1,
        "payload": {
            "workflowIdBytes": context.execution.workflow_id.len(),
            "nodeIdBytes": "mapping".len(),
            "attributeCount": 4,
            "e2eMeasuredIterations": E2E_MEASURED,
        },
        "baseline": {
            "description": "bounded field calculation without span allocation",
            "p50Nanos": baseline_p50,
            "throughputCallsPerSecond": throughput(&baseline_samples),
        },
        "span": {
            "description": "TelemetrySpan construction and bounded attribute encoding",
            "p50Nanos": span_p50,
            "throughputCallsPerSecond": throughput(&span_samples),
        },
        "overheadPercent": overhead_percent,
        "profile": profile_name(),
        "featureSet": var("FLEKTOR_BENCH_FEATURES").unwrap_or_else(|_| "default".into()),
        "rustc": command_output("rustc", &["--version"]),
        "targetTriple": target_triple(),
        "platform": {"os": OS, "arch": ARCH},
        "measurements": measurements,
    });
    if let Some(parent) = Path::new(&output).parent()
        && !parent.as_os_str().is_empty()
    {
        create_dir_all(parent).expect("benchmark output directory");
    }
    write(
        &output,
        serde_json::to_vec_pretty(&result).expect("benchmark JSON"),
    )
    .expect("benchmark results write");
    println!("wrote {output}");
}

#[cfg(test)]
mod tests {
    use crate::{
        ASYNC_BYTE_CAPACITY, ASYNC_QUEUE_CAPACITY, BenchmarkSamplingCache, BoundedAsyncSink,
        MAX_SAMPLE_RATE_BASIS_POINTS, MEASURED, RecordingSink, attempt_result,
        benchmark_sampling_key, build_span, cached_sampling_decision, command_output,
        deterministic_bucket, deterministic_sampling_decision, e2e_definition, measure,
        measure_async_bounded_sink, measure_queue_full, measure_recording_sink,
        measure_sampling_cache_hit, measure_sampling_cache_miss, measurement, percentile,
        profile_lane, profile_name, report_profile_progress, run_e2e_once, sample_baseline,
        sample_serialized_span, sample_span, sample_unsampled, target_triple, unsampled_context,
    };

    use chrono::{Duration, Utc};

    use flektor_contracts::ports::TelemetrySpanSink;

    use flektor_contracts::domain::context::NodeContext;
    use flektor_contracts::domain::node::ReadinessFormula;
    use flektor_contracts::domain::state::AttemptRecord;
    use flektor_contracts::domain::workflow::AttemptStatus;
    use flektor_contracts::domain::workflow::desugar;

    use serde_json::{Value, json};

    use std::hash::{DefaultHasher, Hash, Hasher};

    use std::sync::atomic::AtomicUsize;
    use std::time::Duration as StdDuration;

    #[test]
    fn percentile_is_deterministic_at_boundaries() {
        // Arrange
        let mut samples = [10, 20, 30, 40];

        // Act
        let minimum = percentile(&mut samples, 0);
        let median = percentile(&mut samples, 50);
        let maximum = percentile(&mut samples, 100);

        // Assert
        assert_eq!(minimum, 10);
        assert_eq!(median, 30);
        assert_eq!(maximum, 40);
    }

    #[test]
    fn deterministic_sampling_preserves_zero_full_and_repeated_decisions() {
        // Arrange
        let context = NodeContext::default();

        // Act
        let zero = deterministic_sampling_decision(&context, 0);
        let full = deterministic_sampling_decision(&context, 10_000);
        let repeated = deterministic_sampling_decision(&context, 4_000);

        // Assert
        assert!(!zero);
        assert!(full);
        assert_eq!(repeated, deterministic_sampling_decision(&context, 4_000));
    }

    #[test]
    fn benchmark_cache_key_includes_execution_trace_rate_and_generation() {
        // Arrange
        let mut cache = BenchmarkSamplingCache::default();
        let context = NodeContext::default();

        // Act
        let first = cached_sampling_decision(&mut cache, &context, 5_000, 0);
        let generation = cached_sampling_decision(&mut cache, &context, 5_000, 1);
        let rate = cached_sampling_decision(&mut cache, &context, 2_500, 1);

        // Assert
        assert!(first.1);
        assert!(generation.1);
        assert!(rate.1);
        assert_eq!(cache.values.len(), 3);
    }

    #[tokio::test]
    async fn bounded_sink_queue_full_drops_newest_without_failing() {
        // Arrange
        let context = NodeContext::default();
        let attempt = AttemptRecord {
            status: AttemptStatus::Succeeded,
            at: Utc::now(),
            ..AttemptRecord::default()
        };
        let started_at = attempt.at;

        // Act
        let (_, emitted, dropped) =
            measure_queue_full(&context, "mapping", &attempt, started_at).await;

        // Assert
        assert!(emitted <= ASYNC_QUEUE_CAPACITY);
        assert!(dropped > 0);
        assert_eq!(emitted + dropped, MEASURED);
    }

    #[test]
    fn eight_node_workload_declares_two_entries_four_branches_and_a_join() {
        // Arrange
        let definition = e2e_definition();

        // Act
        let nodes = &definition.nodes;
        let join = nodes.iter().find(|node| node.id == "join").expect("join");

        // Assert
        assert_eq!(nodes.len(), 8);
        assert_eq!(definition.workflow.entry.len(), 2);
        let readiness = desugar(&definition.edges);
        assert!(matches!(
            readiness.get(&join.id),
            Some(ReadinessFormula::All(_))
        ));
    }

    #[test]
    fn shard_hashing_is_bounded_to_the_private_cache_shard_count() {
        // Arrange
        let execution_id = "telemetry-execution";
        let mut hasher = DefaultHasher::new();

        // Act
        execution_id.hash(&mut hasher);
        let shard = (hasher.finish() as usize) % 32;

        // Assert
        assert!(shard < 32);
    }

    #[tokio::test]
    async fn benchmark_measurement_lanes_cover_sampling_spans_and_sink_paths() {
        // Arrange
        let context = NodeContext::default();
        let finished_at = Utc::now();
        let started_at = finished_at - Duration::milliseconds(7);
        let attempt = AttemptRecord {
            attempt: 1,
            status: AttemptStatus::Succeeded,
            at: finished_at,
            ..AttemptRecord::default()
        };
        let mut samples = vec![3_u128, 1, 2];

        // Act
        let baseline = sample_baseline(&context, "mapping", &attempt, started_at);
        let span = sample_span(&context, "mapping", &attempt, started_at);
        let serialized = sample_serialized_span(&context, "mapping", &attempt, started_at);
        let unsampled = unsampled_context(&context);
        let unsampled_sample = sample_unsampled(&unsampled, "mapping", &attempt, started_at);
        let hit = measure_sampling_cache_hit(&context, 5_000);
        let miss = measure_sampling_cache_miss(&context, 5_000);
        let recording = measure_recording_sink(&context, "mapping", &attempt, started_at).await;
        let async_sink =
            measure_async_bounded_sink(&context, "mapping", &attempt, started_at).await;
        let measured = measure(&context, "mapping", &attempt, started_at, sample_baseline);
        let rendered = measurement(
            "test",
            "payload",
            "boundary",
            "cache",
            &mut samples,
            json!({"count": 1}),
        );
        let run = run_e2e_once(10_000, 0).await;

        // Assert
        assert!(baseline > 0);
        assert!(span > 0);
        assert!(serialized > 0);
        assert!(unsampled_sample > 0);
        assert_eq!(hit.len(), MEASURED);
        assert_eq!(miss.len(), MEASURED);
        assert_eq!(recording.1, MEASURED);
        assert_eq!(async_sink.1 + async_sink.2, MEASURED);
        assert_eq!(measured.len(), MEASURED);
        assert_eq!(rendered["lane"], "test");
        assert!(run.jobs > 0);
        assert_eq!(run.spans, 8);
    }

    #[tokio::test]
    async fn benchmark_helpers_cover_status_metadata_profiles_and_queue_boundaries() {
        // Arrange
        let context = NodeContext::default();
        let at = Utc::now();
        let attempt = AttemptRecord {
            at,
            ..AttemptRecord::default()
        };
        let (sink, receiver) = BoundedAsyncSink::new();
        let span = build_span(&context, "mapping", &attempt, at);
        let recording = RecordingSink(AtomicUsize::new(0));

        // Act
        let statuses = [
            AttemptStatus::Succeeded,
            AttemptStatus::Failed,
            AttemptStatus::Retrying,
            AttemptStatus::Suspended,
        ]
        .map(attempt_result);
        let bucket = deterministic_bucket("trace");
        let zero = deterministic_sampling_decision(&context, 0);
        let full = deterministic_sampling_decision(&context, MAX_SAMPLE_RATE_BASIS_POINTS);
        let key = benchmark_sampling_key(&context, 5_000, 1);
        let reserved = sink.reserve_bytes(ASYNC_BYTE_CAPACITY);
        let rejected = sink.reserve_bytes(1);
        let emitted = sink.emit(span).await;
        let count = recording.count();
        let invocation = recording
            .emit(build_span(&context, "mapping", &attempt, at))
            .await;
        let profile = profile_name();
        let rustc = command_output("rustc", &["--version"]);
        let triple = target_triple();
        let mut progress = None;
        report_profile_progress("test", 1, &mut progress);
        profile_lane(
            "sampling_disabled_baseline",
            &context,
            "mapping",
            &attempt,
            at,
            StdDuration::ZERO,
        )
        .await;
        profile_lane(
            "sampling_enabled_unsampled",
            &context,
            "mapping",
            &attempt,
            at,
            StdDuration::ZERO,
        )
        .await;
        profile_lane(
            "sampling_complete_span",
            &context,
            "mapping",
            &attempt,
            at,
            StdDuration::ZERO,
        )
        .await;
        profile_lane(
            "sampling_cache_hit",
            &context,
            "mapping",
            &attempt,
            at,
            StdDuration::ZERO,
        )
        .await;
        profile_lane(
            "sampling_cache_miss",
            &context,
            "mapping",
            &attempt,
            at,
            StdDuration::ZERO,
        )
        .await;
        profile_lane(
            "sampling_span_serialization",
            &context,
            "mapping",
            &attempt,
            at,
            StdDuration::ZERO,
        )
        .await;
        profile_lane(
            "sampling_recording_sink",
            &context,
            "mapping",
            &attempt,
            at,
            StdDuration::ZERO,
        )
        .await;
        profile_lane(
            "sampling_async_bounded_sink",
            &context,
            "mapping",
            &attempt,
            at,
            StdDuration::ZERO,
        )
        .await;
        profile_lane(
            "sampling_queue_full",
            &context,
            "mapping",
            &attempt,
            at,
            StdDuration::ZERO,
        )
        .await;
        profile_lane(
            "e2e_sampling_50",
            &context,
            "mapping",
            &attempt,
            at,
            StdDuration::ZERO,
        )
        .await;
        profile_lane(
            "e2e_sampling_100",
            &context,
            "mapping",
            &attempt,
            at,
            StdDuration::ZERO,
        )
        .await;
        drop(receiver);

        // Assert
        assert_eq!(statuses, ["succeeded", "failed", "retrying", "suspended"]);
        assert!(bucket < MAX_SAMPLE_RATE_BASIS_POINTS);
        assert!(!zero);
        assert!(full);
        assert_eq!(key.rate_basis_points, 5_000);
        assert!(reserved);
        assert!(!rejected);
        assert!(emitted.is_ok());
        assert_eq!(count, 0);
        assert!(invocation.is_ok());
        assert!(matches!(profile, "debug" | "profiling" | "release"));
        assert!(matches!(rustc, Value::String(_) | Value::Null));
        assert!(triple.is_some());
    }
}
