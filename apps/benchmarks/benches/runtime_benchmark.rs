#![recursion_limit = "256"]

use std::env::{self, var};
use std::error::Error;
use std::fs;
use std::hint::black_box;
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use chrono::Utc;
use flektor_contracts::domain::context::{EntityKey, EntityRef, ExecutionRef, NodeContext};
use flektor_contracts::domain::state::{NamespaceStateScope, StateScope};
use flektor_contracts::entity::{
    CommandCompletion, EntityCommand, EntityInboxPort, EntityLockRequest, EntityMutation,
    LockHolder,
};
use flektor_contracts::ports::{
    EntityStorePort, FlowControlAdmission, FlowControlAdmissionRequest, FlowControlDirective,
    FlowControlStorePort,
};
use flektor_host::protocol_impl::engine_service::internal::BrokerSelectionFixture;
use flektor_runtime::internal::Metrics;
use flektor_runtime::internal::admission::{AdmissionConfig, AdmissionController, ResourceRequest};
use flektor_runtime::internal::{InMemoryEntityInbox, InMemoryEntityStore, VolatileStateStore};
use flektor_sdk::adapters::StateStorePort;
use flektor_sdk::adapters::flow_control::StateBackedFlowControlStore;
use metrics::{
    Counter, CounterFn, Gauge, Histogram, Key, KeyName, Metadata, Recorder, SharedString, Unit,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

#[cfg(feature = "alloc-profile")]
mod allocation_profile;

#[cfg(feature = "alloc-profile")]
use allocation_profile::AllocationProfiler;

const WORKLOAD_REVISION: &str = "runtime-scheduling-perf00-v2";
const METRICS_OPERATIONS: usize = 16_384;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum MicroLane {
    BrokerSelect,
    MetricsEmit,
    FlowControlRelease,
    EntityInbox,
}

impl MicroLane {
    const BROKER_SIZES: [usize; 3] = [1, 16, 256];
    const METRICS_SIZES: [usize; 3] = [1, 4, 16];
    const STORE_SIZES: [usize; 3] = [100, 1_000, 10_000];

    fn parse(name: &str) -> Option<Self> {
        match name {
            "broker_select" => Some(Self::BrokerSelect),
            "metrics_emit" => Some(Self::MetricsEmit),
            "flow_control_release" => Some(Self::FlowControlRelease),
            "entity_inbox" => Some(Self::EntityInbox),
            _ => None,
        }
    }

    const fn name(self) -> &'static str {
        match self {
            Self::BrokerSelect => "broker_select",
            Self::MetricsEmit => "metrics_emit",
            Self::FlowControlRelease => "flow_control_release",
            Self::EntityInbox => "entity_inbox",
        }
    }

    const fn sizes(self) -> &'static [usize] {
        match self {
            Self::BrokerSelect => &Self::BROKER_SIZES,
            Self::MetricsEmit => &Self::METRICS_SIZES,
            Self::FlowControlRelease | Self::EntityInbox => &Self::STORE_SIZES,
        }
    }
}

struct CountingCounter(Arc<AtomicU64>);

impl CounterFn for CountingCounter {
    fn increment(&self, value: u64) {
        self.0.fetch_add(value, Ordering::Relaxed);
    }

    fn absolute(&self, value: u64) {
        self.0.fetch_max(value, Ordering::Relaxed);
    }
}

struct CountingRecorder(Arc<AtomicU64>);

impl Recorder for CountingRecorder {
    fn describe_counter(&self, _key: KeyName, _unit: Option<Unit>, _description: SharedString) {}
    fn describe_gauge(&self, _key: KeyName, _unit: Option<Unit>, _description: SharedString) {}
    fn describe_histogram(&self, _key: KeyName, _unit: Option<Unit>, _description: SharedString) {}

    fn register_counter(&self, _key: &Key, _metadata: &Metadata<'_>) -> Counter {
        Counter::from_arc(Arc::new(CountingCounter(Arc::clone(&self.0))))
    }

    fn register_gauge(&self, _key: &Key, _metadata: &Metadata<'_>) -> Gauge {
        Gauge::noop()
    }

    fn register_histogram(&self, _key: &Key, _metadata: &Metadata<'_>) -> Histogram {
        Histogram::noop()
    }
}

struct MetricsEmitWorkload {
    barrier: Arc<Barrier>,
    stopping: Arc<AtomicBool>,
    completed: Arc<AtomicUsize>,
    emissions: Arc<AtomicU64>,
    workers: Vec<JoinHandle<()>>,
    threads: usize,
}

impl MetricsEmitWorkload {
    fn new(threads: usize) -> Self {
        let barrier = Arc::new(Barrier::new(threads + 1));
        let stopping = Arc::new(AtomicBool::new(false));
        let completed = Arc::new(AtomicUsize::new(0));
        let emissions = Arc::new(AtomicU64::new(0));
        let operations_per_thread = METRICS_OPERATIONS / threads;
        let mut workers = Vec::with_capacity(threads);
        for _ in 0..threads {
            let barrier = Arc::clone(&barrier);
            let stopping = Arc::clone(&stopping);
            let completed = Arc::clone(&completed);
            let recorder = Arc::new(CountingRecorder(Arc::clone(&emissions)));
            workers.push(thread::spawn(move || {
                metrics::with_local_recorder(recorder.as_ref(), || loop {
                    barrier.wait();
                    if stopping.load(Ordering::Acquire) {
                        break;
                    }
                    for _ in 0..operations_per_thread {
                        Metrics::engine_fencing_rejection("execution");
                        metrics::counter!("flektor_benchmark_static_total", "lane" => "metrics_emit")
                            .increment(1);
                    }
                    completed.fetch_add(operations_per_thread, Ordering::Relaxed);
                    barrier.wait();
                });
            }));
        }
        Self {
            barrier,
            stopping,
            completed,
            emissions,
            workers,
            threads,
        }
    }

    fn execute(&self) -> Result<Value, Box<dyn Error>> {
        self.completed.store(0, Ordering::Relaxed);
        self.emissions.store(0, Ordering::Relaxed);
        self.barrier.wait();
        self.barrier.wait();
        let completed = self.completed.load(Ordering::Relaxed);
        if completed != METRICS_OPERATIONS
            || self.emissions.load(Ordering::Relaxed) < (completed * 2) as u64
        {
            return Err("metrics recorder did not observe every emission".into());
        }
        Ok(json!({"threads": self.threads, "operations": completed}))
    }
}

impl Drop for MetricsEmitWorkload {
    fn drop(&mut self) {
        self.stopping.store(true, Ordering::Release);
        self.barrier.wait();
        for worker in self.workers.drain(..) {
            let _ = worker.join();
        }
    }
}

async fn seed_flow_control(
    size: usize,
) -> Result<
    (
        Arc<VolatileStateStore>,
        Arc<StateBackedFlowControlStore>,
        NodeContext,
        ExecutionRef,
    ),
    Box<dyn Error>,
> {
    let state = VolatileStateStore::new();
    let state_port: Arc<dyn StateStorePort> = state.clone();
    let store = Arc::new(StateBackedFlowControlStore::new(state_port));
    let execution = ExecutionRef::new("benchmark-execution", "run-0")?;
    let mut context = NodeContext::new();
    context.execution.execution = execution.clone();
    context.execution.namespace = "benchmark".into();
    context.execution.environment = "test".into();
    for index in 0..size {
        let request = FlowControlAdmissionRequest {
            namespace: "benchmark".into(),
            environment: "test".into(),
            workflow_id: "flow-control-release".into(),
            directive: FlowControlDirective::Concurrency {
                limit: 1,
                scope: "execution".into(),
            },
            key: Some(format!("key-{index}")),
            execution: execution.clone(),
            now: Utc::now(),
            payload: None,
            idempotency_key: None,
        };
        if !matches!(
            store.admit(&context, request).await?,
            FlowControlAdmission::Granted { .. }
        ) {
            return Err("flow-control fixture did not admit a lease".into());
        }
    }
    Ok((state, store, context, execution))
}

async fn seed_entity_inbox(
    size: usize,
) -> Result<
    (
        Arc<InMemoryEntityStore>,
        Arc<InMemoryEntityInbox>,
        NodeContext,
        EntityRef,
        String,
        EntityCommand,
    ),
    Box<dyn Error>,
> {
    let entity = EntityRef::new(
        "benchmark-org",
        "benchmark-project",
        "benchmark",
        "test",
        "inbox",
        EntityKey::new("benchmark-entity")?,
    )?;
    let entity_store = InMemoryEntityStore::new();
    let inbox = InMemoryEntityInbox::new(&entity_store);
    let context = NodeContext::new();
    let now = Utc::now();
    let holder = LockHolder::StateMutation {
        mutation_id: "benchmark-holder".into(),
    };
    let lock = entity_store
        .acquire(
            &context,
            EntityLockRequest {
                entity: entity.clone(),
                holder: holder.clone(),
                now,
                lease: Duration::from_secs(86_400),
                fencing_token: None,
            },
        )
        .await?
        .ok_or("entity benchmark lock was not acquired")?;
    let holder_name = holder.describe();
    for index in 0..size {
        let command_id = format!("completed-{index}");
        inbox
            .enqueue(
                &context,
                EntityCommand::new_at(entity.clone(), "benchmark", json!({"id": index}), now)
                    .with_command_id(command_id.clone()),
            )
            .await?;
        let leased = inbox
            .claim(
                &context,
                &entity,
                &command_id,
                &holder_name,
                Duration::from_secs(86_400),
            )
            .await?
            .ok_or("completed command was not claimed")?;
        inbox
            .complete(
                &context,
                CommandCompletion {
                    command_id,
                    fencing_token: lock.fencing_token.clone(),
                    mutation: EntityMutation {
                        entity: entity.clone(),
                        expected_revision: index as i64,
                        fencing_token: lock.fencing_token.clone(),
                        state: Default::default(),
                    },
                    result: json!({"completed": true}),
                    release_lock: false,
                },
            )
            .await?;
        if leased.command.seq != index as u64 + 1 {
            return Err("entity benchmark command sequence changed".into());
        }
    }
    let pending = EntityCommand::new(entity.clone(), "benchmark", json!({"id": "pending"}))
        .with_command_id("pending-benchmark-command");
    Ok((entity_store, inbox, context, entity, holder_name, pending))
}

async fn flow_control_step(size: usize) -> Result<(u128, Value), Box<dyn Error>> {
    let (state, store, context, execution) = seed_flow_control(size).await?;
    let started = Instant::now();
    store.release_execution(&context, execution.clone()).await?;
    let elapsed = started.elapsed().as_nanos();
    let scope = StateScope::Namespace(NamespaceStateScope {
        namespace: "benchmark".into(),
        environment: "test".into(),
        name: "flektor.flow_control".into(),
    });
    let mut cursor = None;
    let mut records = 0usize;
    loop {
        let page = state
            .list_keys(&context, &scope, cursor.as_ref(), 128)
            .await?;
        records += page.keys.len();
        for key in &page.keys {
            let entry = state
                .get(&context, &scope, key)
                .await?
                .ok_or("flow-control fixture record disappeared")?;
            if entry
                .value
                .get("leases")
                .and_then(Value::as_object)
                .is_some_and(|leases| !leases.is_empty())
            {
                return Err("flow-control lease remained after release_execution".into());
            }
        }
        let Some(next) = page.next else { break };
        cursor = Some(next);
    }
    if records != size {
        return Err("flow-control fixture record count changed".into());
    }
    Ok((elapsed, json!({"released": true, "records": records})))
}

async fn entity_inbox_step(size: usize) -> Result<(u128, Value), Box<dyn Error>> {
    let (_entity_store, inbox, context, entity, holder, pending) = seed_entity_inbox(size).await?;
    let command_id = pending.command_id.clone();
    let started = Instant::now();
    inbox.enqueue(&context, pending).await?;
    let claimed = inbox
        .claim(
            &context,
            &entity,
            &command_id,
            &holder,
            Duration::from_secs(60),
        )
        .await?
        .ok_or("entity inbox benchmark command was not claimed")?;
    let stats = inbox.stats(&context, &entity).await?;
    let elapsed = started.elapsed().as_nanos();
    let expected = json!({
        "claimed": true,
        "pending": 0,
        "running": 1,
        "terminal": size,
        "total": size + 1,
        "sequence": size + 1
    });
    let actual = json!({
        "claimed": claimed.command.command_id == command_id,
        "pending": stats.pending,
        "running": stats.running,
        "terminal": stats.terminal,
        "total": stats.total,
        "sequence": claimed.command.seq
    });
    if actual != expected {
        return Err("entity inbox benchmark fixture changed".into());
    }
    Ok((elapsed, actual))
}

async fn measure_micro_lane(
    lane: MicroLane,
    size: usize,
    warmup: usize,
    iterations: usize,
) -> Result<Value, Box<dyn Error>> {
    let expected = match lane {
        MicroLane::BrokerSelect => json!({
            "selectedWorker": "worker-0000",
            "workers": size,
            "taskBytes": 64 * 1024
        }),
        MicroLane::MetricsEmit => json!({"threads": size, "operations": METRICS_OPERATIONS}),
        MicroLane::FlowControlRelease => json!({"released": true, "records": size}),
        MicroLane::EntityInbox => json!({
            "claimed": true,
            "pending": 0,
            "running": 1,
            "terminal": size,
            "total": size + 1,
            "sequence": size + 1
        }),
    };
    let workload = json!({
        "workloadRevision": WORKLOAD_REVISION,
        "lane": lane.name(),
        "size": size,
        "expected": expected
    });
    let digest = format!(
        "sha256:{}",
        hex::encode(Sha256::digest(serde_json::to_vec(&workload)?))
    );
    match lane {
        MicroLane::BrokerSelect => {
            let mut fixture = BrokerSelectionFixture::new(size, 64 * 1024)?;
            if fixture.select().as_deref() != Some("worker-0000") {
                return Err(
                    "broker selection lane chose an unexpected worker before warmup".into(),
                );
            }
            let mut samples = Vec::with_capacity(iterations);
            for index in 0..(warmup + iterations) {
                let started = Instant::now();
                let selected = fixture.select();
                let elapsed = started.elapsed().as_nanos();
                if selected.as_deref() != Some("worker-0000") {
                    return Err("broker selection lane chose an unexpected worker".into());
                }
                if index >= warmup {
                    samples.push(elapsed);
                }
            }
            Ok(micro_result(
                lane, size, warmup, iterations, samples, &digest, &expected,
            ))
        }
        MicroLane::MetricsEmit => {
            let emit = MetricsEmitWorkload::new(size);
            let actual = emit.execute()?;
            if actual != expected {
                return Err("metrics benchmark expected result changed before warmup".into());
            }
            let mut samples = Vec::with_capacity(iterations);
            for index in 0..(warmup + iterations) {
                let started = Instant::now();
                let actual = emit.execute()?;
                let elapsed = started.elapsed().as_nanos();
                if actual != expected {
                    return Err("metrics benchmark expected result changed".into());
                }
                if index >= warmup {
                    samples.push(elapsed);
                }
            }
            Ok(micro_result(
                lane, size, warmup, iterations, samples, &digest, &expected,
            ))
        }
        MicroLane::FlowControlRelease => {
            let (elapsed, actual) = flow_control_step(size).await?;
            if actual != expected {
                return Err("flow-control benchmark expected result changed before warmup".into());
            }
            let mut samples = Vec::with_capacity(iterations);
            for index in 0..(warmup + iterations) {
                let (elapsed, actual) = flow_control_step(size).await?;
                if actual != expected {
                    return Err("flow-control benchmark expected result changed".into());
                }
                if index >= warmup {
                    samples.push(elapsed);
                }
            }
            black_box(elapsed);
            Ok(micro_result(
                lane, size, warmup, iterations, samples, &digest, &expected,
            ))
        }
        MicroLane::EntityInbox => {
            let (elapsed, actual) = entity_inbox_step(size).await?;
            if actual != expected {
                return Err("entity-inbox benchmark expected result changed before warmup".into());
            }
            let mut samples = Vec::with_capacity(iterations);
            for index in 0..(warmup + iterations) {
                let (elapsed, actual) = entity_inbox_step(size).await?;
                if actual != expected {
                    return Err("entity-inbox benchmark expected result changed".into());
                }
                if index >= warmup {
                    samples.push(elapsed);
                }
            }
            black_box(elapsed);
            Ok(micro_result(
                lane, size, warmup, iterations, samples, &digest, &expected,
            ))
        }
    }
}

fn micro_result(
    lane: MicroLane,
    size: usize,
    warmup: usize,
    iterations: usize,
    mut samples: Vec<u128>,
    digest: &str,
    expected: &Value,
) -> Value {
    samples.sort_unstable();
    let elapsed = samples.iter().copied().sum::<u128>();
    let output_bytes = expected.to_string().len();
    json!({
        "schemaVersion": 3,
        "benchmark": "runtime-scheduling",
        "workloadRevision": WORKLOAD_REVISION,
        "profile": env::var("FLEKTOR_BENCH_PROFILE").unwrap_or_else(|_| if cfg!(debug_assertions) { "debug".into() } else { "release".into() }),
        "featureSet": env::var("FLEKTOR_BENCH_FEATURES").unwrap_or_else(|_| "graph,campaign-metrics,metrics,testing".into()),
        "rustc": command_output("rustc", &["--version"]),
        "targetTriple": command_output("rustc", &["-vV"]).and_then(|value| value.lines().find_map(|line| line.strip_prefix("host: ")).map(str::to_owned)),
        "git": {
            "commit": command_output("git", &["rev-parse", "HEAD"]),
            "dirty": command_output("git", &["status", "--porcelain"]).is_some_and(|status| !status.is_empty())
        },
        "platform": {"os": env::consts::OS, "arch": env::consts::ARCH},
        "digest": digest,
        "measurements": [{
            "lane": lane.name(),
            "size": size,
            "sizeUnit": match lane { MicroLane::BrokerSelect => "workers", MicroLane::MetricsEmit => "threads", MicroLane::FlowControlRelease => "keys", MicroLane::EntityInbox => "commands" },
            "payloadBytes": if lane == MicroLane::BrokerSelect { 64 * 1024 } else { 0 },
            "outputBytes": output_bytes,
            "cacheState": match lane {
                MicroLane::BrokerSelect => "prepared matching in-memory worker sessions",
                MicroLane::MetricsEmit => "installed local counting recorder",
                MicroLane::FlowControlRelease => "fresh in-memory state store per sample",
                MicroLane::EntityInbox => "fresh in-memory inbox with retained commands per sample"
            },
            "expected": expected,
            "warmupIterations": warmup,
            "measuredIterations": iterations,
            "p50Nanos": samples[(samples.len() - 1) * 50 / 100],
            "p95Nanos": samples[((samples.len() - 1) * 95).div_ceil(100)],
            "p99Nanos": samples[((samples.len() - 1) * 99).div_ceil(100)],
            "throughputCallsPerSecond": if elapsed == 0 { Value::Null } else { json!(iterations as f64 / (elapsed as f64 / 1_000_000_000.0)) },
            "providerIncluded": false,
            "startupIncluded": false,
            "boundary": "in-process runtime and in-memory fixtures",
            "counters": {
                "size": size,
                "operations": iterations,
                "taskBytes": if lane == MicroLane::BrokerSelect { 64 * 1024 } else { 0 }
            }
        }]
    })
}

fn env_usize(name: &str, default: usize) -> usize {
    env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .filter(|value| *value > 0)
        .unwrap_or(default)
}

fn selected_lane(lane: &str) -> bool {
    var("FLEKTOR_BENCH_LANE")
        .map(|selected| selected == lane)
        .unwrap_or(true)
}

fn selected_concurrency(concurrency: usize) -> bool {
    var("FLEKTOR_BENCH_CONCURRENCY")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .is_none_or(|selected| selected == concurrency)
}

fn report_profile_progress(lane: &str, operations: usize, last_report: &mut Option<Instant>) {
    if last_report.is_some_and(|reported| reported.elapsed() < Duration::from_secs(10)) {
        return;
    }
    let progress = format!("PROFILE_PROGRESS lane={lane} operations={operations}\n");
    if let Ok(path) = env::var("FLEKTOR_PROFILE_HEARTBEAT_PATH") {
        let _ = fs::write(path, &progress);
    }
    eprint!("{progress}");
    *last_report = Some(Instant::now());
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

fn metrics_json() -> Value {
    let snapshot = Metrics::campaign_metrics();
    json!({
        "casRetries": snapshot.cas_retries,
        "storeCommits": snapshot.store_commits,
        "storeCommitConflicts": snapshot.store_commit_conflicts,
        "storeCommitNanos": snapshot.store_commit_nanos,
        "laneAcquires": snapshot.lane_acquires,
        "laneWaitNanos": snapshot.lane_wait_nanos,
        "transitionNanos": snapshot.transition_nanos,
        "deltaBuildNanos": snapshot.delta_build_nanos,
        "plannerNanos": snapshot.planner_nanos,
        "expressionNanos": snapshot.expression_nanos,
        "schedulerSchedules": snapshot.scheduler_schedules,
        "schedulerCancels": snapshot.scheduler_cancels,
        "admissionAcquires": snapshot.admission_acquires,
        "admissionSaturations": snapshot.admission_saturations,
        "claims": snapshot.claims,
        "claimRenewals": snapshot.claim_renewals,
        "outboxPublished": snapshot.outbox_published,
        "queueEnqueues": snapshot.queue_enqueues,
        "queueDequeues": snapshot.queue_dequeues,
        "queueWaitNanos": snapshot.queue_wait_nanos,
        "restoreNanos": snapshot.restore_nanos,
        "readinessCandidates": snapshot.readiness_candidates,
        "readinessEdges": snapshot.readiness_edges,
        "predicatesEvaluated": snapshot.predicates_evaluated,
        "timelineEntriesScanned": snapshot.timeline_entries_scanned,
        "viewCloneTimelineEntries": snapshot.view_clone_timeline_entries,
        "outputsHydrated": snapshot.outputs_hydrated,
        "outputBytesHydrated": snapshot.output_bytes_hydrated,
        "serializationNanos": snapshot.serialization_nanos,
        "serializedBytes": snapshot.serialized_bytes,
        "storeLoadNanos": snapshot.store_load_nanos,
        "storeLoadTimelineEntries": snapshot.store_load_timeline_entries,
        "storeLoadNodes": snapshot.store_load_nodes,
        "pinsValidationNanos": snapshot.pins_validation_nanos,
        "materializeNanos": snapshot.materialize_nanos,
        "artifactScanNanos": snapshot.artifact_scan_nanos,
        "redactionNanos": snapshot.redaction_nanos,
        "nodeExecutionNanos": snapshot.node_execution_nanos,
        "jobHandlingNanos": snapshot.job_handling_nanos,
        "stateProjectionNanos": snapshot.state_projection_nanos,
        "claimNanos": snapshot.claim_nanos,
        "persistNanos": snapshot.persist_nanos,
        "prepareNanos": snapshot.prepare_nanos,
        "nodeSpecNanos": snapshot.node_spec_nanos,
        "plannerSetupNanos": snapshot.planner_setup_nanos,
        "plannerRestoreNanos": snapshot.planner_restore_nanos,
        "heartbeatSetupNanos": snapshot.heartbeat_setup_nanos,
        "outputValidatorNanos": snapshot.output_validator_nanos,
        "finishNanos": snapshot.finish_nanos,
        "repeatEvalNanos": snapshot.repeat_eval_nanos,
        "persistSetupNanos": snapshot.persist_setup_nanos,
        "postCommitNanos": snapshot.post_commit_nanos,
        "claimReloadNanos": snapshot.claim_reload_nanos,
        "commitLoadNanos": snapshot.commit_load_nanos,
        "compileColdNanos": snapshot.compile_cold_nanos,
        "compileHitNanos": snapshot.compile_hit_nanos,
        "compileWaitNanos": snapshot.compile_wait_nanos,
        "nameLookups": snapshot.name_lookups,
        "memory": {
            "definitionsShared": snapshot.memory.definitions_shared,
            "dirtyEntries": snapshot.memory.dirty_entries,
            "workingSetAborts": snapshot.memory.working_set_aborts,
            "blobSerializedBytes": snapshot.memory.blob_serialized_bytes,
            "blobStoredBytes": snapshot.memory.blob_stored_bytes,
            "blobMaterializedBytes": snapshot.memory.blob_materialized_bytes,
            "memoryApplyNanos": snapshot.memory.memory_apply_nanos,
            "restoreDivergence": snapshot.memory.restore_divergence,
        },
    })
}

fn measurement(
    lane: &str,
    payload: &str,
    warmup: usize,
    iterations: usize,
    samples: &mut [u128],
    counters: &Value,
) -> Value {
    let elapsed = samples.iter().copied().sum::<u128>();
    let p50 = percentile(samples, 50);
    let p95 = percentile(samples, 95);
    let p99 = percentile(samples, 99);
    json!({
        "lane": lane,
        "payload": payload,
        "payloadBytes": 0,
        "warmupIterations": warmup,
        "measuredIterations": iterations,
        "repeatedCalls": 1,
        "boundary": "in-process runtime",
        "cacheState": "in-memory deterministic runtime; no external provider",
        "p50Nanos": p50,
        "p95Nanos": p95,
        "p99Nanos": p99,
        "throughputCallsPerSecond": if elapsed == 0 {
            Value::Null
        } else {
            json!(iterations as f64 / (elapsed as f64 / 1_000_000_000.0))
        },
        "providerIncluded": false,
        "startupIncluded": false,
        "counters": counters,
    })
}

#[expect(
    clippy::expect_used,
    reason = "This benchmark uses deterministic local workload inputs; failure indicates a defect in its benchmark fixture."
)]
async fn measure_admission(concurrency: usize, warmup: usize, iterations: usize) -> Value {
    let controller = AdmissionController::new(AdmissionConfig::fixed(concurrency))
        .expect("admission configuration");
    let cancellation = CancellationToken::new();
    for _ in 0..warmup {
        let permit = controller
            .acquire(&cancellation, ResourceRequest::default())
            .await
            .expect("warmup permit");
        drop(permit);
    }
    let mut samples = Vec::with_capacity(iterations);
    for _ in 0..iterations {
        let started = Instant::now();
        let mut tasks = Vec::with_capacity(concurrency);
        for _ in 0..concurrency {
            let controller = Arc::clone(&controller);
            let cancellation = cancellation.clone();
            tasks.push(tokio::spawn(async move {
                let permit = controller
                    .acquire(&cancellation, ResourceRequest::default())
                    .await
                    .expect("contended permit");
                black_box(&permit);
                drop(permit);
            }));
        }
        for task in tasks {
            task.await.expect("admission task");
        }
        samples.push(started.elapsed().as_nanos());
    }
    measurement(
        &format!("admission_contended_{concurrency}"),
        "fixed-concurrency",
        warmup,
        iterations,
        &mut samples,
        &json!({"concurrency": concurrency, "permits": concurrency * iterations}),
    )
}

#[expect(
    clippy::expect_used,
    reason = "This benchmark uses deterministic local workload inputs; failure indicates a defect in its benchmark fixture."
)]
async fn profile_lane(lane: &str, duration: Duration) {
    let deadline = Instant::now() + duration;
    let mut last_report = None;
    let mut operations = 0usize;
    match lane {
        lane if lane.starts_with("admission_contended_") => {
            let concurrency = lane
                .strip_prefix("admission_contended_")
                .and_then(|value| value.parse::<usize>().ok())
                .filter(|value| *value > 0)
                .unwrap_or_else(|| panic!("invalid admission profiling lane: {lane}"));
            let controller = AdmissionController::new(AdmissionConfig::fixed(concurrency))
                .expect("admission configuration");
            let cancellation = CancellationToken::new();
            while Instant::now() < deadline {
                let mut tasks = Vec::with_capacity(concurrency);
                for _ in 0..concurrency {
                    let controller = Arc::clone(&controller);
                    let cancellation = cancellation.clone();
                    tasks.push(tokio::spawn(async move {
                        let permit = controller
                            .acquire(&cancellation, ResourceRequest::default())
                            .await
                            .expect("contended permit");
                        black_box(&permit);
                        drop(permit);
                    }));
                }
                for task in tasks {
                    task.await.expect("admission task");
                }
                operations += 1;
                report_profile_progress(lane, operations, &mut last_report);
            }
        }
        _ => panic!("unsupported runtime profiling lane: {lane}"),
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    #[cfg(feature = "alloc-profile")]
    let _allocation_profiler = AllocationProfiler::start()?;

    let output = env::args()
        .skip_while(|arg| arg != "--output")
        .nth(1)
        .unwrap_or_else(|| "target/profiling/runtime-results.json".into());
    let warmup = env_usize("FLEKTOR_BENCH_WARMUP", 100);
    let iterations = env_usize("FLEKTOR_BENCH_ITERATIONS", 500);
    Metrics::reset_campaign_metrics();
    if let Some(lane) = env::var("FLEKTOR_BENCH_LANE")
        .ok()
        .and_then(|value| MicroLane::parse(&value))
    {
        let size = env_usize("FLEKTOR_BENCH_SIZE", lane.sizes()[0]);
        let micro_warmup = env_usize("FLEKTOR_BENCH_WARMUP", 3);
        let micro_iterations = env_usize("FLEKTOR_BENCH_ITERATIONS", 5);
        let result = measure_micro_lane(lane, size, micro_warmup, micro_iterations).await?;
        if let Some(parent) = Path::new(&output).parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }
        fs::write(&output, serde_json::to_vec_pretty(&result)?)?;
        println!("wrote {output}");
        return Ok(());
    }
    if matches!(env::var("FLEKTOR_PROFILE_STEADY_STATE").as_deref(), Ok("1")) {
        let lane = env::var("FLEKTOR_BENCH_LANE").unwrap_or_default();
        let duration = Duration::from_secs(
            u64::try_from(env_usize("FLEKTOR_PROFILE_WORKLOAD_SECONDS", 90)).unwrap_or(90),
        );
        profile_lane(&lane, duration).await;
        return Ok(());
    }

    let mut measurements = Vec::new();
    for concurrency in [1usize, 8, 32, 64] {
        let lane = format!("admission_contended_{concurrency}");
        if selected_lane(&lane) && selected_concurrency(concurrency) {
            measurements.push(measure_admission(concurrency, warmup, iterations).await);
        }
    }

    let result = json!({
        "schemaVersion": 3,
        "benchmark": "runtime-scheduling",
        "workloadRevision": WORKLOAD_REVISION,
        "iterations": iterations,
        "warmupIterations": warmup,
        "repeatedCalls": 1,
        "profile": env::var("FLEKTOR_BENCH_PROFILE").unwrap_or_else(|_| {
            if cfg!(debug_assertions) { "debug".into() } else { "release".into() }
        }),
        "featureSet": env::var("FLEKTOR_BENCH_FEATURES").unwrap_or_else(|_| "default".into()),
        "rustc": command_output("rustc", &["--version"]),
        "targetTriple": command_output("rustc", &["-vV"]).and_then(|value| {
            value
                .lines()
                .find_map(|line| line.strip_prefix("host: "))
                .map(str::to_owned)
        }),
        "git": {
            "commit": command_output("git", &["rev-parse", "HEAD"]),
            "dirty": command_output("git", &["status", "--porcelain"])
                .is_some_and(|status| !status.is_empty()),
        },
        "platform": {"os": env::consts::OS, "arch": env::consts::ARCH},
        "boundary": "in-process runtime",
        "providerIncluded": false,
        "campaignMetrics": metrics_json(),
        "measurements": measurements,
    });
    if let Some(parent) = Path::new(&output).parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }
    fs::write(&output, serde_json::to_vec_pretty(&result)?)?;
    println!("wrote {output}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::{
        MicroLane, command_output, env_usize, measure_admission, measure_micro_lane, measurement,
        metrics_json, percentile, profile_lane, report_profile_progress, selected_concurrency,
        selected_lane,
    };

    use serde_json::json;

    use std::time::Duration;

    #[test]
    fn percentile_is_deterministic_at_boundaries() {
        let mut samples = [10, 20, 30, 40];
        assert_eq!(percentile(&mut samples, 0), 10);
        assert_eq!(percentile(&mut samples, 50), 30);
        assert_eq!(percentile(&mut samples, 100), 40);
    }

    #[tokio::test]
    async fn benchmark_lanes_cover_admission_and_metadata_paths() {
        // Arrange
        let mut samples = vec![1_u128, 3, 2];
        let mut progress = None;

        // Act
        let default_size = env_usize("FLEKTOR_TEST_MISSING_VARIABLE", 3);
        let lane_selected = selected_lane("test");
        let concurrency_selected = selected_concurrency(1);
        let admission = measure_admission(1, 0, 1).await;
        let rendered = measurement("test", "payload", 0, 1, &mut samples, &json!({"ok": true}));
        let metrics = metrics_json();
        let command = command_output("rustc", &["--version"]);
        report_profile_progress("test", 1, &mut progress);
        profile_lane("admission_contended_1", Duration::ZERO).await;

        // Assert
        assert_eq!(default_size, 3);
        assert!(lane_selected);
        assert!(concurrency_selected);
        assert_eq!(admission["lane"], "admission_contended_1");
        assert_eq!(rendered["measuredIterations"], 1);
        assert!(metrics.is_object());
        assert!(command.is_some());
        assert!(progress.is_some());
    }

    #[tokio::test]
    async fn admission_measurements_honor_allowlisted_iteration_counts() {
        // Arrange
        let warmup = 2;
        let iterations = 3;

        // Act
        let result = measure_admission(1, warmup, iterations).await;

        // Assert
        assert_eq!(result["warmupIterations"], warmup);
        assert_eq!(result["measuredIterations"], iterations);
    }

    #[tokio::test]
    async fn metrics_emit_lane_uses_the_installed_recorder() {
        let result = measure_micro_lane(MicroLane::MetricsEmit, 1, 0, 1)
            .await
            .expect("metrics emit lane");
        assert_eq!(result["measurements"][0]["expected"]["operations"], 16_384);
    }

    #[tokio::test]
    async fn flow_control_release_lane_clears_the_seeded_leases() {
        let result = measure_micro_lane(MicroLane::FlowControlRelease, 100, 0, 1)
            .await
            .expect("flow-control release lane");
        assert_eq!(result["measurements"][0]["expected"]["records"], 100);
    }

    #[tokio::test]
    async fn entity_inbox_lane_runs_after_completed_commands() {
        let result = measure_micro_lane(MicroLane::EntityInbox, 100, 0, 1)
            .await
            .expect("entity inbox lane");
        assert_eq!(result["measurements"][0]["expected"]["terminal"], 100);
    }

    #[tokio::test]
    async fn broker_selection_lane_uses_the_expected_worker_and_task_size() {
        let result = measure_micro_lane(MicroLane::BrokerSelect, 1, 1, 2)
            .await
            .expect("broker selection lane");
        assert_eq!(
            result["measurements"][0]["expected"]["selectedWorker"],
            "worker-0000"
        );
        assert_eq!(result["measurements"][0]["payloadBytes"], 64 * 1024);
        assert_eq!(result["measurements"][0]["measuredIterations"], 2);
    }
}
