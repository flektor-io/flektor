//! Measures node and activation costs through the in-process runtime.

use std::env;
use std::error::Error;
use std::fs;
use std::hint::black_box;
use std::io::{Error as IoError, ErrorKind};
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use chrono::DateTime;
use flektor_contracts::domain::context::{ExecutionContext, ExecutionRef, NodeContext};
use flektor_contracts::domain::node::NodeDefinition;
use flektor_contracts::domain::state::{
    ExecutionView, FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot,
    NORMALIZED_SCHEMA_VERSION, NodeState, TimelineEntry, reconcile_incidents,
};
use flektor_contracts::domain::workflow::{
    EventCatalog, EventKind, EventSchema, WorkflowDocument, WorkflowStatus,
};
use flektor_contracts::ports::{
    EffectClass, EffectDeclaration, EventEnvelope, EventIngressRequest, EventIngressScope,
    TransitionDelta,
};
use flektor_contracts::telemetry::{CampaignMetricsSnapshot, Metrics};
use flektor_core::application::operators::BuiltinOperators;
use flektor_core::application::plan::Planner;
use flektor_core::application::validate::WorkflowDocumentIntoValidatedExt;
use flektor_host::host::{FlektorRuntime, WorkflowSource};
use flektor_runtime::internal::{SecretDelivery, resolve_input_for_attempt};
use flektor_sdk::plugins::operators::{
    ExecutionMode, FlektorRuntimeOperators, Operator, OperatorContext, OperatorError,
    OperatorInput, OperatorManifest, OperatorOutput,
};
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::runtime::Builder as RuntimeBuilder;
use tokio::task::yield_now;

#[cfg(feature = "alloc-profile")]
mod allocation_profile;

#[cfg(feature = "alloc-profile")]
use allocation_profile::AllocationProfiler;

const WORKLOAD_REVISION: &str = "activation-cost-perf00-v1";
const RETRY_OPERATOR_KIND: &str = "ACME.BENCHMARK:RETRY";
const MAX_RETRY_ATTEMPTS: usize = 10;
const EVENT_TYPE: &str = "benchmark.ready";
const WAIT_TIMEOUT: Duration = Duration::from_secs(30);
const ATTEMPT_BENCHMARK_STACK_BYTES: usize = 32 * 1024 * 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Lane {
    Chain,
    FanOut,
    Retry,
    Wait,
    ActivationBreakdown,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum MicroLane {
    TimelineGrowth,
    IncidentDerivation,
    TimelineMaterializeBorrowed,
    TimelineMaterializeOwned,
    AttemptMaterialization,
}

impl MicroLane {
    const TIMELINE_SIZES: [usize; 3] = [100, 1_000, 10_000];
    const ATTEMPT_SIZES: [usize; 3] = [128, 1_024, 8_192];

    fn parse(value: &str) -> Option<Self> {
        match value {
            "timeline_growth" => Some(Self::TimelineGrowth),
            "incident_derivation" => Some(Self::IncidentDerivation),
            "timeline_materialize_borrowed" => Some(Self::TimelineMaterializeBorrowed),
            "timeline_materialize_owned" => Some(Self::TimelineMaterializeOwned),
            "attempt_materialization" => Some(Self::AttemptMaterialization),
            _ => None,
        }
    }

    const fn name(self) -> &'static str {
        match self {
            Self::TimelineGrowth => "timeline_growth",
            Self::IncidentDerivation => "incident_derivation",
            Self::TimelineMaterializeBorrowed => "timeline_materialize_borrowed",
            Self::TimelineMaterializeOwned => "timeline_materialize_owned",
            Self::AttemptMaterialization => "attempt_materialization",
        }
    }

    const fn sizes(self) -> &'static [usize] {
        match self {
            Self::TimelineGrowth
            | Self::IncidentDerivation
            | Self::TimelineMaterializeBorrowed
            | Self::TimelineMaterializeOwned => &Self::TIMELINE_SIZES,
            Self::AttemptMaterialization => &Self::ATTEMPT_SIZES,
        }
    }
}

enum MicroOperation {
    Timeline(ExecutionView, TimelineEntry),
    Incidents(ExecutionView),
    Materialize {
        before: Vec<ExecutionView>,
        delta: TransitionDelta,
        owned: bool,
    },
    Attempt {
        planner: Planner,
        node: Arc<NodeDefinition>,
        delivery: SecretDelivery,
        context: NodeContext,
    },
}

struct MicroWorkload {
    size: usize,
    operation: MicroOperation,
    expected: Value,
    digest: String,
}

impl MicroWorkload {
    #[cfg(test)]
    fn new(lane: MicroLane, size: usize) -> Result<Self, Box<dyn Error>> {
        Self::new_with_repetitions(lane, size, 1)
    }

    fn new_with_repetitions(
        lane: MicroLane,
        size: usize,
        repetitions: usize,
    ) -> Result<Self, Box<dyn Error>> {
        let (operation, expected, input) = match lane {
            MicroLane::TimelineGrowth => {
                let view = execution_view(size)?;
                let entry = TimelineEntry {
                    kind: EventKind::NodeStarted,
                    node_id: "benchmark-node".into(),
                    at: DateTime::parse_from_rfc3339("2026-11-15T00:00:00Z")?.to_utc(),
                    ..TimelineEntry::default()
                };
                (
                    MicroOperation::Timeline(view, entry),
                    json!({"deltaEntries": 1, "timelineEntries": size + 1}),
                    json!({"timelineEntries": size, "operation": "snapshot_clone_push_delta"}),
                )
            }
            MicroLane::IncidentDerivation => {
                let view = execution_view(size)?;
                (
                    MicroOperation::Incidents(view),
                    json!({"incidents": 0, "timelineEntries": size}),
                    json!({"timelineEntries": size, "operation": "incident_reconcile"}),
                )
            }
            MicroLane::TimelineMaterializeBorrowed | MicroLane::TimelineMaterializeOwned => {
                let before = execution_view(size)?;
                let mut after = before.clone();
                after.revision = before.revision.saturating_add(1);
                after.timeline_mut().push(TimelineEntry {
                    kind: EventKind::NodeStarted,
                    node_id: "benchmark-node".into(),
                    at: DateTime::parse_from_rfc3339("2026-11-15T00:00:00Z")?.to_utc(),
                    ..TimelineEntry::default()
                });
                let delta = TransitionDelta::from_transition(
                    &before,
                    &after,
                    "benchmark-materialize-transition",
                    before.execution.clone(),
                    None,
                    None,
                    None,
                )?;
                let before_views = (0..repetitions)
                    .map(|_| execution_view(size))
                    .collect::<Result<Vec<_>, _>>()?;
                (
                    MicroOperation::Materialize {
                        before: before_views,
                        delta,
                        owned: lane == MicroLane::TimelineMaterializeOwned,
                    },
                    json!({"revision": before.revision + 1, "timelineEntries": size + 1}),
                    json!({
                        "timelineEntries": size,
                        "operation": lane.name(),
                        "workloadRevision": "transition-materialize-perf02-v1"
                    }),
                )
            }
            MicroLane::AttemptMaterialization => {
                let value = json!({
                    "api_version": "1.0.0",
                    "workflow": {"id": "attempt-materialization", "entry": ["node-0"]},
                    "nodes": (0..size).map(|index| json!({
                        "id": format!("node-{index}"),
                        "operation": "mapping",
                        "input": {"value": index}
                    })).collect::<Vec<_>>(),
                    "edges": (1..size).map(|index| json!({
                        "from": format!("node-{}", index - 1),
                        "to": format!("node-{index}")
                    })).collect::<Vec<_>>()
                });
                let document = WorkflowDocument::from_json_str(&value.to_string())?;
                let registry = BuiltinOperators::with_builtins()?;
                let validated = document.into_validated(&registry).map_err(|_| {
                    IoError::other("attempt-materialization benchmark workflow is invalid")
                })?;
                let node =
                    Arc::new(validated.document().nodes.last().cloned().ok_or_else(|| {
                        IoError::other("attempt-materialization node is missing")
                    })?);
                let mut context = NodeContext::new();
                context.execution.execution = ExecutionRef::new("benchmark-execution", "run-0")?;
                context.execution.invocation_id = "benchmark-invocation".into();
                let mut planner = Planner::new(&validated, Default::default(), Default::default())?;
                planner.set_execution_context(context.execution.clone());
                (
                    MicroOperation::Attempt {
                        planner,
                        node,
                        delivery: SecretDelivery::default(),
                        context,
                    },
                    json!({"value": size - 1}),
                    json!({"nodes": size, "target": format!("node-{}", size - 1)}),
                )
            }
        };
        let digest = format!(
            "sha256:{}",
            hex::encode(Sha256::digest(serde_json::to_vec(&json!({
                "workloadRevision": WORKLOAD_REVISION,
                "input": input
            }))?))
        );
        Ok(Self {
            size,
            operation,
            expected,
            digest,
        })
    }

    async fn execute(&mut self) -> Result<Value, Box<dyn Error>> {
        match &mut self.operation {
            MicroOperation::Timeline(before, entry) => {
                let mut after = before.clone();
                after.revision = before.revision.saturating_add(1);
                after.metadata.now = Some(entry.at);
                after.timeline_mut().push(entry.clone());
                let delta = TransitionDelta::from_transition(
                    before,
                    &after,
                    "benchmark-timeline-transition",
                    before.execution.clone(),
                    None,
                    None,
                    None,
                )?;
                Ok(json!({
                    "deltaEntries": delta.timeline_append.len(),
                    "timelineEntries": after.timeline.len()
                }))
            }
            MicroOperation::Incidents(view) => {
                let incidents = if view.timeline.has_incident_candidates() {
                    reconcile_incidents(
                        &view.execution.execution_id,
                        "benchmark-invocation",
                        &view.timeline,
                        &view.nodes,
                        &[],
                        view.revision.max(0) as u64,
                    )?
                } else {
                    Vec::new()
                };
                Ok(json!({"incidents": incidents.len(), "timelineEntries": view.timeline.len()}))
            }
            MicroOperation::Materialize {
                before,
                delta,
                owned,
            } => {
                let before = before
                    .pop()
                    .ok_or_else(|| IoError::other("materialize benchmark inputs are exhausted"))?;
                let view = if *owned {
                    delta.materialize_owned(before)?
                } else {
                    delta.materialize(&before)?
                };
                Ok(json!({"revision": view.revision, "timelineEntries": view.timeline.len()}))
            }
            MicroOperation::Attempt {
                planner,
                node,
                delivery,
                context,
            } => {
                let input =
                    resolve_input_for_attempt(planner, node, delivery, None, context).await?;
                Ok(Value::Object(input.values))
            }
        }
    }
}

fn execution_view(timeline_size: usize) -> Result<ExecutionView, Box<dyn Error>> {
    let snapshot = serde_json::to_value(FeatureDecisionSnapshot::empty())?;
    let mut metadata = serde_json::to_value(ExecutionContext::default())?;
    metadata["now"] = json!("2026-11-15T00:00:00Z");
    let mut view: ExecutionView = serde_json::from_value(json!({
        "schema_version": NORMALIZED_SCHEMA_VERSION,
        "execution": {"executionId": "benchmark-execution", "runId": "run-0"},
        "event": {},
        "context": {},
        "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
        "feature_decision_snapshot": snapshot,
        "metadata": metadata,
        "state": {},
        "status": "running",
        "revision": 1,
        "pending_invocations": {}
    }))?;
    let at = DateTime::parse_from_rfc3339("2026-11-15T00:00:00Z")?.to_utc();
    for index in 0..timeline_size {
        view.timeline_mut().push(TimelineEntry {
            kind: EventKind::NodeStarted,
            node_id: format!("node-{index}"),
            scheduling_batch_index: i32::try_from(index).unwrap_or(i32::MAX),
            at,
            ..TimelineEntry::default()
        });
    }
    Ok(view)
}

async fn run_micro_lane(lane: MicroLane, size: usize) -> Result<Value, Box<dyn Error>> {
    let warmup = BenchmarkCommand::environment_usize("FLEKTOR_BENCH_WARMUP", 3);
    let iterations = BenchmarkCommand::environment_usize("FLEKTOR_BENCH_ITERATIONS", 5);
    let mut workload = MicroWorkload::new_with_repetitions(lane, size, warmup + iterations + 1)?;
    let initial = workload.execute().await?;
    if initial != workload.expected {
        return Err(
            IoError::other("activation benchmark expected result changed before warmup").into(),
        );
    }
    for _ in 0..warmup {
        let actual = workload.execute().await?;
        if actual != workload.expected {
            return Err(IoError::other("activation benchmark warmup result changed").into());
        }
        black_box(actual);
    }
    let mut samples = Vec::with_capacity(iterations);
    for _ in 0..iterations {
        let started = Instant::now();
        let actual = workload.execute().await?;
        if actual != workload.expected {
            return Err(IoError::other("activation benchmark result changed").into());
        }
        black_box(actual);
        samples.push(started.elapsed().as_nanos());
    }
    samples.sort_unstable();
    let elapsed = samples.iter().copied().sum::<u128>();
    let output_bytes = serde_json::to_vec(&workload.expected)?.len();
    Ok(json!({
        "schemaVersion": 3,
        "benchmark": "runtime-node-cost",
        "workloadRevision": WORKLOAD_REVISION,
        "digest": workload.digest.clone(),
        "profile": env::var("FLEKTOR_BENCH_PROFILE").unwrap_or_else(|_| if cfg!(debug_assertions) { "debug".into() } else { "release".into() }),
        "featureSet": env::var("FLEKTOR_BENCH_FEATURES").unwrap_or_else(|_| "campaign-metrics".into()),
        "rustc": command_output("rustc", &["--version"]),
        "targetTriple": command_output("rustc", &["-vV"]).and_then(|value| value.lines().find_map(|line| line.strip_prefix("host: ")).map(str::to_owned)),
        "git": {
            "commit": command_output("git", &["rev-parse", "HEAD"]),
            "dirty": command_output("git", &["status", "--porcelain"]).is_some_and(|status| !status.is_empty())
        },
        "platform": {"os": env::consts::OS, "arch": env::consts::ARCH},
        "executionThreadStackBytes": if lane == MicroLane::AttemptMaterialization {
            Some(ATTEMPT_BENCHMARK_STACK_BYTES)
        } else {
            None
        },
        "measurements": [{
            "lane": lane.name(),
            "size": workload.size,
            "sizeUnit": if lane == MicroLane::AttemptMaterialization { "nodes" } else { "timelineEntries" },
            "payloadBytes": 0,
            "outputBytes": output_bytes,
            "cacheState": "prepared in-memory planner and runtime fixtures",
            "digest": workload.digest,
            "expected": workload.expected,
            "warmupIterations": warmup,
            "measuredIterations": iterations,
            "p50Nanos": samples[(samples.len() - 1) * 50 / 100],
            "p95Nanos": samples[((samples.len() - 1) * 95).div_ceil(100)],
            "p99Nanos": samples[((samples.len() - 1) * 99).div_ceil(100)],
            "throughputCallsPerSecond": if elapsed == 0 { Value::Null } else { json!(iterations as f64 / (elapsed as f64 / 1_000_000_000.0)) },
            "providerIncluded": false,
            "startupIncluded": false,
            "boundary": "in-process runtime internals",
            "counters": {"size": workload.size, "operations": iterations}
        }]
    }))
}

fn run_micro_lane_with_expanded_stack(
    lane: MicroLane,
    size: usize,
) -> Result<Value, Box<dyn Error>> {
    let result = thread::Builder::new()
        .name("activation-attempt-benchmark".into())
        .stack_size(ATTEMPT_BENCHMARK_STACK_BYTES)
        .spawn(move || {
            let runtime = RuntimeBuilder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|error| error.to_string())?;
            runtime
                .block_on(run_micro_lane(lane, size))
                .map_err(|error| error.to_string())
        })?
        .join()
        .map_err(|_| IoError::other("activation benchmark thread panicked"))?;
    result.map_err(|error| Box::new(IoError::other(error)) as Box<dyn Error>)
}

fn command_output(program: &str, args: &[&str]) -> Option<String> {
    let output = Command::new(program).args(args).output().ok()?;
    if !output.status.success() {
        return None;
    }
    let value = String::from_utf8(output.stdout).ok()?.trim().to_owned();
    (!value.is_empty()).then_some(value)
}

impl Lane {
    fn parse(value: &str) -> Result<Self, IoError> {
        match value {
            "chain_execution" => Ok(Self::Chain),
            "fan_out_execution" => Ok(Self::FanOut),
            "retry_execution" => Ok(Self::Retry),
            "wait_execution" => Ok(Self::Wait),
            "activation_breakdown" => Ok(Self::ActivationBreakdown),
            other => Err(IoError::new(
                ErrorKind::InvalidInput,
                format!("unsupported lane: {other}"),
            )),
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Chain => "chain_execution",
            Self::FanOut => "fan_out_execution",
            Self::Retry => "retry_execution",
            Self::Wait => "wait_execution",
            Self::ActivationBreakdown => "activation_breakdown",
        }
    }

    fn activation_count(self, size: usize) -> usize {
        match self {
            Self::Chain | Self::Wait | Self::ActivationBreakdown => size + 1,
            Self::Retry => size.div_ceil(MAX_RETRY_ATTEMPTS),
            Self::FanOut => size + 2,
        }
    }

    fn attempts_for(self, node: &NodeState) -> usize {
        match self {
            Self::Retry => node.attempt_history.len(),
            Self::Chain | Self::FanOut | Self::Wait | Self::ActivationBreakdown => {
                usize::try_from(node.attempts.max(0)).unwrap_or_default() + 1
            }
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RetryInput {
    fail_attempts: u32,
    answer: usize,
}

#[derive(Clone, Debug, Serialize)]
struct RetryOutput {
    answer: usize,
}

struct RetryFixture;

impl Operator for RetryFixture {
    const KIND: &'static str = RETRY_OPERATOR_KIND;
    type Input = RetryInput;
    type Output = RetryOutput;

    fn manifest() -> OperatorManifest {
        let mut manifest = OperatorManifest::default();
        manifest.kind = Self::KIND.into();
        manifest.version = 1;
        manifest.execution_modes = vec![ExecutionMode::Embedded];
        manifest.compatible_backends = vec!["embedded".into()];
        manifest.input_schema = json!({
            "type": "object",
            "properties": {
                "failAttempts": {"type": "integer", "minimum": 0},
                "answer": {"type": "integer", "minimum": 0}
            },
            "required": ["failAttempts", "answer"]
        });
        manifest.output_schema = json!({"type": "object"});
        manifest.effect = Some(EffectDeclaration::fixed(EffectClass::Pure));
        manifest
    }

    fn execute<'a>(
        &'a self,
        input: OperatorInput<Self::Input>,
        context: OperatorContext,
    ) -> BoxFuture<'a, Result<OperatorOutput<Self::Output>, OperatorError>> {
        Box::pin(async move {
            if context.attempt <= input.value.fail_attempts {
                let mut error = OperatorError::invalid_input("deterministic retry fixture");
                error.code = "benchmark_retry".into();
                error.retryable = true;
                return Err(error);
            }
            Ok(OperatorOutput::new(RetryOutput {
                answer: input.value.answer,
            }))
        })
    }
}

struct WorkflowGraph {
    lane: Lane,
    size: usize,
    id: String,
}

impl WorkflowGraph {
    fn new(lane: Lane, size: usize) -> Self {
        Self {
            lane,
            size,
            id: format!("activation-cost-{}-{size}", lane.name()),
        }
    }

    fn document(&self) -> Result<Value, Box<dyn Error>> {
        match self.lane {
            Lane::Chain | Lane::ActivationBreakdown => Ok(self.chain()),
            Lane::FanOut => Ok(self.fan_out()),
            Lane::Retry => Ok(self.retry()),
            Lane::Wait => self.wait(),
        }
    }

    fn chain(&self) -> Value {
        let mut nodes = Vec::with_capacity(self.size + 1);
        let mut edges = Vec::with_capacity(self.size);
        for index in 0..self.size {
            let id = format!("node-{index}");
            nodes.push(json!({"id": id, "operation": "mapping", "input": {"value": index}}));
            if index > 0 {
                edges.push(json!({"from": format!("node-{}", index - 1), "to": id}));
            }
        }
        nodes.push(Self::end_node(self.size));
        if self.size > 0 {
            edges.push(json!({"from": format!("node-{}", self.size - 1), "to": "finish"}));
        }
        json!({
            "api_version": "1.0.0",
            "workflow": {"id": self.id, "entry": ["node-0"]},
            "nodes": nodes,
            "edges": edges
        })
    }

    fn fan_out(&self) -> Value {
        let mut nodes = Vec::with_capacity(self.size + 2);
        let mut edges = Vec::with_capacity(self.size * 2);
        nodes.push(json!({"id": "start", "operation": "mapping", "input": {}}));
        for index in 0..self.size {
            let id = format!("branch-{index}");
            nodes.push(json!({"id": id, "operation": "mapping", "input": {"value": index}}));
            edges.push(json!({"from": "start", "to": id}));
            edges.push(json!({"from": id, "to": "finish"}));
        }
        nodes.push(Self::end_node(self.size));
        json!({
            "api_version": "1.0.0",
            "workflow": {"id": self.id, "entry": ["start"]},
            "nodes": nodes,
            "edges": edges
        })
    }

    fn retry(&self) -> Value {
        let node_count = self.lane.activation_count(self.size);
        let mut nodes = Vec::with_capacity(node_count);
        let mut entries = Vec::with_capacity(node_count);
        let mut remaining_attempts = self.size;
        for index in 0..node_count {
            let attempts = remaining_attempts.min(MAX_RETRY_ATTEMPTS);
            remaining_attempts -= attempts;
            let id = format!("retry-{index}");
            entries.push(id.clone());
            nodes.push(json!({
                "id": id,
                "operation": RETRY_OPERATOR_KIND,
                "input": {"failAttempts": attempts - 1, "answer": self.size},
                "policies": {
                    "retries": {
                        "max_attempts": attempts,
                        "backoff_ms": 0
                    }
                }
            }));
        }
        json!({
            "api_version": "1.0.0",
            "workflow": {"id": self.id, "entry": entries},
            "nodes": nodes,
            "edges": []
        })
    }

    fn wait(&self) -> Result<Value, Box<dyn Error>> {
        let mut nodes = Vec::with_capacity(self.size + 1);
        let mut edges = Vec::with_capacity(self.size);
        for index in 0..self.size {
            let id = format!("wait-{index}");
            nodes.push(json!({
                "id": id,
                "operation": "wait_event",
                "input": {
                    "eventName": EVENT_TYPE,
                    "correlationKey": "@execution.id",
                    "timeoutMs": 30000,
                    "onTimeout": "fail"
                }
            }));
            if index > 0 {
                edges.push(json!({"from": format!("wait-{}", index - 1), "to": id}));
            }
        }
        let mut catalog = EventCatalog::new("1");
        catalog.insert(EVENT_TYPE, EventSchema::new(json!({"type": "object"}))?)?;
        let event_catalog = catalog.snapshot()?;
        nodes.push(Self::end_node(self.size));
        if self.size > 0 {
            edges.push(json!({"from": format!("wait-{}", self.size - 1), "to": "finish"}));
        }
        Ok(json!({
            "api_version": "1.0.0",
            "event_catalog": event_catalog,
            "workflow": {"id": self.id, "entry": ["wait-0"]},
            "nodes": nodes,
            "edges": edges
        }))
    }

    fn end_node(answer: usize) -> Value {
        json!({"id": "finish", "operation": "end", "input": {"answer": answer}})
    }
}

struct LaneRunner {
    runtime: FlektorRuntime,
    graph: WorkflowGraph,
    digest: String,
    warmup: usize,
    iterations: usize,
    run_sequence: usize,
}

impl LaneRunner {
    fn new(lane: Lane, size: usize) -> Result<Self, Box<dyn Error>> {
        let mut runtime = FlektorRuntime::in_memory()?;
        if lane == Lane::Retry {
            runtime
                .register_operator(RetryFixture)
                .map_err(|error| IoError::other(error.message))?;
        }
        let graph = WorkflowGraph::new(lane, size);
        let digest = runtime.register(WorkflowSource::Json(graph.document()?.to_string()))?;
        runtime.serve()?;
        Ok(Self {
            runtime,
            graph,
            digest,
            warmup: BenchmarkCommand::environment_usize("FLEKTOR_BENCH_WARMUP", 3),
            iterations: BenchmarkCommand::environment_usize("FLEKTOR_BENCH_ITERATIONS", 5),
            run_sequence: 0,
        })
    }

    async fn run_once(&mut self) -> Result<(u128, usize), Box<dyn Error>> {
        let run_sequence = self.run_sequence;
        self.run_sequence += 1;
        let started = Instant::now();
        let handle = self
            .runtime
            .start_durable(
                &self.graph.id,
                json!({"benchmarkRun": run_sequence}),
                json!({}),
            )
            .await?;
        let execution = handle
            .execution
            .as_ref()
            .ok_or_else(|| IoError::other("durable start did not return an execution reference"))?;
        if self.graph.lane == Lane::Wait {
            self.wake_waits(execution).await?;
        }
        let view = self.await_terminal(execution).await?;
        if view.status != WorkflowStatus::Succeeded {
            return Err(
                IoError::other(format!("workflow ended with status {}", view.status)).into(),
            );
        }
        let result_node = if self.graph.lane == Lane::Retry {
            format!(
                "retry-{}",
                self.graph.lane.activation_count(self.graph.size) - 1
            )
        } else {
            "finish".to_owned()
        };
        let answer = view
            .nodes
            .get(&result_node)
            .and_then(|node| node.output.get("answer"))
            .and_then(Value::as_u64)
            .and_then(|value| usize::try_from(value).ok());
        if answer != Some(self.graph.size) {
            return Err(IoError::other(format!(
                "workflow returned {answer:?}, expected {}",
                self.graph.size
            ))
            .into());
        }
        let attempts = view
            .nodes
            .values()
            .map(|node| self.graph.lane.attempts_for(node))
            .sum();
        Ok((started.elapsed().as_nanos(), attempts))
    }

    async fn await_terminal(
        &self,
        execution: &ExecutionRef,
    ) -> Result<ExecutionView, Box<dyn Error>> {
        let deadline = Instant::now() + self.timeout_for_workload();
        let reader = self.runtime.read_handle();
        loop {
            if let Some(view) = reader.load_execution(execution).await?
                && view.status.is_terminal()
            {
                return Ok(view);
            }
            if Instant::now() >= deadline {
                return Err(IoError::new(
                    ErrorKind::TimedOut,
                    "workflow did not reach a terminal state",
                )
                .into());
            }
            yield_now().await;
        }
    }

    async fn wake_waits(&self, execution: &ExecutionRef) -> Result<(), Box<dyn Error>> {
        let deadline = Instant::now() + self.timeout_for_workload();
        let mut published = 0usize;
        while published < self.graph.size {
            if Instant::now() >= deadline {
                return Err(
                    IoError::new(ErrorKind::TimedOut, "workflow wait was not registered").into(),
                );
            }
            let open_waits = self.runtime.list_open_waits(execution).await?;
            if !open_waits.is_empty() {
                let wait_node = open_waits.first().map(|wait| wait.node.clone());
                let event = EventEnvelope {
                    event_type: open_waits
                        .first()
                        .map_or_else(|| EVENT_TYPE.into(), |wait| wait.event.clone()),
                    event_id: format!("activation-cost-{}-{published}", execution.execution_id),
                    correlation_key: open_waits
                        .first()
                        .map_or_else(|| "activation-cost".into(), |wait| wait.correlation.clone()),
                    ..EventEnvelope::default()
                };
                self.runtime
                    .publish_event(EventIngressRequest {
                        scope: EventIngressScope::default(),
                        event,
                        target_execution: None,
                        target_node: None,
                        source_identity: None,
                        event_catalog_digest: None,
                    })
                    .await?;
                published += 1;
                while wait_node.is_some()
                    && self
                        .runtime
                        .list_open_waits(execution)
                        .await?
                        .iter()
                        .any(|wait| Some(&wait.node) == wait_node.as_ref())
                {
                    if Instant::now() >= deadline {
                        return Err(IoError::new(
                            ErrorKind::TimedOut,
                            "workflow wait did not wake",
                        )
                        .into());
                    }
                    yield_now().await;
                }
            } else {
                let reader = self.runtime.read_handle();
                if let Some(view) = reader.load_execution(execution).await?
                    && view.status.is_terminal()
                {
                    return Err(IoError::other(format!(
                        "workflow reached terminal status {} before all waits were published; published {published} of {}; termination error: {:?}; nodes: {:?}",
                        view.status,
                        self.graph.size,
                        "<redacted>",
                        "<redacted>"
                    ))
                    .into());
                }
                yield_now().await;
            }
        }
        if published != self.graph.size {
            return Err(IoError::other(format!(
                "woke {published} waits, expected {}",
                self.graph.size
            ))
            .into());
        }
        Ok(())
    }

    fn timeout_for_workload(&self) -> Duration {
        let scale = u32::try_from(self.graph.size.div_ceil(100).max(1)).unwrap_or(u32::MAX);
        WAIT_TIMEOUT.saturating_mul(scale)
    }

    async fn measure(&mut self) -> Result<Value, Box<dyn Error>> {
        let payload_bytes = serde_json::to_vec(&self.graph.document()?)?.len();
        let fresh_runtime_per_sample = self.fresh_runtime_per_sample();
        for _ in 0..self.warmup {
            Metrics::reset_campaign_metrics();
            black_box(self.run_once().await?);
            if fresh_runtime_per_sample {
                self.restart_runtime().await?;
            }
        }
        let mut samples = BenchmarkSamples::with_capacity(self.iterations);
        let mut attempts = 0usize;
        let mut phases = PhaseTimes::default();
        let mut readiness = ReadinessTotals::default();
        for iteration in 0..self.iterations {
            Metrics::reset_campaign_metrics();
            let (elapsed, count) = self.run_once().await?;
            samples.push(elapsed);
            attempts += count;
            let campaign = Metrics::campaign_metrics();
            readiness.accumulate(&campaign);
            phases.accumulate(&campaign);
            if fresh_runtime_per_sample && iteration + 1 < self.iterations {
                self.restart_runtime().await?;
            }
        }
        let activation_count = u64::try_from(self.graph.lane.activation_count(self.graph.size))?;
        let phase_nanos = phases.average(u64::try_from(self.iterations)?);
        let per_activation = phase_nanos.divide(activation_count);
        let readiness = readiness.average(u64::try_from(self.iterations)?);
        Ok(json!({
            "lane": self.graph.lane.name(),
            "size": self.graph.size,
            "sizeUnit": match self.graph.lane {
                Lane::Chain | Lane::ActivationBreakdown => "nodes",
                Lane::FanOut => "branches",
                Lane::Retry => "attempts",
                Lane::Wait => "waits",
            },
            "payloadBytes": payload_bytes,
            "outputBytes": 0,
            "cacheState": if fresh_runtime_per_sample {
                "fresh in-memory volatile runtime per sample; prepared workflow definition"
            } else {
                "in-memory volatile runtime and prepared workflow definition"
            },
            "freshRuntimePerSample": fresh_runtime_per_sample,
            "digest": self.digest.clone(),
            "warmupIterations": self.warmup,
            "measuredIterations": self.iterations,
            "p50Nanos": samples.percentile(50),
            "p95Nanos": samples.percentile(95),
            "p99Nanos": samples.percentile(99),
            "p50PerActivationNanos": samples.percentile(50) / activation_count as u128,
            "phaseNanos": phase_nanos.as_json(),
            "perActivationNanos": per_activation.as_json(),
            "totalPerActivationNanos": per_activation.total(),
            "throughputExecutionsPerSecond": samples.throughput(),
            "throughputCallsPerSecond": samples.throughput(),
            "providerIncluded": false,
            "startupIncluded": false,
            "boundary": "in-process volatile runtime; deterministic local workload",
            "counters": {
                "nodes": self.graph.lane.activation_count(self.graph.size),
                "attempts": attempts / self.iterations,
                "activations": activation_count,
                "readinessCandidates": readiness.candidates,
                "readinessEdges": readiness.edges,
                "readinessIndexBuilds": readiness.index_builds
            }
        }))
    }

    async fn close(&mut self) -> Result<(), Box<dyn Error>> {
        self.runtime.shutdown(Duration::from_secs(5)).await?;
        Ok(())
    }

    fn fresh_runtime_per_sample(&self) -> bool {
        self.graph.lane == Lane::Chain && self.graph.size >= 4_096
    }

    async fn restart_runtime(&mut self) -> Result<(), Box<dyn Error>> {
        self.runtime.shutdown(Duration::from_secs(5)).await?;
        let mut runtime = FlektorRuntime::in_memory()?;
        if self.graph.lane == Lane::Retry {
            runtime
                .register_operator(RetryFixture)
                .map_err(|error| IoError::other(error.message))?;
        }
        self.digest = runtime.register(WorkflowSource::Json(self.graph.document()?.to_string()))?;
        runtime.serve()?;
        self.runtime = runtime;
        self.run_sequence = 0;
        Ok(())
    }
}

/// Readiness work per execution, averaged over the measured iterations.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct ReadinessTotals {
    candidates: u64,
    edges: u64,
    index_builds: u64,
}

impl ReadinessTotals {
    fn accumulate(&mut self, snapshot: &CampaignMetricsSnapshot) {
        self.candidates = self
            .candidates
            .saturating_add(snapshot.readiness_candidates);
        self.edges = self.edges.saturating_add(snapshot.readiness_edges);
        self.index_builds = self
            .index_builds
            .saturating_add(snapshot.readiness_index_builds);
    }

    fn average(self, iterations: u64) -> Self {
        Self {
            candidates: self.candidates / iterations,
            edges: self.edges / iterations,
            index_builds: self.index_builds / iterations,
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct PhaseTimes {
    state_projection: u64,
    planner_restore: u64,
    node_spec: u64,
    persist: u64,
}

impl PhaseTimes {
    fn accumulate(&mut self, snapshot: &CampaignMetricsSnapshot) {
        self.state_projection = self
            .state_projection
            .saturating_add(snapshot.state_projection_nanos);
        self.planner_restore = self
            .planner_restore
            .saturating_add(snapshot.planner_restore_nanos);
        self.node_spec = self.node_spec.saturating_add(snapshot.node_spec_nanos);
        self.persist = self.persist.saturating_add(snapshot.persist_nanos);
    }

    fn average(self, iterations: u64) -> Self {
        Self {
            state_projection: self.state_projection / iterations,
            planner_restore: self.planner_restore / iterations,
            node_spec: self.node_spec / iterations,
            persist: self.persist / iterations,
        }
    }

    fn divide(self, activations: u64) -> Self {
        Self {
            state_projection: self.state_projection / activations,
            planner_restore: self.planner_restore / activations,
            node_spec: self.node_spec / activations,
            persist: self.persist / activations,
        }
    }

    fn total(self) -> u64 {
        self.state_projection
            .saturating_add(self.planner_restore)
            .saturating_add(self.node_spec)
            .saturating_add(self.persist)
    }

    fn as_json(self) -> Value {
        json!({
            "stateProjection": self.state_projection,
            "plannerRestore": self.planner_restore,
            "nodeSpec": self.node_spec,
            "persist": self.persist
        })
    }
}

struct BenchmarkSamples(Vec<u128>);

impl BenchmarkSamples {
    fn with_capacity(size: usize) -> Self {
        Self(Vec::with_capacity(size))
    }

    fn push(&mut self, value: u128) {
        self.0.push(value);
    }

    fn percentile(&self, percentile: usize) -> u128 {
        let mut values = self.0.clone();
        values.sort_unstable();
        values[((values.len() - 1) * percentile).div_ceil(100)]
    }

    fn throughput(&self) -> Value {
        let total = self.0.iter().copied().sum::<u128>();
        if total == 0 {
            Value::Null
        } else {
            json!(self.0.len() as f64 / (total as f64 / 1_000_000_000.0))
        }
    }
}

struct BenchmarkCommand {
    output: String,
    lane: Lane,
    size: usize,
    warmup: usize,
    iterations: usize,
}

impl BenchmarkCommand {
    fn from_environment() -> Result<Self, Box<dyn Error>> {
        let output = env::args()
            .skip_while(|argument| argument != "--output")
            .nth(1)
            .unwrap_or_else(|| "target/profiling/activation-cost-results.json".into());
        let lane = Lane::parse(&env::var("FLEKTOR_BENCH_LANE").unwrap_or_default())?;
        Ok(Self {
            output,
            lane,
            size: Self::environment_usize("FLEKTOR_BENCH_SIZE", 1),
            warmup: Self::environment_usize("FLEKTOR_BENCH_WARMUP", 3),
            iterations: Self::environment_usize("FLEKTOR_BENCH_ITERATIONS", 5),
        })
    }

    fn environment_usize(name: &str, default: usize) -> usize {
        env::var(name)
            .ok()
            .and_then(|value| value.parse().ok())
            .filter(|value| *value > 0)
            .unwrap_or(default)
    }

    async fn run(self) -> Result<(), Box<dyn Error>> {
        let mut runner = LaneRunner::new(self.lane, self.size)?;
        runner.warmup = self.warmup;
        runner.iterations = self.iterations;
        let measurement = runner.measure().await;
        let close = runner.close().await;
        let measurement = measurement?;
        close?;
        let result = json!({
            "schemaVersion": 3,
            "benchmark": "runtime-node-cost",
            "workloadRevision": WORKLOAD_REVISION,
            "profile": env::var("FLEKTOR_BENCH_PROFILE").unwrap_or_else(|_| "release".into()),
            "iterations": self.iterations,
            "warmupIterations": self.warmup,
            "featureSet": env::var("FLEKTOR_BENCH_FEATURES").unwrap_or_else(|_| "[]".into()),
            "digest": runner.digest,
            "rustc": command_output("rustc", &["--version"]),
            "targetTriple": command_output("rustc", &["-vV"]).and_then(|value| {
                value.lines().find_map(|line| line.strip_prefix("host: ")).map(str::to_owned)
            }),
            "git": {
                "commit": command_output("git", &["rev-parse", "HEAD"]),
                "dirty": command_output("git", &["status", "--porcelain"])
                    .is_some_and(|status| !status.is_empty()),
            },
            "platform": {"os": env::consts::OS, "arch": env::consts::ARCH},
            "measurements": [measurement]
        });
        let path = Path::new(&self.output);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(path, serde_json::to_vec_pretty(&result)?)?;
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    #[cfg(feature = "alloc-profile")]
    let _allocation_profiler = AllocationProfiler::start()?;

    if let Some(lane) = env::var("FLEKTOR_BENCH_LANE")
        .ok()
        .and_then(|value| MicroLane::parse(&value))
    {
        let size = BenchmarkCommand::environment_usize("FLEKTOR_BENCH_SIZE", lane.sizes()[0]);
        let output = env::args()
            .skip_while(|argument| argument != "--output")
            .nth(1)
            .unwrap_or_else(|| "target/profiling/activation-cost-results.json".into());
        let result = if lane == MicroLane::AttemptMaterialization {
            run_micro_lane_with_expanded_stack(lane, size)?
        } else {
            run_micro_lane(lane, size).await?
        };
        let path = Path::new(&output);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(path, serde_json::to_vec_pretty(&result)?)?;
        println!("wrote {output}");
        return Ok(());
    }
    BenchmarkCommand::from_environment()?.run().await
}

#[cfg(test)]
mod tests {
    use super::{
        ATTEMPT_BENCHMARK_STACK_BYTES, Lane, LaneRunner, MicroLane, MicroWorkload, ReadinessTotals,
        run_micro_lane_with_expanded_stack,
    };
    use flektor_contracts::telemetry::CampaignMetricsSnapshot;

    #[test]
    fn readiness_totals_average_the_counters_over_the_iterations() {
        // Arrange
        let snapshot = CampaignMetricsSnapshot {
            readiness_candidates: 30,
            readiness_edges: 20,
            readiness_index_builds: 4,
            ..CampaignMetricsSnapshot::default()
        };
        let mut totals = ReadinessTotals::default();

        // Act
        totals.accumulate(&snapshot);
        totals.accumulate(&snapshot);
        let average = totals.average(2);

        // Assert
        assert_eq!(
            average,
            ReadinessTotals {
                candidates: 30,
                edges: 20,
                index_builds: 4,
            }
        );
    }

    async fn assert_micro_lane(lane: MicroLane) {
        let mut workload = MicroWorkload::new(lane, lane.sizes()[0]).expect("micro workload");
        let actual = workload.execute().await.expect("micro lane executes");
        assert_eq!(actual, workload.expected, "lane {}", lane.name());
    }

    #[tokio::test]
    async fn timeline_growth_lane_returns_the_expected_transition_delta() {
        assert_micro_lane(MicroLane::TimelineGrowth).await;
    }

    #[tokio::test]
    async fn incident_derivation_lane_returns_the_expected_empty_result() {
        assert_micro_lane(MicroLane::IncidentDerivation).await;
    }

    #[tokio::test]
    async fn borrowed_timeline_materialization_preserves_the_transition() {
        assert_micro_lane(MicroLane::TimelineMaterializeBorrowed).await;
    }

    #[tokio::test]
    async fn owned_timeline_materialization_preserves_the_transition() {
        assert_micro_lane(MicroLane::TimelineMaterializeOwned).await;
    }

    #[tokio::test]
    async fn attempt_materialization_lane_resolves_the_expected_input() {
        assert_micro_lane(MicroLane::AttemptMaterialization).await;
    }

    #[test]
    fn attempt_materialization_maximum_size_uses_expanded_stack() {
        let result = run_micro_lane_with_expanded_stack(
            MicroLane::AttemptMaterialization,
            *MicroLane::ATTEMPT_SIZES
                .last()
                .expect("maximum attempt size"),
        )
        .expect("maximum attempt size completes on the benchmark stack");

        assert_eq!(
            result["executionThreadStackBytes"],
            ATTEMPT_BENCHMARK_STACK_BYTES
        );
        assert_eq!(result["measurements"][0]["expected"]["value"], 8191);
    }

    #[tokio::test]
    async fn chain_workflow_of_n_nodes_reaches_the_expected_terminal_output() {
        // Arrange
        let mut runner = LaneRunner::new(Lane::Chain, 3).expect("chain runner");

        // Act
        let result = runner.run_once().await;
        runner.close().await.expect("close runtime");

        // Assert
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn chain_runner_restarts_runtime_between_samples() {
        let mut runner = LaneRunner::new(Lane::Chain, 3).expect("chain runner");
        let digest = runner.digest.clone();
        runner.run_once().await.expect("first workflow execution");

        runner.restart_runtime().await.expect("restart runtime");

        assert_eq!(runner.run_sequence, 0);
        assert_eq!(runner.digest, digest);
        runner
            .run_once()
            .await
            .expect("workflow execution after restart");
        runner.close().await.expect("close runtime");
    }

    #[tokio::test]
    async fn retry_fixture_fails_k_times_then_succeeds() {
        // Arrange
        let mut runner = LaneRunner::new(Lane::Retry, 3).expect("retry runner");

        // Act
        let result = runner.run_once().await;
        runner.close().await.expect("close runtime");

        // Assert
        let (_, attempts) = result.expect("retry workflow succeeds");
        assert_eq!(attempts, 3);
    }

    #[tokio::test]
    async fn retry_fixture_succeeds_on_its_first_attempt() {
        // Arrange
        let mut runner = LaneRunner::new(Lane::Retry, 1).expect("retry runner");

        // Act
        let result = runner.run_once().await;
        runner.close().await.expect("close runtime");

        // Assert
        let (_, attempts) = result.expect("retry workflow succeeds");
        assert_eq!(attempts, 1);
    }

    #[tokio::test]
    async fn retry_workflow_splits_attempts_at_policy_limit() {
        // Arrange
        let mut runner = LaneRunner::new(Lane::Retry, 11).expect("retry runner");

        // Act
        let result = runner.run_once().await;
        runner.close().await.expect("close runtime");

        // Assert
        let (_, attempts) = result.expect("retry workflow succeeds");
        assert_eq!(attempts, 11);
    }

    #[tokio::test]
    async fn wait_lane_is_woken_by_publish_event() {
        // Arrange
        let mut runner = LaneRunner::new(Lane::Wait, 3).expect("wait runner");

        // Act
        let first_result = runner.run_once().await;
        let second_result = runner.run_once().await;
        runner.close().await.expect("close runtime");

        // Assert
        assert!(first_result.is_ok());
        assert!(second_result.is_ok(), "{second_result:?}");
    }
}
