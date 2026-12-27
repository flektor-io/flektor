use chrono::Utc;
use flektor_contracts::domain::context::ExecutionContext;
use flektor_contracts::domain::runtime::{Idempotency, IdempotencyKey};
use flektor_contracts::port_bridge::PortBridgeTransport;
use flektor_host::host::{FlektorRuntime, HostBuilder, RemotePortBridgeConfig, WorkflowSource};
use flektor_host::protocol_impl::ConnectPortBridgeClient;
use flektor_runtime::internal::{EngineRuntimeConfig, StartOptions};
use flektor_sdk::runtime::RuntimeBuilder;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::collections::BTreeSet as CollectionsBTreeSet;
use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::thread::available_parallelism as ThreadAvailableParallelism;
use std::time::{Duration, Instant};
use sysinfo::System;
use tokio::runtime::Builder as ClippyTokioRuntimeBuilder;
use tokio::task::JoinSet;
use tokio::time::Instant as TimeInstant;
use tokio::time::sleep as TimeSleep;
use tokio::time::sleep_until as TimeSleepUntil;
use tokio::time::timeout as TimeTimeout;
use tokio::time::timeout_at as TimeTimeoutAt;

const WORKFLOW_ID: &str = "direct-runtime-delay-workflow";
const WORKFLOW_VERSION: &str = "1.0.0";
const WORKLOAD_REVISION: &str = "direct-runtime-2026-09-20";
const WINDOW_SECONDS: u64 = 60;
const DRAIN_TARGET_SECONDS: u64 = 30;
const DRAIN_MAX_SECONDS: u64 = 60;
const MIN_DURATION_MS: u32 = 1_000;
const MAX_DURATION_MS: u32 = 2_000;
const MEAN_DURATION_MS: f64 = 1_500.0;
const STANDARD_DEVIATION_MS: f64 = 250.0;
const DEFAULT_SEED: u32 = 0x9e37_79b9;
const DEFAULT_TOKIO_THREAD_STACK_BYTES: usize = 4 * 1024 * 1024;
const DURATION_MODEL_SCRIPT: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../benchmarks/duration-model/duration_model.py"
);
const WORKLOAD_FIXTURE: &str = include_str!("../../fixtures/direct-runtime-workload.json");

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Scale {
    #[serde(rename = "1x")]
    OneX,
    #[serde(rename = "2x")]
    TwoX,
    #[serde(rename = "5x")]
    FiveX,
    Custom,
}

impl Scale {
    fn parse(value: &str) -> Result<Self, String> {
        match value.to_ascii_lowercase().as_str() {
            "1x" => Ok(Self::OneX),
            "2x" => Ok(Self::TwoX),
            "5x" => Ok(Self::FiveX),
            _ => Err(format!("unsupported scale: {value}", value = "<redacted>")),
        }
    }

    fn requests_per_minute(self, custom_rate: Option<u64>) -> u64 {
        match self {
            Self::OneX => 2_500,
            Self::TwoX => 5_000,
            Self::FiveX => 12_500,
            Self::Custom => custom_rate.unwrap_or_default(),
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::OneX => "1x",
            Self::TwoX => "2x",
            Self::FiveX => "5x",
            Self::Custom => "custom",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
enum Lane {
    Controlled,
    Persistent,
}

impl Lane {
    fn parse(value: &str) -> Result<Self, String> {
        match value.to_ascii_lowercase().as_str() {
            "controlled" => Ok(Self::Controlled),
            "persistent" => Ok(Self::Persistent),
            _ => Err(format!("unsupported lane: {value}", value = "<redacted>")),
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Controlled => "controlled",
            Self::Persistent => "persistent",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
enum ExecutionPhase {
    Submitted,
    Admitted,
    Running,
    Succeeded,
    Failed,
    Cancelled,
    DrainTimeout,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
struct BenchmarkEvent {
    #[serde(rename = "benchmarkRunId")]
    benchmark_run_id: String,
    #[serde(rename = "benchmarkRequestId")]
    benchmark_request_id: String,
    #[serde(rename = "durationMs")]
    duration_ms: u32,
    #[serde(rename = "durationSeed")]
    duration_seed: u32,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
struct BenchmarkPayload {
    #[serde(rename = "benchmarkRunId")]
    benchmark_run_id: String,
    #[serde(rename = "benchmarkRequestId")]
    benchmark_request_id: String,
    #[serde(rename = "durationMs")]
    duration_ms: u32,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
struct TerminalOutput {
    kind: String,
    payload: BenchmarkPayload,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ProfilerMetadata {
    available: bool,
    capture_requested: bool,
    kind: String,
    reason: String,
    artifact_path: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct PlatformMetadata {
    os: String,
    arch: String,
    cpu_count: usize,
    memory_bytes: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct CampaignMetadata {
    schema_version: u32,
    workload_revision: String,
    seed: u32,
    commit: String,
    working_tree_dirty: bool,
    rustc: String,
    cargo_profile: String,
    platform: PlatformMetadata,
    feature_flags: String,
    dependency_graph: String,
    workflow_version: String,
    worker_concurrency: usize,
    tokio_thread_stack_bytes: usize,
    lane: String,
    store_configuration: String,
    profiler: ProfilerMetadata,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ExecutionRecord {
    metadata: CampaignMetadata,
    event: BenchmarkEvent,
    scheduled_offset_ms: u64,
    submitted_at: String,
    statuses: Vec<ExecutionPhase>,
    final_status: ExecutionPhase,
    execution_id: Option<String>,
    run_id: Option<String>,
    latency_ms: Option<u64>,
    terminal_output: Option<TerminalOutput>,
    error_class: Option<String>,
    error: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct RepetitionSummary {
    metadata: CampaignMetadata,
    scale: Scale,
    rate_per_minute: u64,
    repetition: usize,
    window_seconds: u64,
    drain_target_seconds: u64,
    drain_max_seconds: u64,
    planned: usize,
    submitted: usize,
    admitted: usize,
    running: usize,
    succeeded: usize,
    failed: usize,
    cancelled: usize,
    drain_timeout: usize,
    terminal: usize,
    missing_markers: usize,
    duplicate_markers: usize,
    unexpected_markers: usize,
    drain_seconds: f64,
    drain_target_met: bool,
    records_path: String,
    summary_path: String,
}

#[derive(Clone, Debug)]
struct Config {
    output: PathBuf,
    lane: Lane,
    scales: Vec<Scale>,
    repetitions: usize,
    window_seconds: u64,
    drain_max_seconds: u64,
    seed: u32,
    worker_concurrency: usize,
    duration: DurationParameters,
    custom_rate_per_minute: Option<u64>,
    run_id: String,
    cargo_profile: String,
    tokio_thread_stack_bytes: usize,
    smoke: bool,
}

#[derive(Clone, Copy, Debug)]
struct DurationParameters {
    mean_ms: f64,
    std_ms: f64,
    minimum_ms: u32,
    maximum_ms: u32,
}

impl DurationParameters {
    fn validate(self) -> Result<Self, String> {
        if !self.mean_ms.is_finite()
            || self.mean_ms < 0.0
            || !self.std_ms.is_finite()
            || self.std_ms < 0.0
            || self.maximum_ms < self.minimum_ms
            || self.maximum_ms > 120_000
        {
            return Err("duration parameters are outside supported bounds".into());
        }
        if self.std_ms == 0.0
            && !(f64::from(self.minimum_ms)..=f64::from(self.maximum_ms)).contains(&self.mean_ms)
        {
            return Err("mean duration must be within bounds when deviation is zero".into());
        }
        Ok(self)
    }
}

impl Default for DurationParameters {
    fn default() -> Self {
        Self {
            mean_ms: MEAN_DURATION_MS,
            std_ms: STANDARD_DEVIATION_MS,
            minimum_ms: MIN_DURATION_MS,
            maximum_ms: MAX_DURATION_MS,
        }
    }
}

#[derive(Debug, Deserialize)]
struct DurationTableDocument {
    #[serde(rename = "durationsMs")]
    durations_ms: Vec<u32>,
    #[serde(rename = "durationSeeds")]
    duration_seeds: Vec<u32>,
    #[serde(rename = "checksumSha256")]
    checksum_sha256: String,
}

#[derive(Debug)]
struct DurationTable {
    entries_ms: Vec<u32>,
    seeds: Vec<u32>,
    checksum_sha256: String,
}

impl DurationTable {
    fn generate(config: &Config, path: &Path) -> Result<Self, String> {
        let max_rate = config
            .scales
            .iter()
            .map(|scale| scale.requests_per_minute(config.custom_rate_per_minute))
            .max()
            .unwrap_or(1);
        let count = max_rate
            .saturating_mul(config.window_seconds)
            .div_ceil(60)
            .max(1);
        let python = env::var("FLEKTOR_BENCH_PYTHON").unwrap_or_else(|_| "python3.12".into());
        let mean_seconds = format!("{:.9}", config.duration.mean_ms / 1000.0);
        let std_seconds = format!("{:.9}", config.duration.std_ms / 1000.0);
        let minimum_seconds = format!("{:.9}", f64::from(config.duration.minimum_ms) / 1000.0);
        let maximum_seconds = format!("{:.9}", f64::from(config.duration.maximum_ms) / 1000.0);
        let rate_per_second = format!("{:.9}", max_rate as f64 / 60.0);
        let output_path = path.to_string_lossy().into_owned();
        let result = Command::new(python)
            .arg(DURATION_MODEL_SCRIPT)
            .args(["--mean", mean_seconds.as_str()])
            .args(["--std", std_seconds.as_str()])
            .args(["--seed", &config.seed.to_string()])
            .args(["--count", &count.to_string()])
            .args(["--minimum", minimum_seconds.as_str()])
            .args(["--maximum", maximum_seconds.as_str()])
            .args(["--rate", rate_per_second.as_str()])
            .args(["--output", output_path.as_str()])
            .current_dir(env!("CARGO_MANIFEST_DIR"))
            .output()
            .map_err(|_| "could not start the pinned duration table generator".to_string())?;
        if !result.status.success() {
            return Err(
                "duration table generation failed; inspect Python and the capacity profile".into(),
            );
        }
        Self::load(path, config.duration)
    }

    fn load(path: &Path, parameters: DurationParameters) -> Result<Self, String> {
        let bytes = fs::read(path).map_err(|error| error.to_string())?;
        let document: DurationTableDocument =
            serde_json::from_slice(&bytes).map_err(|error| error.to_string())?;
        if document.durations_ms.is_empty()
            || document.durations_ms.len() != document.duration_seeds.len()
            || document.durations_ms.iter().any(|duration| {
                *duration < parameters.minimum_ms || *duration > parameters.maximum_ms
            })
        {
            return Err("duration table contains an empty or out-of-bounds entry".into());
        }
        let canonical =
            serde_json::to_vec(&document.durations_ms).map_err(|error| error.to_string())?;
        let checksum = hex::encode(Sha256::digest(canonical));
        if checksum != document.checksum_sha256 {
            return Err("duration table checksum does not match its entries".into());
        }
        Ok(Self {
            entries_ms: document.durations_ms,
            seeds: document.duration_seeds,
            checksum_sha256: checksum,
        })
    }
}

fn schedule_offsets(
    scale: Scale,
    custom_rate_per_minute: Option<u64>,
    window_seconds: u64,
) -> Vec<Duration> {
    let count = scale
        .requests_per_minute(custom_rate_per_minute)
        .saturating_mul(window_seconds)
        / 60;
    let window_nanos = window_seconds.saturating_mul(1_000_000_000);
    (0..count)
        .map(|index| Duration::from_nanos(index.saturating_mul(window_nanos) / count.max(1)))
        .collect()
}

fn workflow_document() -> Result<Vec<u8>, String> {
    let fixture: serde_json::Value =
        serde_json::from_str(WORKLOAD_FIXTURE).map_err(|error| error.to_string())?;
    let mut workflow = fixture
        .get("workflow")
        .cloned()
        .ok_or("Direct runtime fixture is missing workflow")?;
    workflow
        .get_mut("workflow")
        .and_then(serde_json::Value::as_object_mut)
        .ok_or("Direct runtime fixture workflow metadata is invalid")?
        .remove("version");
    if let Some(nodes) = workflow
        .get_mut("nodes")
        .and_then(serde_json::Value::as_array_mut)
    {
        for node in nodes {
            let Some(operation) = node
                .get_mut("operation")
                .and_then(|value| value.as_str())
                .map(str::to_owned)
            else {
                continue;
            };
            let runtime_operation = match operation.as_str() {
                "core.delay" => "delay",
                "core.end" => "end",
                _ => continue,
            };
            node["operation"] = serde_json::Value::String(runtime_operation.into());
        }
    }
    serde_json::to_vec(&workflow).map_err(|error| error.to_string())
}

fn canonical_commit() -> String {
    command_text("git", &["rev-parse", "HEAD"]).unwrap_or_else(|| "unknown".into())
}

fn working_tree_dirty() -> bool {
    command_text("git", &["status", "--porcelain"]).is_some_and(|status| !status.is_empty())
}

fn command_text(program: &str, args: &[&str]) -> Option<String> {
    let output = Command::new(program).args(args).output().ok()?;
    if !output.status.success() {
        return None;
    }
    let value = String::from_utf8(output.stdout).ok()?.trim().to_string();
    (!value.is_empty()).then_some(value)
}

fn dependency_graph_hash() -> String {
    let Some(output) = Command::new("cargo")
        .args(["tree", "--locked", "-p", "flektor-app-loopback"])
        .output()
        .ok()
    else {
        return "unavailable".into();
    };
    if !output.status.success() {
        return "unavailable".into();
    }
    format!("sha256:{}", hex::encode(Sha256::digest(output.stdout)))
}

#[cfg(test)]
fn canonical_json(value: serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::Object(object) => {
            let mut entries = object.into_iter().collect::<Vec<_>>();
            entries.sort_by(|left, right| left.0.cmp(&right.0));
            serde_json::Value::Object(
                entries
                    .into_iter()
                    .map(|(key, value)| (key, canonical_json(value)))
                    .collect(),
            )
        }
        serde_json::Value::Array(values) => {
            serde_json::Value::Array(values.into_iter().map(canonical_json).collect())
        }
        primitive => primitive,
    }
}

#[cfg(test)]
fn workflow_digest() -> Result<String, String> {
    let document = WorkflowSource::Json(
        String::from_utf8(workflow_document()?).map_err(|error| error.to_string())?,
    )
    .normalize()
    .map_err(|error| error.to_string())?;
    let document = serde_json::to_value(document).map_err(|error| error.to_string())?;
    let canonical =
        serde_json::to_vec(&canonical_json(document)).map_err(|error| error.to_string())?;
    Ok(format!("sha256:{}", hex::encode(Sha256::digest(canonical))))
}

fn profiler_metadata(_metadata_path: &Path) -> ProfilerMetadata {
    let available = match env::consts::OS {
        "macos" => command_text("xcrun", &["--find", "xctrace"]).is_some(),
        "linux" => command_text("sh", &["-c", "command -v perf"]).is_some(),
        _ => false,
    };
    let capture_requested = env::var("FLEKTOR_PROFILE_CAPTURE").as_deref() == Ok("1");
    let kind = match env::consts::OS {
        "macos" => "xctrace",
        "linux" => "perf-inferno",
        _ => "none",
    };
    let artifact_path = capture_requested
        .then(|| env::var("FLEKTOR_PROFILE_ARTIFACT").ok())
        .flatten()
        .filter(|path| !path.trim().is_empty());
    let reason = if !capture_requested {
        "capture not requested".into()
    } else if available && artifact_path.is_some() {
        "capture requested; artifact path provided by the profile wrapper".into()
    } else if available {
        "capture requested; profile wrapper did not provide an artifact path".into()
    } else {
        format!("{kind} is not available in the execution environment")
    };
    ProfilerMetadata {
        available,
        capture_requested,
        kind: kind.into(),
        reason,
        artifact_path,
    }
}

fn metadata(config: &Config, lane: Lane, profiler: ProfilerMetadata) -> CampaignMetadata {
    let memory_bytes = System::new_all()
        .map(|mut system| {
            system.refresh_memory();
            system.total_memory()
        })
        .unwrap_or_default();
    CampaignMetadata {
        schema_version: 1,
        workload_revision: WORKLOAD_REVISION.into(),
        seed: config.seed,
        commit: canonical_commit(),
        working_tree_dirty: working_tree_dirty(),
        rustc: command_text("rustc", &["--version"]).unwrap_or_else(|| "unavailable".into()),
        cargo_profile: config.cargo_profile.clone(),
        platform: PlatformMetadata {
            os: env::consts::OS.into(),
            arch: env::consts::ARCH.into(),
            cpu_count: ThreadAvailableParallelism()
                .map(|value| value.get())
                .unwrap_or(1),
            memory_bytes,
        },
        feature_flags: env::var("FLEKTOR_BENCH_FEATURES")
            .unwrap_or_else(|_| "testing,protocol,plugin-host,http,s3,sql,python,dataframe".into()),
        dependency_graph: dependency_graph_hash(),
        workflow_version: WORKFLOW_VERSION.into(),
        worker_concurrency: config.worker_concurrency,
        tokio_thread_stack_bytes: config.tokio_thread_stack_bytes,
        lane: lane.name().into(),
        store_configuration: match lane {
            Lane::Controlled => "in-memory-test-ports".into(),
            Lane::Persistent => "consumer-port-bridge".into(),
        },
        profiler,
    }
}

async fn build_runtime(
    lane: Lane,
    worker_concurrency: usize,
) -> Result<Arc<FlektorRuntime>, String> {
    match lane {
        Lane::Controlled => {
            let host = HostBuilder::in_memory()
                .builtins_all()
                .build()
                .map_err(|error| error.to_string())?;
            let mut engine_config = EngineRuntimeConfig::default();
            engine_config.worker.concurrency = worker_concurrency;
            let runtime = FlektorRuntime::from_host_with_runtime_config(host, engine_config)
                .map_err(|error| error.to_string())?;
            Ok(Arc::new(runtime))
        }
        Lane::Persistent => {
            let endpoint = env::var("FLEKTOR_PORT_BRIDGE_ENDPOINT").map_err(|_| {
                "persistent campaign lane requires FLEKTOR_PORT_BRIDGE_ENDPOINT".to_owned()
            })?;
            let token = env::var("FLEKTOR_PORT_BRIDGE_TOKEN").ok();
            let transport: Arc<dyn PortBridgeTransport> = Arc::new(
                ConnectPortBridgeClient::connect(endpoint.clone())
                    .map_err(|_error| {
                        format!(
                            "port bridge connection failed: {error}",
                            error = "<redacted>"
                        )
                    })?
                    .with_optional_authorization(token.clone()),
            );
            let config = RemotePortBridgeConfig::new(endpoint, 10_000)
                .with_optional_authorization(token)
                .with_transport(transport);
            let runtime = RuntimeBuilder::new()
                .worker_concurrency(worker_concurrency)
                .with_remote_ports(config)
                .build()
                .await
                .map_err(|error| error.to_string())?;
            Ok(Arc::new(runtime))
        }
    }
}

fn register_workflow(runtime: &mut FlektorRuntime) -> Result<(), String> {
    runtime
        .register(WorkflowSource::Json(
            String::from_utf8(workflow_document()?).map_err(|error| error.to_string())?,
        ))
        .map(|_| ())
        .map_err(|error| error.to_string())
}

fn expected_terminal_output(event: &BenchmarkEvent) -> TerminalOutput {
    TerminalOutput {
        kind: "data".into(),
        payload: BenchmarkPayload {
            benchmark_run_id: event.benchmark_run_id.clone(),
            benchmark_request_id: event.benchmark_request_id.clone(),
            duration_ms: event.duration_ms,
        },
    }
}

#[expect(
    clippy::expect_used,
    reason = "This benchmark uses deterministic local workload inputs; failure indicates a defect in its benchmark fixture."
)]
#[expect(
    clippy::unwrap_used,
    reason = "This benchmark uses deterministic local workload inputs; failure indicates a defect in its benchmark fixture."
)]
async fn observe_request(
    runtime: Arc<FlektorRuntime>,
    event: BenchmarkEvent,
    scheduled_offset: Duration,
    start: Instant,
    drain_deadline: Instant,
    metadata: CampaignMetadata,
) -> ExecutionRecord {
    let submitted_at = Utc::now().to_rfc3339();
    let mut statuses = vec![ExecutionPhase::Submitted];
    let start_options = StartOptions {
        idempotency: Idempotency::Key(
            IdempotencyKey::new(format!("direct-runtime:{}", event.benchmark_request_id))
                .map_err(|error| error.to_string())
                .unwrap(),
        ),
        metadata: ExecutionContext::default(),
        ..StartOptions::default()
    };
    let start_result = TimeTimeout(
        Duration::from_secs(1),
        runtime.start_durable_with_options(
            WORKFLOW_ID,
            serde_json::to_value(&event).expect("benchmark event serializes"),
            json!({}),
            start_options,
        ),
    )
    .await;
    let handle = match start_result {
        Ok(Ok(handle)) => handle,
        Ok(Err(error)) => {
            return ExecutionRecord {
                metadata,
                event,
                scheduled_offset_ms: scheduled_offset.as_millis() as u64,
                submitted_at,
                statuses,
                final_status: ExecutionPhase::Failed,
                execution_id: None,
                run_id: None,
                latency_ms: Some(start.elapsed().as_millis() as u64),
                terminal_output: None,
                error_class: Some("submission".into()),
                error: Some(error.to_string()),
            };
        }
        Err(_) => {
            return ExecutionRecord {
                metadata,
                event,
                scheduled_offset_ms: scheduled_offset.as_millis() as u64,
                submitted_at,
                statuses,
                final_status: ExecutionPhase::DrainTimeout,
                execution_id: None,
                run_id: None,
                latency_ms: None,
                terminal_output: None,
                error_class: Some("submission-timeout".into()),
                error: Some("durable start exceeded one second".into()),
            };
        }
    };
    let Some(execution) = handle.execution else {
        return ExecutionRecord {
            metadata,
            event,
            scheduled_offset_ms: scheduled_offset.as_millis() as u64,
            submitted_at,
            statuses,
            final_status: ExecutionPhase::Failed,
            execution_id: None,
            run_id: None,
            latency_ms: Some(start.elapsed().as_millis() as u64),
            terminal_output: None,
            error_class: Some("submission".into()),
            error: Some("runtime returned no execution reference".into()),
        };
    };
    let execution_id = execution.execution_id.clone();
    let run_id = execution.run_id.clone();
    statuses.push(ExecutionPhase::Admitted);
    let mut last_error = None;
    loop {
        if Instant::now() >= drain_deadline {
            return ExecutionRecord {
                metadata,
                event,
                scheduled_offset_ms: scheduled_offset.as_millis() as u64,
                submitted_at,
                statuses,
                final_status: ExecutionPhase::DrainTimeout,
                execution_id: Some(execution_id.to_string()),
                run_id: Some(run_id.to_string()),
                latency_ms: None,
                terminal_output: None,
                error_class: Some("drain-timeout".into()),
                error: Some(last_error.unwrap_or_else(|| "drain deadline exceeded".into())),
            };
        }
        match TimeTimeout(
            Duration::from_millis(250),
            runtime.load_execution(&execution),
        )
        .await
        {
            Ok(Ok(Some(view))) => {
                let phase = match view.status.as_str() {
                    "running" => Some(ExecutionPhase::Running),
                    "succeeded" => Some(ExecutionPhase::Succeeded),
                    "failed" => Some(ExecutionPhase::Failed),
                    "cancelled" => Some(ExecutionPhase::Cancelled),
                    _ => None,
                };
                if let Some(phase) = phase {
                    if statuses.last().copied() != Some(phase) {
                        statuses.push(phase);
                    }
                    if matches!(
                        phase,
                        ExecutionPhase::Succeeded
                            | ExecutionPhase::Failed
                            | ExecutionPhase::Cancelled
                    ) {
                        let terminal_output = view
                            .definition
                            .resolve_terminal_with_variables(&view.nodes, &view.variables)
                            .ok()
                            .flatten()
                            .and_then(|result| {
                                serde_json::from_value(serde_json::Value::Object(result.payload))
                                    .ok()
                            });
                        let terminal_output_valid = phase == ExecutionPhase::Succeeded
                            && terminal_output.as_ref() == Some(&expected_terminal_output(&event));
                        let final_status =
                            if phase == ExecutionPhase::Succeeded && !terminal_output_valid {
                                statuses.push(ExecutionPhase::Failed);
                                ExecutionPhase::Failed
                            } else {
                                phase
                            };
                        return ExecutionRecord {
                            metadata,
                            event,
                            scheduled_offset_ms: scheduled_offset.as_millis() as u64,
                            submitted_at,
                            statuses,
                            final_status,
                            execution_id: Some(execution_id.to_string()),
                            run_id: Some(run_id.to_string()),
                            latency_ms: Some(start.elapsed().as_millis() as u64),
                            terminal_output,
                            error_class: if phase == ExecutionPhase::Failed {
                                Some("terminal".into())
                            } else if !terminal_output_valid {
                                Some("terminal-output".into())
                            } else {
                                None
                            },
                            error: if !terminal_output_valid && phase == ExecutionPhase::Succeeded {
                                Some(
                                    "succeeded execution returned an unexpected terminal output"
                                        .into(),
                                )
                            } else {
                                last_error
                            },
                        };
                    }
                }
            }
            Ok(Ok(None)) => last_error = Some("execution was not found".into()),
            Ok(Err(error)) => last_error = Some(error.to_string()),
            Err(_) => last_error = Some("execution load exceeded 250ms".into()),
        }
        TimeSleep(Duration::from_millis(10)).await;
    }
}

fn metadata_profiler_path(run_dir: &Path) -> PathBuf {
    run_dir.join("profiler.json")
}

fn marker_anomalies<I>(ids: I, expected: &CollectionsBTreeSet<String>) -> (usize, usize, usize)
where
    I: IntoIterator<Item = String>,
{
    let marker_counts = ids.into_iter().fold(BTreeMap::new(), |mut counts, id| {
        *counts.entry(id).or_insert(0usize) += 1;
        counts
    });
    let duplicate_markers = marker_counts.values().filter(|count| **count > 1).count();
    let missing_markers = expected
        .iter()
        .filter(|id| !marker_counts.contains_key(*id))
        .count();
    let unexpected_markers = marker_counts
        .keys()
        .filter(|id| !expected.contains(*id))
        .count();
    (missing_markers, duplicate_markers, unexpected_markers)
}

async fn run_repetition(
    config: &Config,
    duration_table: &DurationTable,
    scale: Scale,
    repetition: usize,
    run_dir: &Path,
) -> Result<RepetitionSummary, String> {
    let profiler_path = metadata_profiler_path(run_dir);
    let profiler = profiler_metadata(&profiler_path);
    let lane_dir = run_dir.join(format!("{}-{}", scale.name(), repetition));
    fs::create_dir_all(&lane_dir).map_err(|error| error.to_string())?;
    let mut runtime = build_runtime(config.lane, config.worker_concurrency).await?;
    let runtime_mut = Arc::get_mut(&mut runtime).ok_or("runtime has unexpected shared owners")?;
    register_workflow(runtime_mut)?;
    runtime_mut.serve().map_err(|error| error.to_string())?;
    let metadata = metadata(config, config.lane, profiler.clone());
    let offsets = if config.smoke {
        vec![Duration::ZERO]
    } else {
        schedule_offsets(scale, config.custom_rate_per_minute, config.window_seconds)
    };
    let planned = offsets.len();
    let start = Instant::now();
    let drain_deadline =
        start + Duration::from_secs(config.window_seconds + config.drain_max_seconds);
    let mut tasks = JoinSet::new();
    let mut scheduled_events = Vec::with_capacity(planned);
    let mut last_heartbeat = Instant::now();
    for (index, offset) in offsets.iter().copied().enumerate() {
        TimeSleepUntil(TimeInstant::from_std(start + offset)).await;
        let duration_ms = duration_table
            .entries_ms
            .get(index)
            .copied()
            .ok_or("duration table is shorter than the scheduled workload")?;
        let duration_seed = duration_table
            .seeds
            .get(index)
            .copied()
            .ok_or("duration table is missing a seed for the scheduled workload")?;
        let event = BenchmarkEvent {
            benchmark_run_id: format!("{}-{}-{}", config.run_id, scale.name(), repetition),
            benchmark_request_id: format!(
                "{}-{}-{}-{:06}",
                config.run_id,
                scale.name(),
                repetition,
                index + 1
            ),
            duration_ms,
            duration_seed,
        };
        scheduled_events.push((event.clone(), offset));
        let task_runtime = Arc::clone(&runtime);
        let task_metadata = metadata.clone();
        tasks.spawn(observe_request(
            task_runtime,
            event,
            offset,
            start,
            drain_deadline,
            task_metadata,
        ));
        if index == 0 || last_heartbeat.elapsed() >= Duration::from_secs(1) {
            write_profile_progress(index + 1, "scheduling");
            last_heartbeat = Instant::now();
        }
    }
    let drain_start = Instant::now();
    let mut records = Vec::with_capacity(planned);
    let drain_result = TimeTimeoutAt(TimeInstant::from_std(drain_deadline), async {
        while let Some(joined) = tasks.join_next().await {
            records.push(joined.map_err(|error| error.to_string())?);
        }
        Ok::<(), String>(())
    })
    .await;
    let drained = drain_result.is_ok();
    if let Ok(result) = drain_result {
        result?;
    } else {
        tasks.abort_all();
        while tasks.join_next().await.is_some() {}
    }
    if !drained {
        let observed_ids = records
            .iter()
            .map(|record| record.event.benchmark_request_id.clone())
            .collect::<BTreeSet<_>>();
        for (event, offset) in scheduled_events {
            if observed_ids.contains(&event.benchmark_request_id) {
                continue;
            }
            records.push(ExecutionRecord {
                metadata: metadata.clone(),
                event,
                scheduled_offset_ms: offset.as_millis() as u64,
                submitted_at: Utc::now().to_rfc3339(),
                statuses: vec![ExecutionPhase::Submitted, ExecutionPhase::DrainTimeout],
                final_status: ExecutionPhase::DrainTimeout,
                execution_id: None,
                run_id: None,
                latency_ms: None,
                terminal_output: None,
                error_class: Some("drain-timeout".into()),
                error: Some("campaign drain deadline exceeded before observation completed".into()),
            });
        }
    }
    write_profile_progress(
        records.len(),
        if drained { "drained" } else { "drain-timeout" },
    );
    let expected_ids = offsets
        .iter()
        .enumerate()
        .map(|(index, _)| {
            format!(
                "{}-{}-{}-{:06}",
                config.run_id,
                scale.name(),
                repetition,
                index + 1
            )
        })
        .collect::<CollectionsBTreeSet<_>>();
    let persisted_ids = runtime
        .list_executions(Some(WORKFLOW_ID), &[], planned.saturating_add(1))
        .await
        .map_err(|error| error.to_string())?
        .into_iter()
        .filter_map(|view| {
            view.event
                .get("benchmarkRequestId")
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned)
        })
        .collect::<Vec<_>>();
    let (missing_markers, duplicate_markers, unexpected_markers) =
        marker_anomalies(persisted_ids, &expected_ids);
    let drain_seconds = drain_start.elapsed().as_secs_f64();
    let records_path = lane_dir.join("requests.jsonl");
    write_jsonl(&records_path, &records)?;
    let succeeded = records
        .iter()
        .filter(|record| record.final_status == ExecutionPhase::Succeeded)
        .count();
    let failed = records
        .iter()
        .filter(|record| record.final_status == ExecutionPhase::Failed)
        .count();
    let cancelled = records
        .iter()
        .filter(|record| record.final_status == ExecutionPhase::Cancelled)
        .count();
    let drain_timeout = records
        .iter()
        .filter(|record| record.final_status == ExecutionPhase::DrainTimeout)
        .count();
    let admitted = records
        .iter()
        .filter(|record| record.statuses.contains(&ExecutionPhase::Admitted))
        .count();
    let running = records
        .iter()
        .filter(|record| record.statuses.contains(&ExecutionPhase::Running))
        .count();
    let terminal = records
        .iter()
        .filter(|record| {
            matches!(
                record.final_status,
                ExecutionPhase::Succeeded | ExecutionPhase::Failed | ExecutionPhase::Cancelled
            )
        })
        .count();
    let summary_path = lane_dir.join("summary.json");
    let summary = RepetitionSummary {
        metadata,
        scale,
        rate_per_minute: scale.requests_per_minute(config.custom_rate_per_minute),
        repetition,
        window_seconds: config.window_seconds,
        drain_target_seconds: DRAIN_TARGET_SECONDS,
        drain_max_seconds: config.drain_max_seconds,
        planned,
        submitted: records.len(),
        admitted,
        running,
        succeeded,
        failed,
        cancelled,
        drain_timeout,
        terminal,
        missing_markers,
        duplicate_markers,
        unexpected_markers,
        drain_seconds,
        drain_target_met: drain_seconds <= f64::from(DRAIN_TARGET_SECONDS as u32),
        records_path: records_path.display().to_string(),
        summary_path: summary_path.display().to_string(),
    };
    write_json(&summary_path, &summary)?;
    write_markdown(&lane_dir.join("summary.md"), &summary)?;
    write_json(&profiler_path, &profiler)?;
    let mut runtime = Arc::try_unwrap(runtime)
        .map_err(|_| "runtime still has active campaign tasks".to_string())?;
    runtime
        .shutdown(Duration::from_secs(config.drain_max_seconds))
        .await
        .map_err(|error| error.to_string())?;
    Ok(summary)
}

fn write_profile_progress(operations: usize, phase: &str) {
    let Ok(path) = env::var("FLEKTOR_PROFILE_HEARTBEAT_PATH") else {
        return;
    };
    if path.trim().is_empty() {
        return;
    }
    let progress =
        format!("PROFILE_PROGRESS lane=full-execution operations={operations} phase={phase}\n");
    let _ = fs::write(path, progress);
    eprintln!("PROFILE_PROGRESS lane=full-execution operations={operations} phase={phase}");
}

fn write_json<T: Serialize>(path: &Path, value: &T) -> Result<(), String> {
    let bytes = serde_json::to_vec_pretty(value).map_err(|error| error.to_string())?;
    fs::write(path, [bytes, b"\n".to_vec()].concat()).map_err(|error| error.to_string())
}

fn write_jsonl(path: &Path, records: &[ExecutionRecord]) -> Result<(), String> {
    let file = File::create(path).map_err(|error| error.to_string())?;
    let mut writer = BufWriter::new(file);
    for record in records {
        serde_json::to_writer(&mut writer, record).map_err(|error| error.to_string())?;
        writer.write_all(b"\n").map_err(|error| error.to_string())?;
    }
    writer.flush().map_err(|error| error.to_string())
}

fn write_markdown(path: &Path, summary: &RepetitionSummary) -> Result<(), String> {
    let content = format!(
        "# Direct runtime campaign\n\n- Scale: `{}`\n- Repetition: `{}`\n- Lane: `{}`\n- Planned: `{}`\n- Submitted: `{}`\n- Admitted: `{}`\n- Running observed: `{}`\n- Succeeded: `{}`\n- Failed: `{}`\n- Cancelled: `{}`\n- Drain timeout: `{}`\n- Missing persisted markers: `{}`\n- Duplicate persisted markers: `{}`\n- Unexpected persisted markers: `{}`\n- Drain seconds: `{:.3}`\n- Drain target met: `{}`\n- Profiler: `{}` (`{}`)\n- Capture requested: `{}`\n- Profiler artifact: `{}`\n- Profiler reason: {}\n\nThe direct-runtime result is diagnostic and is not API capacity evidence.\n",
        summary.scale.name(),
        summary.repetition,
        summary.metadata.lane,
        summary.planned,
        summary.submitted,
        summary.admitted,
        summary.running,
        summary.succeeded,
        summary.failed,
        summary.cancelled,
        summary.drain_timeout,
        summary.missing_markers,
        summary.duplicate_markers,
        summary.unexpected_markers,
        summary.drain_seconds,
        summary.drain_target_met,
        summary.metadata.profiler.kind,
        summary.metadata.profiler.available,
        summary.metadata.profiler.capture_requested,
        summary
            .metadata
            .profiler
            .artifact_path
            .as_deref()
            .unwrap_or("none"),
        summary.metadata.profiler.reason,
    );
    fs::write(path, content).map_err(|error| error.to_string())
}

fn parse_usize(value: &str, name: &str) -> Result<usize, String> {
    value
        .parse()
        .map_err(|_| format!("{name} must be a positive integer"))
}

fn parse_u64(value: &str, name: &str) -> Result<u64, String> {
    value
        .parse()
        .map_err(|_| format!("{name} must be a non-negative integer"))
}

fn parse_f64(value: &str, name: &str) -> Result<f64, String> {
    let parsed = value
        .parse::<f64>()
        .map_err(|_| format!("{name} must be a finite number"))?;
    if !parsed.is_finite() {
        return Err(format!("{name} must be a finite number"));
    }
    Ok(parsed)
}

fn config_from_args() -> Result<Config, String> {
    let mut output = None;
    let mut lane = Lane::Controlled;
    let mut scales = vec![Scale::OneX, Scale::TwoX, Scale::FiveX];
    let mut repetitions = 3;
    let mut window_seconds = WINDOW_SECONDS;
    let mut drain_max_seconds = DRAIN_MAX_SECONDS;
    let mut seed = env::var("FLEKTOR_BENCH_SEED")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(DEFAULT_SEED);
    let mut worker_concurrency = env::var("FLEKTOR_BENCH_WORKER_CONCURRENCY")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(8);
    let mut run_id = env::var("FLEKTOR_RUN_ID")
        .unwrap_or_else(|_| Utc::now().format("%Y%m%dT%H%M%SZ").to_string());
    let mut cargo_profile =
        env::var("FLEKTOR_CARGO_PROFILE").unwrap_or_else(|_| "profiling".into());
    let mut tokio_thread_stack_bytes = env::var("FLEKTOR_TOKIO_THREAD_STACK_BYTES")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(DEFAULT_TOKIO_THREAD_STACK_BYTES);
    let mut mean_ms = MEAN_DURATION_MS;
    let mut std_ms = STANDARD_DEVIATION_MS;
    let mut minimum_ms = MIN_DURATION_MS;
    let mut maximum_ms = MAX_DURATION_MS;
    let mut custom_rate_per_minute = None;
    let mut smoke = false;
    let args: Vec<String> = env::args().skip(1).collect();
    let mut index = 0;
    while index < args.len() {
        let option = args[index].as_str();
        let value = |index: &mut usize| -> Result<String, String> {
            *index += 1;
            args.get(*index)
                .cloned()
                .ok_or_else(|| format!("missing value for {option}"))
        };
        match option {
            "--output" => output = Some(PathBuf::from(value(&mut index)?)),
            "--lane" => lane = Lane::parse(&value(&mut index)?)?,
            "--scale" => scales = vec![Scale::parse(&value(&mut index)?)?],
            "--repetitions" => repetitions = parse_usize(&value(&mut index)?, "repetitions")?,
            "--window-seconds" => window_seconds = parse_u64(&value(&mut index)?, "window-seconds")?,
            "--drain-max-seconds" => drain_max_seconds = parse_u64(&value(&mut index)?, "drain-max-seconds")?,
            "--seed" => seed = value(&mut index)?.parse().map_err(|_| "seed must be a u32".to_string())?,
            "--worker-concurrency" => worker_concurrency = parse_usize(&value(&mut index)?, "worker-concurrency")?,
            "--mean-ms" => mean_ms = parse_f64(&value(&mut index)?, "mean-ms")?,
            "--std-ms" => std_ms = parse_f64(&value(&mut index)?, "std-ms")?,
            "--min-ms" => minimum_ms = u32::try_from(parse_u64(&value(&mut index)?, "min-ms")?).map_err(|_| "min-ms exceeds u32".to_string())?,
            "--max-ms" => maximum_ms = u32::try_from(parse_u64(&value(&mut index)?, "max-ms")?).map_err(|_| "max-ms exceeds u32".to_string())?,
            "--rate-per-minute" => custom_rate_per_minute = Some(parse_u64(&value(&mut index)?, "rate-per-minute")?),
            "--run-id" => run_id = value(&mut index)?,
            "--cargo-profile" => cargo_profile = value(&mut index)?,
            "--tokio-thread-stack-bytes" => {
                tokio_thread_stack_bytes = parse_usize(
                    &value(&mut index)?,
                    "tokio-thread-stack-bytes",
                )?
            }
            "--smoke" => smoke = true,
            "--help" | "-h" => return Err("usage: direct_runtime_campaign --output DIR [--lane controlled|persistent] [--scale 1x|2x|5x] [--repetitions N] [--window-seconds 60] [--drain-max-seconds 60] [--seed N] [--worker-concurrency N] [--mean-ms N] [--std-ms N] [--min-ms N] [--max-ms N] [--rate-per-minute N] [--tokio-thread-stack-bytes N] [--smoke]".into()),
            _ => return Err(format!("unknown option: {option}", option = "<redacted>")),
        }
        index += 1;
    }
    let output = output.ok_or("--output is required")?;
    let duration = DurationParameters {
        mean_ms,
        std_ms,
        minimum_ms,
        maximum_ms,
    }
    .validate()?;
    if repetitions == 0
        || worker_concurrency == 0
        || drain_max_seconds == 0
        || tokio_thread_stack_bytes == 0
    {
        return Err(
            "repetitions, worker-concurrency, drain-max-seconds, and tokio-thread-stack-bytes must be positive".into(),
        );
    }
    if custom_rate_per_minute == Some(0) {
        return Err("rate-per-minute must be positive".into());
    }
    if custom_rate_per_minute.is_some() {
        scales = vec![Scale::Custom];
    }
    if smoke {
        scales = vec![Scale::OneX];
        repetitions = 1;
        window_seconds = 1;
    }
    Ok(Config {
        output,
        lane,
        scales,
        repetitions,
        window_seconds,
        drain_max_seconds,
        seed,
        worker_concurrency,
        duration,
        custom_rate_per_minute,
        run_id,
        cargo_profile,
        tokio_thread_stack_bytes,
        smoke,
    })
}

async fn run(config: Config) -> Result<(), String> {
    fs::create_dir_all(&config.output).map_err(|error| error.to_string())?;
    let duration_table_path = config.output.join("duration-table.json");
    let duration_table = DurationTable::generate(&config, &duration_table_path)?;
    let manifest = json!({
        "schemaVersion": 1,
        "runId": config.run_id,
        "workloadRevision": WORKLOAD_REVISION,
        "windowSeconds": config.window_seconds,
        "drainMaxSeconds": config.drain_max_seconds,
        "drainTargetSeconds": DRAIN_TARGET_SECONDS,
        "scales": config.scales,
        "repetitions": config.repetitions,
        "lane": config.lane,
        "workerConcurrency": config.worker_concurrency,
        "duration": {
            "meanMs": config.duration.mean_ms,
            "stdMs": config.duration.std_ms,
            "minMs": config.duration.minimum_ms,
            "maxMs": config.duration.maximum_ms
        },
        "ratePerMinute": config.custom_rate_per_minute,
        "durationTable": {
            "path": duration_table_path,
            "checksumSha256": duration_table.checksum_sha256,
            "entries": duration_table.entries_ms.len()
        },
        "tokioThreadStackBytes": config.tokio_thread_stack_bytes,
        "seed": config.seed,
        "cargoProfile": config.cargo_profile,
        "profileCaptureRequested": env::var("FLEKTOR_PROFILE_CAPTURE").as_deref() == Ok("1"),
        "boundary": "direct Flektor runtime; no flektor-api, Gateway, Kafka, or product PostgreSQL"
    });
    write_json(&config.output.join("manifest.json"), &manifest)?;
    if config.smoke {
        let summary =
            run_repetition(&config, &duration_table, Scale::OneX, 1, &config.output).await?;
        if summary.succeeded != 0 && summary.failed == 0 && summary.drain_timeout == 0 {
            return Ok(());
        }
        return Err("smoke run did not reach succeeded".into());
    }
    let mut summaries = Vec::new();
    for scale in config.scales.iter().copied() {
        for repetition in 1..=config.repetitions {
            summaries.push(
                run_repetition(&config, &duration_table, scale, repetition, &config.output).await?,
            );
        }
    }
    write_json(&config.output.join("summary.json"), &summaries)
}

fn main() -> Result<(), String> {
    let config = config_from_args()?;
    ClippyTokioRuntimeBuilder::new_multi_thread()
        .enable_all()
        .thread_stack_size(config.tokio_thread_stack_bytes)
        .build()
        .map_err(|_error| {
            format!(
                "failed to build campaign runtime: {error}",
                error = "<redacted>"
            )
        })?
        .block_on(run(config))
}

#[cfg(test)]
mod tests {
    use crate::{
        BenchmarkEvent, BenchmarkPayload, Config, DEFAULT_SEED, DEFAULT_TOKIO_THREAD_STACK_BYTES,
        DurationParameters, DurationTable, ExecutionPhase, Lane, Scale, TerminalOutput,
        WORKFLOW_ID, WORKFLOW_VERSION, WORKLOAD_FIXTURE, marker_anomalies, profiler_metadata, run,
        schedule_offsets, workflow_digest,
    };
    use chrono::Utc;

    use std::path::PathBuf;

    use std::time::Duration;
    use std::{env, fs};

    fn config_for_duration_table(output: PathBuf) -> Config {
        Config {
            output,
            lane: Lane::Controlled,
            scales: vec![Scale::Custom],
            repetitions: 1,
            window_seconds: 60,
            drain_max_seconds: 5,
            seed: 42,
            worker_concurrency: 2,
            duration: DurationParameters::default(),
            custom_rate_per_minute: Some(60),
            run_id: "duration-table-test".into(),
            cargo_profile: "debug".into(),
            tokio_thread_stack_bytes: DEFAULT_TOKIO_THREAD_STACK_BYTES,
            smoke: false,
        }
    }

    #[test]
    fn duration_parameters_preserve_the_existing_distribution_defaults() {
        // Arrange
        let parameters = DurationParameters::default();

        // Act
        let validated = parameters.validate();

        // Assert
        assert_eq!(
            validated.expect("default duration parameters").mean_ms,
            1_500.0
        );
        assert_eq!(parameters.std_ms, 250.0);
        assert_eq!(
            (parameters.minimum_ms, parameters.maximum_ms),
            (1_000, 2_000)
        );
    }

    #[test]
    fn duration_parameters_reject_non_finite_and_out_of_range_values() {
        // Arrange
        let invalid = DurationParameters {
            mean_ms: f64::INFINITY,
            ..DurationParameters::default()
        };

        // Act
        let result = invalid.validate();

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn duration_table_is_generated_by_the_shared_python_model_and_is_reproducible() {
        // Arrange
        let directory = env::temp_dir().join(format!(
            "flektor-duration-table-test-{}",
            Utc::now().timestamp_nanos_opt().unwrap_or_default()
        ));
        fs::create_dir_all(&directory).expect("test directory");
        let config = config_for_duration_table(directory.clone());
        let first_path = directory.join("first.json");
        let second_path = directory.join("second.json");

        // Act
        let first = DurationTable::generate(&config, &first_path).expect("first table");
        let second = DurationTable::generate(&config, &second_path).expect("second table");

        // Assert
        assert_eq!(first.entries_ms, second.entries_ms);
        assert_eq!(first.checksum_sha256, second.checksum_sha256);
        assert!(
            first
                .entries_ms
                .iter()
                .all(|value| (1_000..=2_000).contains(value))
        );
        fs::remove_dir_all(directory).expect("remove test directory");
    }

    #[test]
    fn default_duration_table_preserves_the_legacy_sampler_prefix() {
        // Arrange
        let directory = env::temp_dir().join(format!(
            "flektor-duration-table-default-{}",
            Utc::now().timestamp_nanos_opt().unwrap_or_default()
        ));
        fs::create_dir_all(&directory).expect("test directory");
        let mut config = config_for_duration_table(directory.clone());
        config.seed = DEFAULT_SEED;
        let path = directory.join("duration-table.json");

        // Act
        let table = DurationTable::generate(&config, &path).expect("default duration table");

        // Assert
        assert_eq!(
            &table.entries_ms[..8],
            &[1769, 1801, 1614, 1699, 1441, 1443, 1441, 1325]
        );
        assert_eq!(
            &table.seeds[..8],
            &[
                2_654_435_769,
                3_761_132_862,
                25_405_621,
                4_186_559_031,
                4_244_368_831,
                3_042_595_768,
                1_194_283_324,
                1_138_837_087,
            ]
        );
        fs::remove_dir_all(directory).expect("remove test directory");
    }

    #[test]
    fn duration_table_rejects_a_checksum_that_does_not_match_its_entries() {
        // Arrange
        let directory = env::temp_dir().join(format!(
            "flektor-duration-table-invalid-{}",
            Utc::now().timestamp_nanos_opt().unwrap_or_default()
        ));
        fs::create_dir_all(&directory).expect("test directory");
        let path = directory.join("duration-table.json");
        fs::write(
            &path,
            r#"{"durationsMs":[1500],"durationSeeds":[42],"checksumSha256":"invalid"}"#,
        )
        .expect("write table");

        // Act
        let result = DurationTable::load(&path, DurationParameters::default());

        // Assert
        assert!(matches!(result, Err(error) if error.contains("checksum")));
        fs::remove_dir_all(directory).expect("remove test directory");
    }

    #[test]
    fn scheduler_has_exact_counts_and_fixed_offsets_for_each_scale() {
        // Arrange
        let window = Duration::from_secs(60);

        // Act
        let one = schedule_offsets(Scale::OneX, None, 60);
        let two = schedule_offsets(Scale::TwoX, None, 60);
        let five = schedule_offsets(Scale::FiveX, None, 60);
        let custom = schedule_offsets(Scale::Custom, Some(10_000), 60);

        // Assert
        assert_eq!(one.len(), 2_500);
        assert_eq!(two.len(), 5_000);
        assert_eq!(five.len(), 12_500);
        assert_eq!(custom.len(), 10_000);
        assert_eq!(one[0], Duration::ZERO);
        assert_eq!(one[1], Duration::from_millis(24));
        assert_eq!(two[1], Duration::from_millis(12));
        assert_eq!(five[1], Duration::from_nanos(4_800_000));
        assert!(
            five.windows(2)
                .all(|pair| pair[0] < pair[1] && pair[1] < window)
        );
    }

    #[test]
    fn workflow_event_and_terminal_output_match_conformance_shape() {
        // Arrange
        let event = BenchmarkEvent {
            benchmark_run_id: "campaign-1x-1".into(),
            benchmark_request_id: "campaign-1x-1-000001".into(),
            duration_ms: 1_538,
            duration_seed: 305_419_896,
        };

        // Act
        let output = TerminalOutput {
            kind: "data".into(),
            payload: BenchmarkPayload {
                benchmark_run_id: event.benchmark_run_id.clone(),
                benchmark_request_id: event.benchmark_request_id.clone(),
                duration_ms: event.duration_ms,
            },
        };

        // Assert
        assert_eq!(
            serde_json::to_value(event).expect("event json")["durationSeed"],
            305_419_896u64
        );
        assert_eq!(
            serde_json::to_value(output).expect("output json")["payload"]["benchmarkRequestId"],
            "campaign-1x-1-000001"
        );
    }

    #[test]
    fn workload_fixture_is_serialization_compatible() {
        let fixture: serde_json::Value =
            serde_json::from_str(WORKLOAD_FIXTURE).expect("direct runtime fixture");
        assert_eq!(fixture["workflow"]["api_version"], "1.0.0");
        assert_eq!(fixture["workflow"]["workflow"]["id"], WORKFLOW_ID);
        assert_eq!(fixture["workflow"]["workflow"]["version"], WORKFLOW_VERSION);
        assert_eq!(fixture["workflow"]["nodes"][0]["operation"], "core.delay");
        assert_eq!(fixture["workflow"]["nodes"][1]["operation"], "core.end");
        assert_eq!(fixture["event"]["durationMs"], 1538);
        assert_eq!(fixture["terminalOutput"]["kind"], "data");
        assert_eq!(
            fixture["terminalOutput"]["payload"]["benchmarkRequestId"],
            fixture["event"]["benchmarkRequestId"]
        );
    }

    #[test]
    fn workflow_digest_uses_the_canonical_authoring_shape() {
        let digest = workflow_digest().expect("workflow digest");
        assert!(digest.starts_with("sha256:"));
        assert_eq!(digest.len(), 71);
    }

    #[test]
    fn marker_reconciliation_detects_missing_and_duplicate_ids() {
        let expected = ["a", "b"].into_iter().map(String::from).collect();
        let (missing, duplicates, unexpected) =
            marker_anomalies([String::from("a"), String::from("a")], &expected);
        assert_eq!((missing, duplicates, unexpected), (1, 1, 0));
    }

    #[test]
    fn failure_and_drain_classifications_are_distinct() {
        // Arrange
        let phases = [ExecutionPhase::Failed, ExecutionPhase::DrainTimeout];

        // Act
        let serialized: Vec<String> = phases
            .iter()
            .map(|phase| serde_json::to_string(phase).expect("phase json"))
            .collect();

        // Assert
        assert_eq!(serialized, ["\"failed\"", "\"drain-timeout\""]);
        assert_ne!(phases[0], phases[1]);
    }

    #[tokio::test]
    async fn controlled_smoke_reaches_succeeded_terminal_state() {
        // Arrange
        let directory = env::temp_dir().join(format!(
            "flektor-direct-runtime-test-{}",
            Utc::now().timestamp_nanos_opt().unwrap_or_default()
        ));
        fs::create_dir_all(&directory).expect("test directory");
        let config = Config {
            output: directory.clone(),
            lane: Lane::Controlled,
            scales: vec![Scale::OneX],
            repetitions: 1,
            window_seconds: 1,
            drain_max_seconds: 5,
            seed: 1,
            worker_concurrency: 2,
            duration: DurationParameters::default(),
            custom_rate_per_minute: None,
            run_id: "smoke".into(),
            cargo_profile: "debug".into(),
            tokio_thread_stack_bytes: DEFAULT_TOKIO_THREAD_STACK_BYTES,
            smoke: true,
        };

        // Act
        let result = run(config).await;

        // Assert
        assert!(result.is_ok(), "{result:?}");
        fs::remove_dir_all(directory).expect("remove test directory");
    }

    #[tokio::test]
    async fn persistent_smoke_requires_a_configured_port_bridge() {
        // Arrange
        let directory = env::temp_dir().join(format!(
            "flektor-direct-runtime-persistent-test-{}",
            Utc::now().timestamp_nanos_opt().unwrap_or_default()
        ));
        fs::create_dir_all(&directory).expect("test directory");
        let config = Config {
            output: directory.clone(),
            lane: Lane::Persistent,
            scales: vec![Scale::OneX],
            repetitions: 1,
            window_seconds: 1,
            drain_max_seconds: 5,
            seed: 1,
            worker_concurrency: 2,
            duration: DurationParameters::default(),
            custom_rate_per_minute: None,
            run_id: "persistent-smoke".into(),
            cargo_profile: "debug".into(),
            tokio_thread_stack_bytes: DEFAULT_TOKIO_THREAD_STACK_BYTES,
            smoke: true,
        };

        // Act
        let result = run(config).await;

        // Assert
        if env::var("FLEKTOR_PORT_BRIDGE_ENDPOINT").is_err() {
            assert!(matches!(
                result,
                Err(error) if error.contains("persistent campaign lane requires FLEKTOR_PORT_BRIDGE_ENDPOINT")
            ));
        } else {
            assert!(result.is_ok(), "{result:?}");
        }
        fs::remove_dir_all(directory).expect("remove test directory");
    }

    #[test]
    fn profiler_metadata_records_unavailability_and_artifact_path() {
        // Arrange
        let path = PathBuf::from("target/profiling/example/profiler.json");

        // Act
        let metadata = profiler_metadata(&path);

        // Assert
        assert!(!metadata.capture_requested);
        assert_eq!(metadata.artifact_path, None);
        assert!(!metadata.reason.is_empty());
    }
}
