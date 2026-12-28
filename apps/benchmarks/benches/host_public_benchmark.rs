use flektor_sdk::{ExecutionStatus, Flektor, FlektorError, Scope, SessionTransport};
use serde_json::{Value, json};
use std::collections::HashSet;
use std::env;
use std::error::Error;
use std::fs;
use std::hint::black_box;
use std::io::{Error as IoError, ErrorKind};
use std::mem::take;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::thread::available_parallelism;
use std::time::{Duration, Instant};
use sysinfo::{Pid, ProcessRefreshKind, ProcessesToUpdate, System, get_current_pid};
use tokio::sync::{Semaphore, oneshot};
use tokio::task::JoinSet;
use tokio::time::{Instant as TokioInstant, MissedTickBehavior};
use tokio::time::{interval, interval_at, sleep_until};

#[cfg(all(
    feature = "alloc-jemalloc",
    not(feature = "alloc-profile"),
    target_os = "linux"
))]
use tikv_jemallocator::Jemalloc;

#[cfg(all(
    feature = "alloc-jemalloc",
    not(feature = "alloc-profile"),
    target_os = "linux"
))]
#[global_allocator]
static ALLOCATOR: Jemalloc = Jemalloc;

#[cfg(feature = "alloc-profile")]
mod allocation_profile;

#[cfg(feature = "alloc-profile")]
use allocation_profile::AllocationProfiler;

#[cfg(feature = "alloc-profile")]
use dhat::HeapStats;

const LANES: [&str; 6] = [
    "host_startup",
    "public_execution",
    "public_execution_concurrent",
    "stateless_load",
    "stateless_alloc",
    "session_transport_calls",
];
const TRANSPORTS: [(&str, SessionTransport); 2] = [
    ("in_memory", SessionTransport::InMemory),
    ("loopback", SessionTransport::Loopback),
];
const TRANSPORT_OPERATIONS: [&str; 3] = ["register", "run", "get"];
const WORKFLOW_ID: &str = "public-api-benchmark";
const RUN_FLOOR_CONCURRENCY: usize = 32;
const STATELESS_NODE_COUNTS: [usize; 3] = [10, 20, 40];
const STATELESS_PAYLOAD_SIZES: [usize; 2] = [1_024, 65_536];
const PROCESS_SAMPLE_INTERVAL: Duration = Duration::from_millis(100);

fn env_usize(name: &str, default: usize) -> usize {
    env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .filter(|value| *value > 0)
        .unwrap_or(default)
}

fn percentile(samples: &mut [u128], percentile: usize) -> u128 {
    samples.sort_unstable();
    samples[((samples.len() - 1) * percentile).div_ceil(100)]
}

fn command_output(program: &str, args: &[&str]) -> Option<String> {
    let output = Command::new(program).args(args).output().ok()?;
    if !output.status.success() {
        return None;
    }
    let value = String::from_utf8(output.stdout).ok()?.trim().to_owned();
    (!value.is_empty()).then_some(value)
}

fn benchmark_source_commit() -> Option<String> {
    env::var("FLEKTOR_BENCH_SOURCE_COMMIT")
        .ok()
        .or_else(|| command_output("git", &["rev-parse", "HEAD"]))
}

fn benchmark_source_dirty() -> bool {
    env::var("FLEKTOR_BENCH_SOURCE_DIRTY")
        .map(|value| value == "true")
        .unwrap_or_else(|_| {
            command_output("git", &["status", "--porcelain"])
                .is_some_and(|status| !status.is_empty())
        })
}

fn profile_name() -> String {
    env::var("FLEKTOR_BENCH_PROFILE").unwrap_or_else(|_| {
        if cfg!(debug_assertions) {
            "debug".into()
        } else {
            "release".into()
        }
    })
}

fn workflow_definition() -> Value {
    json!({
        "apiVersion": "1.0.0",
        "workflow": {"id": WORKFLOW_ID, "entry": ["finish"]},
        "nodes": [{
            "id": "finish",
            "operation": "core.end",
            "input": {"answer": 42}
        }]
    })
}

fn stateless_workflow_definition(node_count: usize, payload_bytes: usize) -> Value {
    let workflow_id = format!("stateless-load-{node_count}-{payload_bytes}");
    let mapping_count = node_count - 1;
    let payload = "x".repeat(payload_bytes);
    let mut nodes = Vec::with_capacity(node_count);

    for index in 0..mapping_count {
        let id = format!("node-{index:03}");
        let input = if index == 0 {
            json!({"payload": payload})
        } else {
            json!({
                "payload": format!("@node.node-{:03}.output.payload", index - 1)
            })
        };
        nodes.push(json!({
            "id": id,
            "operation": "core.mapping",
            "input": input
        }));
    }

    let final_mapping = format!("node-{:03}", mapping_count - 1);
    nodes.push(json!({
        "id": "finish",
        "operation": "core.end",
        "input": {"payload": format!("@node.{final_mapping}.output.payload")}
    }));
    let edges = (0..mapping_count)
        .map(|index| {
            let next = if index + 1 == mapping_count {
                "finish".to_owned()
            } else {
                format!("node-{:03}", index + 1)
            };
            json!({"from": format!("node-{index:03}"), "to": next})
        })
        .collect::<Vec<_>>();

    json!({
        "apiVersion": "1.0.0",
        "workflow": {"id": workflow_id, "entry": ["node-000"]},
        "nodes": nodes,
        "edges": edges
    })
}

fn parse_positive_env(name: &str, default: usize) -> Result<usize, IoError> {
    let Some(raw) = env::var_os(name) else {
        return Ok(default);
    };
    let value = raw
        .to_str()
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|value| *value > 0)
        .ok_or_else(|| {
            IoError::new(
                ErrorKind::InvalidInput,
                format!("{name} must be a positive integer"),
            )
        })?;
    Ok(value)
}

#[derive(Clone, Copy)]
struct StatelessParameters {
    nodes: usize,
    payload_bytes: usize,
    clients: usize,
    rate: usize,
    seconds: usize,
}

impl StatelessParameters {
    fn from_environment() -> Result<Self, IoError> {
        let parameters = Self {
            nodes: parse_positive_env("FLEKTOR_BENCH_NODES", 10)?,
            payload_bytes: parse_positive_env("FLEKTOR_BENCH_PAYLOAD_BYTES", 1_024)?,
            clients: parse_positive_env("FLEKTOR_BENCH_CLIENTS", 256)?,
            rate: parse_positive_env("FLEKTOR_BENCH_RATE", 500)?,
            seconds: parse_positive_env("FLEKTOR_BENCH_SECONDS", 60)?,
        };
        if !STATELESS_NODE_COUNTS.contains(&parameters.nodes) {
            return Err(IoError::new(
                ErrorKind::InvalidInput,
                "FLEKTOR_BENCH_NODES must be 10, 20 or 40",
            ));
        }
        if !STATELESS_PAYLOAD_SIZES.contains(&parameters.payload_bytes) {
            return Err(IoError::new(
                ErrorKind::InvalidInput,
                "FLEKTOR_BENCH_PAYLOAD_BYTES must be 1024 or 65536",
            ));
        }
        if parameters.clients > 512 {
            return Err(IoError::new(
                ErrorKind::InvalidInput,
                "FLEKTOR_BENCH_CLIENTS must not exceed 512",
            ));
        }
        if parameters.rate > 1_000_000 || parameters.seconds > 3_600 {
            return Err(IoError::new(
                ErrorKind::InvalidInput,
                "FLEKTOR_BENCH_RATE must not exceed 1000000 and FLEKTOR_BENCH_SECONDS must not exceed 3600",
            ));
        }
        parameters
            .rate
            .checked_mul(parameters.seconds)
            .ok_or_else(|| IoError::new(ErrorKind::InvalidInput, "requested load is too large"))?;
        Ok(parameters)
    }
}

fn result_matches_payload(status: &str, output: Option<&Value>, payload_bytes: usize) -> bool {
    status == "succeeded"
        && output
            .and_then(|value| value.get("payload"))
            .and_then(Value::as_str)
            .is_some_and(|payload| payload.len() == payload_bytes)
}

async fn prepare_stateless_host(
    parameters: StatelessParameters,
) -> Result<(Arc<Flektor>, String, String), Box<dyn Error>> {
    let host = Arc::new(loopback_host().await?);
    let registration = host
        .register(stateless_workflow_definition(
            parameters.nodes,
            parameters.payload_bytes,
        ))
        .await?;
    Ok((host, registration.workflow_id, registration.digest))
}

struct RequestSample {
    latency_nanos: u128,
    succeeded: bool,
}

async fn execute_public_request(
    host: Arc<Flektor>,
    workflow_id: String,
    payload_bytes: usize,
) -> RequestSample {
    let started = Instant::now();
    let succeeded = match host.run(workflow_id, json!({})).await {
        Ok(result) => result_matches_payload(
            result.status.as_str(),
            result.output.as_ref(),
            payload_bytes,
        ),
        Err(_) => false,
    };
    RequestSample {
        latency_nanos: started.elapsed().as_nanos(),
        succeeded,
    }
}

#[derive(Clone, Copy)]
struct ProcessReading {
    cpu_millis: u64,
    rss_bytes: u64,
}

#[derive(Clone, Copy)]
struct ProcessTreeReading {
    parent_cpu_millis: u64,
    child_cpu_millis: u64,
    child_count: usize,
}

fn process_tree_reading() -> Result<ProcessTreeReading, IoError> {
    let pid = get_current_pid().map_err(|error| IoError::other(error.to_string()))?;
    let mut system = System::new().map_err(IoError::other)?;
    system.refresh_processes(ProcessesToUpdate::All, true);
    let parent_cpu_millis = system
        .process(pid)
        .map(|process| process.accumulated_cpu_time())
        .ok_or_else(|| IoError::other("benchmark process is not visible to sysinfo"))?;
    let mut descendants = HashSet::from([pid]);
    loop {
        let mut changed = false;
        for (candidate, process) in system.processes() {
            if !descendants.contains(candidate)
                && process
                    .parent()
                    .is_some_and(|parent| descendants.contains(&parent))
            {
                descendants.insert(*candidate);
                changed = true;
            }
        }
        if !changed {
            break;
        }
    }
    let (child_cpu_millis, child_count) = system
        .processes()
        .iter()
        .filter(|(candidate, _)| descendants.contains(candidate) && **candidate != pid)
        .fold((0, 0), |(cpu_millis, count), (_, process)| {
            (cpu_millis + process.accumulated_cpu_time(), count + 1)
        });
    Ok(ProcessTreeReading {
        parent_cpu_millis,
        child_cpu_millis,
        child_count,
    })
}

struct ProcessMeter {
    system: System,
    pid: Pid,
}

impl ProcessMeter {
    fn new() -> Result<Self, IoError> {
        let pid = get_current_pid().map_err(|error| IoError::other(error.to_string()))?;
        let system = System::new().map_err(IoError::other)?;
        Ok(Self { system, pid })
    }

    fn sample(&mut self) -> Result<ProcessReading, IoError> {
        self.system.refresh_processes_specifics(
            ProcessesToUpdate::Some(&[self.pid]),
            true,
            ProcessRefreshKind::nothing().with_memory().with_cpu(),
        );
        self.system
            .process(self.pid)
            .map(|process| ProcessReading {
                cpu_millis: process.accumulated_cpu_time(),
                rss_bytes: process.memory(),
            })
            .ok_or_else(|| IoError::other("benchmark process is not visible to sysinfo"))
    }
}

struct ProcessSamples {
    start: ProcessReading,
    peak_rss_bytes: u64,
    at_load_stop: ProcessReading,
    two_seconds_after_stop: ProcessReading,
}

async fn collect_process_samples(
    mut stop: oneshot::Receiver<()>,
    ready: oneshot::Sender<()>,
) -> Result<ProcessSamples, IoError> {
    let mut meter = ProcessMeter::new()?;
    let start = meter.sample()?;
    ready
        .send(())
        .map_err(|_| IoError::other("load ended before process sampling started"))?;
    let mut peak_rss_bytes = start.rss_bytes;
    let mut ticker = interval(PROCESS_SAMPLE_INTERVAL);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            _ = ticker.tick() => {
                peak_rss_bytes = peak_rss_bytes.max(meter.sample()?.rss_bytes);
            }
            stopped = &mut stop => {
                stopped.map_err(|_| IoError::other("load stopped without notifying the process sampler"))?;
                break;
            }
        }
    }

    let at_load_stop = meter.sample()?;
    peak_rss_bytes = peak_rss_bytes.max(at_load_stop.rss_bytes);
    let sample_after = TokioInstant::now() + Duration::from_secs(2);
    sleep_until(sample_after).await;
    let two_seconds_after_stop = meter.sample()?;

    Ok(ProcessSamples {
        start,
        peak_rss_bytes,
        at_load_stop,
        two_seconds_after_stop,
    })
}

fn machine_metadata() -> Value {
    let mut system = System::new().ok();
    let (cpu_model, logical_cores, memory_bytes) =
        system.as_mut().map_or((None, None, None), |system| {
            system.refresh_cpu_all();
            system.refresh_memory();
            (
                system.cpus().first().map(|cpu| cpu.brand().to_owned()),
                available_parallelism().ok().map(usize::from),
                Some(system.total_memory()),
            )
        });
    json!({
        "cpuModel": cpu_model,
        "physicalCores": System::physical_core_count().ok(),
        "logicalCores": logical_cores,
        "memoryBytes": memory_bytes,
        "os": System::long_os_version().ok(),
    })
}

async fn stateless_load() -> Result<Value, Box<dyn Error>> {
    let parameters = StatelessParameters::from_environment()?;
    let (host, workflow_id, digest) = prepare_stateless_host(parameters).await?;
    let warmup = execute_public_request(
        Arc::clone(&host),
        workflow_id.clone(),
        parameters.payload_bytes,
    )
    .await;
    if !warmup.succeeded {
        return Err(
            IoError::other("stateless benchmark warmup returned an unexpected result").into(),
        );
    }

    let (stop_tx, stop_rx) = oneshot::channel();
    let (ready_tx, ready_rx) = oneshot::channel();
    let process_sampler = tokio::spawn(collect_process_samples(stop_rx, ready_tx));
    ready_rx
        .await
        .map_err(|_| IoError::other("process sampler stopped before the load began"))?;
    let mut requests = JoinSet::new();
    let permits = Arc::new(Semaphore::new(parameters.clients));
    let interval_nanos = 1_000_000_000u64 / parameters.rate as u64;
    let mut ticker = interval_at(
        TokioInstant::now(),
        Duration::from_nanos(interval_nanos.max(1)),
    );
    ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let started = TokioInstant::now();
    let deadline = started + Duration::from_secs(parameters.seconds as u64);
    let mut stopped_at = None;
    let mut stop_tx = Some(stop_tx);
    let mut offered = 0usize;
    let mut submitted = 0usize;
    let mut completed = 0usize;
    let mut succeeded = 0usize;
    let mut task_failures = 0usize;
    let mut latencies = Vec::with_capacity(parameters.rate * parameters.seconds);

    while stopped_at.is_none() || !requests.is_empty() {
        tokio::select! {
            _ = ticker.tick(), if stopped_at.is_none() => {
                let now = TokioInstant::now();
                if now >= deadline {
                    stopped_at = Some(now);
                    if let Some(stop_tx) = stop_tx.take() {
                        let _ = stop_tx.send(());
                    }
                    continue;
                }
                offered += 1;
                if let Ok(permit) = Arc::clone(&permits).try_acquire_owned() {
                    submitted += 1;
                    let request_host = Arc::clone(&host);
                    let request_workflow = workflow_id.clone();
                    let payload_bytes = parameters.payload_bytes;
                    requests.spawn(async move {
                        let _permit = permit;
                        execute_public_request(request_host, request_workflow, payload_bytes).await
                    });
                }
            }
            joined = requests.join_next(), if !requests.is_empty() => {
                match joined {
                    Some(Ok(sample)) => {
                        completed += 1;
                        succeeded += usize::from(sample.succeeded);
                        latencies.push(sample.latency_nanos);
                    }
                    Some(Err(_)) => task_failures += 1,
                    None => {}
                }
            }
        }
    }

    let stopped_at =
        stopped_at.ok_or_else(|| IoError::other("stateless load ended without a stop time"))?;
    let actual_seconds = stopped_at.duration_since(started).as_secs_f64();
    let expected_offers = parameters.rate * parameters.seconds;
    let process_samples = process_sampler.await??;
    let (p50, p95, p99) = latency_percentiles(&mut latencies);
    let host = Arc::try_unwrap(host)
        .map_err(|_| IoError::other("stateless benchmark still has active Host callers"))?;
    let host_close_succeeded = host.close().await.is_ok();

    let measurement = json!({
        "lane": "stateless_load",
        "payload": "public-sdk-linear-mapping-chain",
        "size": {
            "workflowNodes": parameters.nodes,
            "outputBytesPerNode": parameters.payload_bytes,
        },
        "boundary": "public Rust SDK run against one managed in-memory Host; workflow registration excluded",
        "cacheState": "one warmed managed Host and registered workflow per process",
        "warmupIterations": 1,
        "requestedSeconds": parameters.seconds,
        "actualLoadNanos": stopped_at.duration_since(started).as_nanos(),
        "clients": parameters.clients,
        "targetRatePerSecond": parameters.rate,
        "expectedOffers": expected_offers,
        "offeredRequests": offered,
        "generatorMissedOffers": expected_offers.saturating_sub(offered),
        "submittedRequests": submitted,
        "clientCapacityDrops": offered.saturating_sub(submitted),
        "completedRequests": completed,
        "successfulRequests": succeeded,
        "failedRequests": completed.saturating_sub(succeeded),
        "taskFailures": task_failures,
        "hostCloseSucceeded": host_close_succeeded,
        "throughputCallsPerSecond": if actual_seconds > 0.0 {
            json!(completed as f64 / actual_seconds)
        } else {
            Value::Null
        },
        "p50Nanos": p50,
        "p95Nanos": p95,
        "p99Nanos": p99,
        "outputBytes": parameters.payload_bytes,
        "providerIncluded": false,
        "startupIncluded": false,
        "workflowDigest": digest,
        "processCpuMillis": {
            "start": process_samples.start.cpu_millis,
            "loadStop": process_samples.at_load_stop.cpu_millis,
            "twoSecondsAfterStop": process_samples.two_seconds_after_stop.cpu_millis,
        },
        "rssBytes": {
            "start": process_samples.start.rss_bytes,
            "peakDuringLoad": process_samples.peak_rss_bytes,
            "twoSecondsAfterStop": process_samples.two_seconds_after_stop.rss_bytes,
        },
        "counters": {
            "nodes": completed.saturating_mul(parameters.nodes),
            "edges": completed.saturating_mul(parameters.nodes.saturating_sub(1)),
            "operations": completed,
        },
    });

    Ok(json!({
        "schemaVersion": 1,
        "benchmark": "host-public-api",
        "workloadRevision": "stateless-load-perf08-v2",
        "digest": digest,
        "iterations": completed,
        "warmupIterations": 1,
        "profile": profile_name(),
        "allocator": if cfg!(all(feature = "alloc-jemalloc", not(feature = "alloc-profile"), target_os = "linux")) { "jemalloc" } else { "system" },
        "featureSet": env::var("FLEKTOR_BENCH_FEATURES").unwrap_or_else(|_| "graph".into()),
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
        "machine": machine_metadata(),
        "boundary": "local public SDK and loopback Host",
        "providerIncluded": false,
        "measurements": [measurement],
    }))
}

fn latency_percentiles(samples: &mut [u128]) -> (Value, Value, Value) {
    if samples.is_empty() {
        return (Value::Null, Value::Null, Value::Null);
    }
    (
        json!(percentile(samples, 50)),
        json!(percentile(samples, 95)),
        json!(percentile(samples, 99)),
    )
}

#[cfg(feature = "alloc-profile")]
async fn stateless_alloc() -> Result<Value, Box<dyn Error>> {
    let parameters = StatelessParameters::from_environment()?;
    let (host, workflow_id, digest) = prepare_stateless_host(parameters).await?;
    let profiler = AllocationProfiler::start()?;
    let started = Instant::now();
    let result = host.run(workflow_id, json!({})).await?;
    let elapsed_nanos = started.elapsed().as_nanos();
    let succeeded = result_matches_payload(
        result.status.as_str(),
        result.output.as_ref(),
        parameters.payload_bytes,
    );
    drop(profiler);
    Arc::try_unwrap(host)
        .map_err(|_| IoError::other("stateless allocation run still has active Host callers"))?
        .close()
        .await?;
    if !succeeded {
        return Err(
            IoError::other("stateless allocation run returned an unexpected result").into(),
        );
    }
    Ok(json!({
        "schemaVersion": 1,
        "benchmark": "host-public-api",
        "workloadRevision": "stateless-load-perf08-v2",
        "digest": digest,
        "iterations": 1,
        "warmupIterations": 0,
        "profile": profile_name(),
        "featureSet": env::var("FLEKTOR_BENCH_FEATURES")
            .unwrap_or_else(|_| "graph,alloc-profile".into()),
        "git": {
            "commit": command_output("git", &["rev-parse", "HEAD"]),
            "dirty": command_output("git", &["status", "--porcelain"])
                .is_some_and(|status| !status.is_empty()),
        },
        "platform": {"os": env::consts::OS, "arch": env::consts::ARCH},
        "machine": machine_metadata(),
        "providerIncluded": false,
        "measurements": [{
            "lane": "stateless_alloc",
            "payload": "one-notification-completed-public-sdk-execution",
            "workflowNodes": parameters.nodes,
            "outputBytesPerNode": parameters.payload_bytes,
            "completion": "public SDK one-shot terminal result wait",
            "p50Nanos": elapsed_nanos,
            "measuredIterations": 1,
            "workflowDigest": digest,
            "allocationProfileFile": env::var("FLEKTOR_DHAT_OUTPUT")?,
        }],
    }))
}

fn measurement(lane: &str, mut samples: Vec<u128>, warmup: usize) -> Value {
    let elapsed = samples.iter().copied().sum::<u128>();
    let iterations = samples.len();
    json!({
        "lane": lane,
        "payload": "single-node-core-end",
        "size": Value::Null,
        "payloadBytes": 0,
        "warmupIterations": warmup,
        "measuredIterations": iterations,
        "repeatedCalls": 1,
        "boundary": if lane == "host_startup" {
            "public Flektor::create loopback host startup; SDK connection handshake included"
        } else {
            "public Rust SDK Worker start and terminal result over local HTTP/JSON Connect; Host startup and workflow registration excluded"
        },
        "cacheState": if lane == "public_execution" || lane == "public_execution_concurrent" {
            "one warmed loopback Host and registered workflow per process"
        } else {
            "new loopback Host and SDK Worker per measured sample"
        },
        "p50Nanos": percentile(&mut samples, 50),
        "p95Nanos": percentile(&mut samples, 95),
        "p99Nanos": percentile(&mut samples, 99),
        "throughputCallsPerSecond": if elapsed == 0 {
            Value::Null
        } else {
            json!(iterations as f64 / (elapsed as f64 / 1_000_000_000.0))
        },
        "outputBytes": 0,
        "providerIncluded": false,
        "startupIncluded": lane == "host_startup",
        "concurrency": if lane == "public_execution_concurrent" {
            RUN_FLOOR_CONCURRENCY
        } else {
            1
        },
        "counters": {"nodes": 1, "edges": 0, "operations": iterations}
    })
}

/// Starts the managed Host the recorded lanes measure: their boundary is the loopback listener
/// pair, so they opt into it now that `Flektor::create` serves the Host in memory.
async fn loopback_host() -> Result<Flektor, FlektorError> {
    session(SessionTransport::Loopback).await
}

async fn session(transport: SessionTransport) -> Result<Flektor, FlektorError> {
    Flektor::builder(Scope::new("test-org", "test-project", "test"))
        .transport(transport)
        .build()
        .await
}

/// Bytes and blocks the dhat profiler has counted since it started, across the process.
#[cfg(feature = "alloc-profile")]
#[derive(Clone, Copy)]
struct AllocationTotals {
    bytes: u64,
    blocks: u64,
}

#[cfg(feature = "alloc-profile")]
impl AllocationTotals {
    fn now() -> Self {
        let stats = HeapStats::get();
        Self {
            bytes: stats.total_bytes,
            blocks: stats.total_blocks,
        }
    }

    fn since(self, start: Self) -> Self {
        Self {
            bytes: self.bytes.saturating_sub(start.bytes),
            blocks: self.blocks.saturating_sub(start.blocks),
        }
    }
}

/// Latency samples and allocation totals of one operation over one transport.
#[derive(Default)]
struct OperationSamples {
    nanos: Vec<u128>,
    allocated_bytes: u64,
    allocated_blocks: u64,
}

impl OperationSamples {
    #[cfg(feature = "alloc-profile")]
    fn record_allocations(&mut self, allocated: AllocationTotals) {
        self.allocated_bytes += allocated.bytes;
        self.allocated_blocks += allocated.blocks;
    }

    fn measurement(mut self, transport: &str, operation: &str, warmup: usize) -> Value {
        let iterations = self.nanos.len();
        let per_call = |total: u64| {
            if cfg!(feature = "alloc-profile") && iterations > 0 {
                json!(total as f64 / iterations as f64)
            } else {
                Value::Null
            }
        };
        json!({
            "lane": "session_transport_calls",
            "transport": transport,
            "operation": operation,
            "warmupIterations": warmup,
            "measuredIterations": iterations,
            "p50Nanos": percentile(&mut self.nanos, 50),
            "p95Nanos": percentile(&mut self.nanos, 95),
            "p99Nanos": percentile(&mut self.nanos, 99),
            "allocatedBytesPerCall": per_call(self.allocated_bytes),
            "allocatedBlocksPerCall": per_call(self.allocated_blocks),
        })
    }
}

/// EMB-01 WP4: one register, one run (start and terminal result), and one get (execution snapshot)
/// per iteration, timed separately over each session transport.
async fn session_transport_calls(
    warmup: usize,
    iterations: usize,
) -> Result<(Vec<Value>, String), Box<dyn Error>> {
    let mut measurements = Vec::with_capacity(TRANSPORTS.len() * TRANSPORT_OPERATIONS.len());
    let mut digest = String::new();
    for (name, transport) in TRANSPORTS {
        let host = session(transport).await?;
        let mut operations: [OperationSamples; 3] = Default::default();
        for iteration in 0..(warmup + iterations) {
            let measured = iteration >= warmup;
            #[cfg(feature = "alloc-profile")]
            let allocation_start = AllocationTotals::now();
            let started = Instant::now();
            let registration = host.register(workflow_definition()).await?;
            let register_nanos = started.elapsed().as_nanos();
            #[cfg(feature = "alloc-profile")]
            let register_allocated = AllocationTotals::now().since(allocation_start);

            #[cfg(feature = "alloc-profile")]
            let allocation_start = AllocationTotals::now();
            let started = Instant::now();
            let handle = host
                .start(registration.workflow_id.clone(), json!({}))
                .await?;
            let result = handle.result().await?;
            let run_nanos = started.elapsed().as_nanos();
            #[cfg(feature = "alloc-profile")]
            let run_allocated = AllocationTotals::now().since(allocation_start);
            assert_eq!(result.status, ExecutionStatus::Succeeded);

            #[cfg(feature = "alloc-profile")]
            let allocation_start = AllocationTotals::now();
            let started = Instant::now();
            let snapshot = handle.snapshot().await?;
            let get_nanos = started.elapsed().as_nanos();
            #[cfg(feature = "alloc-profile")]
            let get_allocated = AllocationTotals::now().since(allocation_start);
            black_box(snapshot);

            if measured {
                operations[0].nanos.push(register_nanos);
                operations[1].nanos.push(run_nanos);
                operations[2].nanos.push(get_nanos);
                #[cfg(feature = "alloc-profile")]
                {
                    operations[0].record_allocations(register_allocated);
                    operations[1].record_allocations(run_allocated);
                    operations[2].record_allocations(get_allocated);
                }
            }
            digest = registration.digest;
        }
        host.close().await?;
        for (operation, samples) in TRANSPORT_OPERATIONS.iter().zip(operations) {
            measurements.push(samples.measurement(name, operation, warmup));
        }
    }
    Ok((measurements, digest))
}

async fn host_startup(warmup: usize, iterations: usize) -> Result<Vec<u128>, Box<dyn Error>> {
    let mut samples = Vec::with_capacity(iterations);
    for iteration in 0..(warmup + iterations) {
        let started = Instant::now();
        let host = loopback_host().await?;
        let elapsed = started.elapsed().as_nanos();
        host.close().await?;
        if iteration >= warmup {
            samples.push(elapsed);
        }
    }
    Ok(samples)
}

async fn public_execution(
    warmup: usize,
    iterations: usize,
) -> Result<(Vec<u128>, String), Box<dyn Error>> {
    let host = loopback_host().await?;
    let worker = &host;
    let registration = worker.register(workflow_definition()).await?;
    let mut samples = Vec::with_capacity(iterations);
    for iteration in 0..(warmup + iterations) {
        let started = Instant::now();
        let result = worker
            .start(registration.workflow_id.clone(), json!({}))
            .await?
            .result()
            .await?;
        let elapsed = started.elapsed().as_nanos();
        assert_eq!(result.status, ExecutionStatus::Succeeded);
        assert_eq!(result.output, Some(json!({"answer": 42})));
        black_box(result);
        if iteration >= warmup {
            samples.push(elapsed);
        }
    }
    let digest = registration.digest;
    host.close().await?;
    Ok((samples, digest))
}

async fn public_execution_concurrent(
    warmup_batches: usize,
    measured_batches: usize,
) -> Result<
    (
        Vec<u128>,
        Vec<u128>,
        String,
        ProcessTreeReading,
        ProcessTreeReading,
    ),
    Box<dyn Error>,
> {
    let host = Arc::new(loopback_host().await?);
    let registration = host.register(workflow_definition()).await?;
    let process_start = process_tree_reading()?;
    let mut samples = Vec::with_capacity(measured_batches * RUN_FLOOR_CONCURRENCY);
    let mut batch_durations = Vec::with_capacity(measured_batches);
    for batch in 0..(warmup_batches + measured_batches) {
        let batch_started = Instant::now();
        let mut calls = JoinSet::new();
        for _ in 0..RUN_FLOOR_CONCURRENCY {
            let host = Arc::clone(&host);
            let workflow_id = registration.workflow_id.clone();
            calls.spawn(async move {
                let started = Instant::now();
                let result = host
                    .run(workflow_id, json!({}))
                    .await
                    .map_err(|_error| IoError::other("concurrent public SDK execution failed"))?;
                if result.status != ExecutionStatus::Succeeded
                    || result.output != Some(json!({"answer": 42}))
                {
                    return Err(IoError::other("concurrent run-floor result was unexpected"));
                }
                Ok::<u128, IoError>(started.elapsed().as_nanos())
            });
        }
        while let Some(joined) = calls.join_next().await {
            let elapsed = joined??;
            if batch >= warmup_batches {
                samples.push(elapsed);
            }
        }
        if batch >= warmup_batches {
            batch_durations.push(batch_started.elapsed().as_nanos());
        }
    }
    let digest = registration.digest;
    let process_stop = process_tree_reading()?;
    Arc::try_unwrap(host)
        .map_err(|_| IoError::other("concurrent benchmark Host still has active callers"))?
        .close()
        .await?;
    Ok((
        samples,
        batch_durations,
        digest,
        process_start,
        process_stop,
    ))
}

fn concurrent_measurement(
    mut samples: Vec<u128>,
    batch_durations: &[u128],
    warmup_batches: usize,
    process_start: ProcessTreeReading,
    process_stop: ProcessTreeReading,
) -> Value {
    let measured_batches = batch_durations.len();
    let elapsed = batch_durations.iter().copied().sum::<u128>();
    let mut measurement = measurement(
        "public_execution_concurrent",
        take(&mut samples),
        warmup_batches,
    );
    measurement["repeatedCalls"] = json!(RUN_FLOOR_CONCURRENCY);
    measurement["measuredBatches"] = json!(measured_batches);
    measurement["throughputCallsPerSecond"] = if elapsed == 0 {
        Value::Null
    } else {
        json!(
            measured_batches as f64 * RUN_FLOOR_CONCURRENCY as f64
                / (elapsed as f64 / 1_000_000_000.0)
        )
    };
    measurement["batchDurationP50Nanos"] = json!(percentile(&mut batch_durations.to_vec(), 50));
    measurement["parentProcessCpuMillis"] = json!(
        process_stop
            .parent_cpu_millis
            .saturating_sub(process_start.parent_cpu_millis)
    );
    measurement["childHostProcessCpuMillis"] = json!(
        process_stop
            .child_cpu_millis
            .saturating_sub(process_start.child_cpu_millis)
    );
    measurement["childHostProcessCountAtStop"] = json!(process_stop.child_count);
    measurement
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    #[cfg(feature = "alloc-profile")]
    let _allocation_profiler = if env::var("FLEKTOR_BENCH_LANE").as_deref() == Ok("stateless_alloc")
    {
        None
    } else {
        Some(AllocationProfiler::start()?)
    };

    let output = env::args()
        .skip_while(|arg| arg != "--output")
        .nth(1)
        .unwrap_or_else(|| "target/profiling/host-public-results.json".into());
    let lane = env::var("FLEKTOR_BENCH_LANE").unwrap_or_else(|_| LANES[0].into());
    if !LANES.contains(&lane.as_str()) {
        return Err(IoError::new(
            ErrorKind::InvalidInput,
            format!("unsupported Host benchmark lane: {lane}"),
        )
        .into());
    }
    if env::var_os("FLEKTOR_BENCH_SIZE").is_some() {
        return Err(IoError::new(
            ErrorKind::InvalidInput,
            "Host benchmark lanes have no size selector",
        )
        .into());
    }
    if lane == "stateless_load" {
        #[cfg(feature = "alloc-profile")]
        return Err(IoError::new(
            ErrorKind::InvalidInput,
            "stateless_load must run without alloc-profile; use stateless_alloc for one profiled execution",
        )
        .into());
        #[cfg(not(feature = "alloc-profile"))]
        {
            let result = stateless_load().await?;
            write_result(&output, &result)?;
            return Ok(());
        }
    }
    if lane == "public_execution_concurrent" {
        let warmup_batches = env_usize("FLEKTOR_BENCH_WARMUP", 1).min(20);
        let measured_batches = env_usize("FLEKTOR_BENCH_ITERATIONS", 5).min(20);
        let (samples, batch_durations, digest, process_start, process_stop) =
            public_execution_concurrent(warmup_batches, measured_batches).await?;
        let result = json!({
            "schemaVersion": 1,
            "benchmark": "host-public-api",
            "workloadRevision": "perf11-b42-run-floor-v1",
            "digest": digest,
            "sourceTreeDigest": env::var("FLEKTOR_BENCH_SOURCE_TREE_DIGEST").ok(),
            "iterations": measured_batches,
            "warmupIterations": warmup_batches,
            "profile": profile_name(),
            "featureSet": env::var("FLEKTOR_BENCH_FEATURES").unwrap_or_else(|_| "graph".into()),
            "containerImageDigest": env::var("FLEKTOR_BENCH_CONTAINER_IMAGE_DIGEST").ok(),
            "rustc": command_output("rustc", &["--version"]),
            "targetTriple": command_output("rustc", &["-vV"]).and_then(|value| {
                value.lines().find_map(|line| line.strip_prefix("host: ")).map(str::to_owned)
            }),
            "git": {
                "commit": benchmark_source_commit(),
                "dirty": benchmark_source_dirty()
            },
            "platform": {"os": env::consts::OS, "arch": env::consts::ARCH},
            "boundary": "public Rust SDK start and terminal result; one warmed loopback Host",
            "providerIncluded": false,
            "measurements": [concurrent_measurement(
                samples,
                &batch_durations,
                warmup_batches,
                process_start,
                process_stop
            )]
        });
        write_result(&output, &result)?;
        return Ok(());
    }
    if lane == "stateless_alloc" {
        #[cfg(feature = "alloc-profile")]
        {
            let result = stateless_alloc().await?;
            write_result(&output, &result)?;
            return Ok(());
        }
        #[cfg(not(feature = "alloc-profile"))]
        return Err(IoError::new(
            ErrorKind::InvalidInput,
            "stateless_alloc requires the alloc-profile Cargo feature",
        )
        .into());
    }

    let warmup = env_usize("FLEKTOR_BENCH_WARMUP", 1);
    if lane == "session_transport_calls" {
        let iterations = env_usize("FLEKTOR_BENCH_ITERATIONS", 200).min(5_000);
        let (measurements, digest) = session_transport_calls(warmup, iterations).await?;
        let result = json!({
            "schemaVersion": 1,
            "benchmark": "host-public-api",
            "workloadRevision": "emb01-wp4-session-transport-v1",
            "digest": digest,
            "iterations": iterations,
            "warmupIterations": warmup,
            "profile": profile_name(),
            "featureSet": env::var("FLEKTOR_BENCH_FEATURES").unwrap_or_else(|_| "default".into()),
            "rustc": command_output("rustc", &["--version"]),
            "git": {
                "commit": benchmark_source_commit(),
                "dirty": benchmark_source_dirty()
            },
            "platform": {"os": env::consts::OS, "arch": env::consts::ARCH},
            "boundary": "public Rust SDK register, start and terminal result, and execution snapshot over the in-memory and loopback session transports; Host startup excluded",
            "providerIncluded": false,
            "measurements": measurements,
        });
        write_result(&output, &result)?;
        return Ok(());
    }
    let iterations = env_usize("FLEKTOR_BENCH_ITERATIONS", 5).min(20);

    let (samples, digest) = if lane == "host_startup" {
        (host_startup(warmup, iterations).await?, String::new())
    } else {
        let (samples, digest) = public_execution(warmup, iterations).await?;
        (samples, digest)
    };
    let measurements = vec![measurement(&lane, samples, warmup)];
    let result = json!({
        "schemaVersion": 1,
        "benchmark": "host-public-api",
        "workloadRevision": "host-api-v1",
        "digest": digest,
        "iterations": iterations,
        "warmupIterations": warmup,
        "profile": env::var("FLEKTOR_BENCH_PROFILE").unwrap_or_else(|_| {
            if cfg!(debug_assertions) { "debug".into() } else { "release".into() }
        }),
        "featureSet": env::var("FLEKTOR_BENCH_FEATURES").unwrap_or_else(|_| "default".into()),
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
        "boundary": "local public SDK and loopback Host",
        "providerIncluded": false,
        "measurements": measurements,
    });
    write_result(&output, &result)?;
    Ok(())
}

fn write_result(output: &str, result: &Value) -> Result<(), Box<dyn Error>> {
    if let Some(parent) = Path::new(output).parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }
    fs::write(output, serde_json::to_vec_pretty(result)?)?;
    println!("wrote {output}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::{
        ProcessTreeReading, RUN_FLOOR_CONCURRENCY, STATELESS_NODE_COUNTS, STATELESS_PAYLOAD_SIZES,
        WORKFLOW_ID, concurrent_measurement, stateless_workflow_definition, workflow_definition,
    };

    #[test]
    fn public_api_fixture_has_one_stable_terminal_node() {
        // Arrange
        let workflow = workflow_definition();

        // Act
        let workflow_id = workflow["workflow"]["id"].as_str();
        let entry = &workflow["workflow"]["entry"];
        let node = &workflow["nodes"][0];

        // Assert
        assert_eq!(workflow_id, Some(WORKFLOW_ID));
        assert_eq!(entry.as_array().map(Vec::len), Some(1));
        assert_eq!(entry[0], "finish");
        assert_eq!(node["operation"], "core.end");
        assert_eq!(node["input"], serde_json::json!({"answer": 42}));
    }

    #[test]
    fn concurrent_measurement_reports_batch_rate_and_process_cpu_deltas() {
        // Arrange
        let process_start = ProcessTreeReading {
            parent_cpu_millis: 100,
            child_cpu_millis: 200,
            child_count: 1,
        };
        let process_stop = ProcessTreeReading {
            parent_cpu_millis: 140,
            child_cpu_millis: 260,
            child_count: 2,
        };

        // Act
        let measurement = concurrent_measurement(
            vec![10, 20, 30],
            &[1_000_000_000, 1_000_000_000],
            1,
            process_start,
            process_stop,
        );

        // Assert
        assert_eq!(measurement["concurrency"], RUN_FLOOR_CONCURRENCY);
        assert_eq!(measurement["measuredBatches"], 2);
        assert_eq!(measurement["throughputCallsPerSecond"], 32.0);
        assert_eq!(measurement["parentProcessCpuMillis"], 40);
        assert_eq!(measurement["childHostProcessCpuMillis"], 60);
        assert_eq!(measurement["childHostProcessCountAtStop"], 2);
    }

    #[test]
    fn stateless_fixture_covers_requested_node_and_payload_sizes() {
        for node_count in STATELESS_NODE_COUNTS {
            for payload_bytes in STATELESS_PAYLOAD_SIZES {
                let workflow = stateless_workflow_definition(node_count, payload_bytes);
                let nodes = workflow["nodes"]
                    .as_array()
                    .expect("stateless workflow has nodes");
                assert_eq!(nodes.len(), node_count);
                assert_eq!(nodes[0]["operation"], "core.mapping");
                assert_eq!(
                    nodes[0]["input"]["payload"].as_str().map(str::len),
                    Some(payload_bytes)
                );
                assert_eq!(
                    nodes[1]["input"]["payload"],
                    "@node.node-000.output.payload"
                );
                assert_eq!(nodes[node_count - 1]["operation"], "core.end");
                assert_eq!(
                    nodes[node_count - 1]["input"]["payload"],
                    format!("@node.node-{:03}.output.payload", node_count - 2)
                );
                let edges = workflow["edges"]
                    .as_array()
                    .expect("stateless workflow has edges");
                assert_eq!(edges.len(), node_count - 1);
                assert_eq!(edges[0]["from"], "node-000");
                assert_eq!(edges[0]["to"], "node-001");
                assert_eq!(edges[node_count - 2]["to"], "finish");
            }
        }
    }
}
