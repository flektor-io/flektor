//! Measures decision-shaped stateless workflows through the public Rust SDK.

use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::error::Error;
use std::fs;
use std::hint::black_box;
use std::io::{Error as IoError, ErrorKind};
use std::iter::repeat_n;
use std::mem::take;
use std::net::{IpAddr, SocketAddr};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex as StdMutex, OnceLock, RwLock as StdRwLock};
use std::thread::available_parallelism;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use flektor_contracts::domain::context::NodeContext;
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::state::AssetRef;
use flektor_contracts::domain::workflow::WorkflowDocument;
use flektor_contracts::ports::{
    AssetResolverPort, EgressAuthorizer, EgressError, EgressPolicy, EgressResolver, OriginRule,
    PolicyEgressAuthorizer, Registry, ResolvedAsset, RuntimePorts,
};
#[cfg(feature = "postgres-state")]
use flektor_contracts::ports::{
    EngineMembershipConfig, EngineMembershipPort, FlowControlStorePort, SchedulerAdapter,
    StateStorePort, TimerPort,
};
use flektor_core::application::operators::BuiltinOperators;
use flektor_core::application::semantic::{AuthoringConverter, AuthoringWorkflow};
use flektor_core::application::validate::WorkflowDocumentIntoValidatedExt;
use flektor_data_validation::DataValidationConnector;
use flektor_decision_table::DecisionTableConnector;
use flektor_host::host::ConnectorAdapter;
#[cfg(feature = "postgres-state")]
use flektor_host::host::{PersistenceBundle, QueueBundle};
#[cfg(feature = "postgres-state")]
use flektor_host::storage_postgres_implementation::{
    PostgresJobQueue, PostgresMembership, PostgresOptions, PostgresScheduler, PostgresStateStore,
    PostgresStorage, PostgresTimer, PostgresTls, TlsMode,
};
use flektor_hosting_testkit::{
    FaultBehavior, FaultyHttpServer, SeededFaults, SeededLatencyProfile,
};
#[cfg(feature = "postgres-state")]
use flektor_plugin_sdk::SecretHandleResolver;
use flektor_plugin_sdk::{
    CAPABILITY_INVALID, CapabilityProvider, ConnectorPackage, ConnectorPackagePin,
    ConnectorProfile, ConnectorProviderBinding, HTTP_REQUEST_CAPABILITY, OperatorError,
};
use flektor_provider_http::{HttpProvider, package as http_package};
use flektor_runtime::adapters::plugin::{
    CapabilityConnectorKey, EgressAuthorizerConnectorKey, install_connector_package,
};
use flektor_runtime::execution::{
    ExecutionKernel, ExecutionResult as KernelExecutionResult, InProcessOptions, KernelContext,
    Signal, StartOptions,
};
#[cfg(feature = "postgres-state")]
use flektor_runtime::internal::VolatileStateStore;
#[cfg(feature = "postgres-state")]
use flektor_sdk::adapters::flow_control::StateBackedFlowControlStore;
use flektor_sdk::host::{AdapterBundle, HostComposition};
use flektor_sdk::host::{
    HostDurabilityOptions, HostExecutionOptions, HostQueueOptions, HostWorkerOptions, LimitSet,
};
use flektor_sdk::{
    ExecutionResult, Flektor, HostOptions, LimitOptions, PluginOptions, Scope, SdkExecutionRef,
    SecurityOptions, StorageOptions,
};
use flektor_sdk::{
    FlektorError, WorkflowRegistrationRequest, WorkflowRegistrationSource, WorkflowTarget,
};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use sysinfo::{Pid, ProcessRefreshKind, ProcessesToUpdate, System, get_current_pid};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader, Lines, stdin};
use tokio::net::lookup_host;
use tokio::process::{Child, ChildStdout, Command as TokioCommand};
use tokio::runtime::{Builder as RuntimeBuilder, Runtime};
use tokio::sync::mpsc::{self, error::TrySendError};
use tokio::sync::{Mutex as AsyncMutex, Notify, OwnedSemaphorePermit, Semaphore, oneshot};
use tokio::task::JoinSet;
use tokio::time::{
    Instant as TokioInstant, Interval, MissedTickBehavior, interval, interval_at, sleep, timeout,
};

#[cfg(feature = "alloc-profile")]
mod allocation_profile;

#[cfg(any(
    feature = "alloc-count",
    all(feature = "jemalloc-stats", target_os = "linux")
))]
#[allow(unsafe_code)]
mod allocation_count;

#[cfg(all(feature = "alloc-count", feature = "alloc-profile"))]
compile_error!("alloc-count and alloc-profile each install a global allocator; enable only one");

#[cfg(all(
    feature = "alloc-jemalloc",
    any(feature = "alloc-count", feature = "alloc-profile")
))]
compile_error!(
    "alloc-jemalloc replaces the global allocator; it cannot combine with allocation profiling"
);

/// Uses jemalloc on Linux when `alloc-jemalloc` is enabled (PERF-12 WP9 allocator comparison).
#[cfg(all(feature = "alloc-jemalloc", target_os = "linux"))]
#[global_allocator]
static GLOBAL_ALLOCATOR: Jemalloc = Jemalloc;

#[cfg(feature = "alloc-count")]
use allocation_count::AllocationCounts;

#[cfg(feature = "alloc-profile")]
use allocation_profile::AllocationProfiler;

#[cfg(feature = "stage-metrics")]
mod decision_stage_profile;

#[cfg(feature = "stage-metrics")]
use decision_stage_profile::StageTotals;

#[cfg(all(feature = "alloc-jemalloc", target_os = "linux"))]
use tikv_jemallocator::Jemalloc;

const WORKLOAD_REVISION: &str = "perf10-decision-workflow-v1";
const SUPPORTED_NODE_COUNTS: [usize; 8] = [40, 50, 80, 120, 160, 320, 640, 1000];
const BENCHMARK_LANE: &str = "decision_load";
const COMPACT_LANE: &str = "decision_load_compact";
const GLOBAL_ALLOCATOR_NAME: &str = if cfg!(all(feature = "alloc-jemalloc", target_os = "linux")) {
    "jemalloc"
} else {
    "system"
};
const ALLOCATION_LANE: &str = "decision_load_alloc";
const FIXTURE_FLAG: &str = "--internal-fault-fixture";
const STAGE_LANE: &str = "decision_stages";
const DIFFERENTIAL_LANE: &str = "decision_differential";
const INLINE_LANE: &str = "decision_inline_stages";
const RESPONSE_PREFIX: &str = r#"{"score":42,"padding":""#;
const RESPONSE_SUFFIX: &str = r#""}"#;
const BASE_URL_TOKEN: &str = "http://127.0.0.1:0";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum NodeKind {
    Http,
    Mapping,
    Match,
    Validation,
    Decision,
    DecimalMapping,
}

impl NodeKind {
    const ALL: [Self; 6] = [
        Self::Http,
        Self::Mapping,
        Self::Match,
        Self::Validation,
        Self::Decision,
        Self::DecimalMapping,
    ];

    const WEIGHTS: [usize; 6] = [15, 55, 10, 10, 5, 5];
}

#[derive(Clone, Copy)]
struct Parameters {
    nodes: usize,
    response_bytes: usize,
    registered_workflow_versions: usize,
    rate: usize,
    clients: usize,
    warmup_seconds: usize,
    seconds: usize,
    seed: u64,
    compact: bool,
    workflow_circuit_breaker: Option<bool>,
    workflow_router: bool,
    vcpus: usize,
    scheduled: bool,
    faults: FaultTuning,
}

impl Parameters {
    fn from_environment() -> Result<Self, IoError> {
        let lane = env::var("FLEKTOR_BENCH_LANE").unwrap_or_else(|_| BENCHMARK_LANE.into());
        let compact = match lane.as_str() {
            BENCHMARK_LANE => false,
            COMPACT_LANE => true,
            ALLOCATION_LANE | STAGE_LANE | DIFFERENTIAL_LANE | INLINE_LANE => false,
            _ => {
                return Err(IoError::new(
                    ErrorKind::InvalidInput,
                    "FLEKTOR_BENCH_LANE must be decision_load, decision_load_compact, decision_load_alloc, decision_stages, decision_differential, or decision_inline_stages",
                ));
            }
        };
        if let Ok(store) = env::var("FLEKTOR_BENCH_STORE")
            && store != "volatile"
            && !(cfg!(feature = "postgres-state") && store == "postgres")
        {
            return Err(IoError::new(
                ErrorKind::InvalidInput,
                "FLEKTOR_BENCH_STORE must be volatile, or postgres with the postgres-state feature",
            ));
        }
        let schedule = RateSchedule::from_environment()?;
        let rate = match &schedule {
            Some(schedule) => schedule.peak_rate(),
            None => env_usize("FLEKTOR_BENCH_RATE", 50)?,
        };
        let parameters = Self {
            nodes: env_usize("FLEKTOR_BENCH_NODES", 120)?,
            response_bytes: env_usize("FLEKTOR_BENCH_RESPONSE_BYTES", 50 * 1024)?,
            registered_workflow_versions: env_usize(
                "FLEKTOR_BENCH_REGISTERED_WORKFLOW_VERSIONS",
                1,
            )?,
            rate,
            clients: env_usize("FLEKTOR_BENCH_CLIENTS", rate.saturating_mul(2).max(16))?,
            warmup_seconds: env_usize_allow_zero("FLEKTOR_BENCH_WARMUP", 60)?,
            seconds: match &schedule {
                Some(schedule) => schedule.total_seconds(),
                None => env_usize("FLEKTOR_BENCH_SECONDS", 600)?,
            },
            seed: env_u64("FLEKTOR_BENCH_SEED", 39)?,
            compact,
            workflow_circuit_breaker: env_optional_bool("FLEKTOR_BENCH_WORKFLOW_CIRCUIT_BREAKER")?,
            workflow_router: env_optional_bool("FLEKTOR_BENCH_WORKFLOW_ROUTER")?.unwrap_or(false),
            vcpus: env_usize("FLEKTOR_BENCH_VCPUS", 2)?,
            scheduled: schedule.is_some(),
            faults: FaultTuning::from_environment()?,
        };
        if parameters.clients < parameters.rate || parameters.clients > 512 {
            return Err(IoError::new(
                ErrorKind::InvalidInput,
                "FLEKTOR_BENCH_CLIENTS must be between the target rate and 512",
            ));
        }
        if parameters.registered_workflow_versions > 1_000_000 {
            return Err(IoError::new(
                ErrorKind::InvalidInput,
                "FLEKTOR_BENCH_REGISTERED_WORKFLOW_VERSIONS must be between 1 and 1000000",
            ));
        }
        if !SUPPORTED_NODE_COUNTS.contains(&parameters.nodes) {
            return Err(IoError::new(
                ErrorKind::InvalidInput,
                "FLEKTOR_BENCH_NODES must be 40, 50, 80, 120, 160, 320, 640 or 1000",
            ));
        }
        if ![10, 50, 100].contains(&(parameters.response_bytes / 1024))
            || !parameters.response_bytes.is_multiple_of(1024)
        {
            return Err(IoError::new(
                ErrorKind::InvalidInput,
                "FLEKTOR_BENCH_RESPONSE_BYTES must be 10, 50 or 100 KiB",
            ));
        }
        if !(1..=RateSchedule::MAX_RATE).contains(&parameters.rate) {
            return Err(IoError::new(
                ErrorKind::InvalidInput,
                "FLEKTOR_BENCH_RATE must be between 1 and 256",
            ));
        }
        if ![1, 2, 4].contains(&parameters.vcpus) {
            return Err(IoError::new(
                ErrorKind::InvalidInput,
                "FLEKTOR_BENCH_VCPUS must be 1, 2 or 4",
            ));
        }
        Ok(parameters)
    }
}

struct VersionedWorkflowRegistration {
    document: Value,
    version: String,
}

impl WorkflowRegistrationSource for VersionedWorkflowRegistration {
    fn registration_request(
        &self,
        scope: &Scope,
        worker_id: &str,
    ) -> Result<WorkflowRegistrationRequest, FlektorError> {
        let mut registration = self.document.registration_request(scope, worker_id)?;
        registration.workflow_version.clone_from(&self.version);
        let request = registration
            .request
            .as_object_mut()
            .ok_or(FlektorError::MissingResponse(
                "workflow registration request",
            ))?;
        request.insert("workflowVersion".into(), json!(&self.version));
        request.insert(
            "idempotencyKey".into(),
            json!(format!(
                "flektor-rust-sdk-register-{}-{}",
                registration.workflow_id, self.version
            )),
        );
        Ok(registration)
    }
}

fn env_text(name: &str) -> Option<String> {
    env::var(name).ok()
}

fn env_usize(name: &str, default: usize) -> Result<usize, IoError> {
    let value = env_usize_allow_zero(name, default)?;
    if value == 0 {
        return Err(IoError::new(
            ErrorKind::InvalidInput,
            format!("{name} must be positive"),
        ));
    }
    Ok(value)
}

/// Optional per-origin limits for the HTTP provider, for PERF-12 WP8 diagnostics.
///
/// B39 sends every HTTP call to one origin, so the provider's default destination spacing and
/// concurrency apply to all of them together. Set values become the connector profile's
/// `flektor-http` provider settings; unset values keep the provider defaults.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct HttpDestinationTuning {
    max_concurrent: Option<usize>,
    requests_per_second: Option<u32>,
}

impl HttpDestinationTuning {
    const MAX_CONCURRENT: &'static str = "FLEKTOR_BENCH_HTTP_DESTINATION_CONCURRENCY";
    const REQUESTS_PER_SECOND: &'static str = "FLEKTOR_BENCH_HTTP_DESTINATION_RPS";

    fn from_environment() -> Result<Self, IoError> {
        Self::parse(
            env::var(Self::MAX_CONCURRENT).ok().as_deref(),
            env::var(Self::REQUESTS_PER_SECOND).ok().as_deref(),
        )
    }

    fn parse(
        max_concurrent: Option<&str>,
        requests_per_second: Option<&str>,
    ) -> Result<Self, IoError> {
        let max_concurrent = max_concurrent
            .map(|raw| {
                raw.parse::<usize>()
                    .ok()
                    .filter(|value| (1..=256).contains(value))
                    .ok_or_else(|| {
                        IoError::new(
                            ErrorKind::InvalidInput,
                            "FLEKTOR_BENCH_HTTP_DESTINATION_CONCURRENCY must be between 1 and 256",
                        )
                    })
            })
            .transpose()?;
        let requests_per_second = requests_per_second
            .map(|raw| {
                raw.parse::<u32>().map_err(|_| {
                    IoError::new(
                        ErrorKind::InvalidInput,
                        "FLEKTOR_BENCH_HTTP_DESTINATION_RPS must be a non-negative integer",
                    )
                })
            })
            .transpose()?;
        Ok(Self {
            max_concurrent,
            requests_per_second,
        })
    }

    /// Applies the limits to the HTTP provider that the benchmark registers with the Host. The
    /// Host does not build first-party providers, so the limits are applied here directly.
    fn apply(&self, provider: HttpProvider) -> Result<HttpProvider, OperatorError> {
        if self.max_concurrent.is_none() && self.requests_per_second.is_none() {
            return Ok(provider);
        }
        let mut destination = Map::new();
        if let Some(max_concurrent) = self.max_concurrent {
            destination.insert("maxConcurrent".into(), json!(max_concurrent));
        }
        if let Some(requests_per_second) = self.requests_per_second {
            destination.insert("requestsPerSecond".into(), json!(requests_per_second));
        }
        provider.configured(&json!({"destination": Value::Object(destination)}))
    }

    fn configured(&self) -> Value {
        json!({
            "maxConcurrent": self.max_concurrent,
            "requestsPerSecond": self.requests_per_second,
        })
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct HostTuning {
    worker_concurrency: Option<usize>,
    retained_payload_bytes: Option<usize>,
}

impl HostTuning {
    const WORKER_CONCURRENCY: &'static str = "FLEKTOR_BENCH_WORKER_CONCURRENCY";
    const RETAINED_PAYLOAD_BYTES: &'static str = "FLEKTOR_BENCH_RETAINED_PAYLOAD_BYTES";
    const MAX_WORKER_CONCURRENCY: usize = 4096;
    const JOBS_PER_TRANSITION: usize = 1024;
    const DEFAULT_QUEUE_CAPACITY: usize = 16_384;

    fn from_environment() -> Result<Self, IoError> {
        Self::parse(
            env::var(Self::WORKER_CONCURRENCY).ok().as_deref(),
            env::var(Self::RETAINED_PAYLOAD_BYTES).ok().as_deref(),
        )
    }

    fn parse(
        worker_concurrency: Option<&str>,
        retained_payload_bytes: Option<&str>,
    ) -> Result<Self, IoError> {
        let worker_concurrency = worker_concurrency
            .map(|raw| {
                raw.parse::<usize>()
                    .ok()
                    .filter(|value| (1..=Self::MAX_WORKER_CONCURRENCY).contains(value))
                    .ok_or_else(|| {
                        IoError::new(
                            ErrorKind::InvalidInput,
                            "FLEKTOR_BENCH_WORKER_CONCURRENCY must be between 1 and 4096",
                        )
                    })
            })
            .transpose()?;
        let retained_payload_bytes = retained_payload_bytes
            .map(|raw| {
                raw.parse::<usize>()
                    .ok()
                    .filter(|value| *value > 0)
                    .ok_or_else(|| {
                        IoError::new(
                            ErrorKind::InvalidInput,
                            "FLEKTOR_BENCH_RETAINED_PAYLOAD_BYTES must be a positive integer",
                        )
                    })
            })
            .transpose()?;
        Ok(Self {
            worker_concurrency,
            retained_payload_bytes,
        })
    }

    fn storage_options(&self) -> StorageOptions {
        let mut worker = HostWorkerOptions::default();
        let mut queue = HostQueueOptions::default();
        if let Some(concurrency) = self.worker_concurrency {
            worker.concurrency = Some(concurrency);
            queue.capacity = Some(self.queue_capacity(concurrency));
        }
        StorageOptions::default()
            .with_durability(
                HostDurabilityOptions::default(),
                worker,
                HostExecutionOptions::default(),
            )
            .with_queue(queue, Default::default())
    }

    fn limit_options(&self) -> LimitOptions {
        let limits = self.retained_payload_bytes.map(|bytes| LimitSet {
            retained_payload_bytes: Some(bytes),
            ..LimitSet::default()
        });
        LimitOptions::default().with_limits(limits)
    }

    fn queue_capacity(&self, concurrency: usize) -> usize {
        concurrency
            .saturating_mul(Self::JOBS_PER_TRANSITION)
            .saturating_add(1)
            .max(Self::DEFAULT_QUEUE_CAPACITY)
    }

    fn configured(&self) -> Value {
        json!({
            "workerConcurrency": self.worker_concurrency,
            "queueCapacity": self
                .worker_concurrency
                .map(|concurrency| self.queue_capacity(concurrency)),
            "retainedPayloadBytes": self.retained_payload_bytes,
        })
    }

    async fn effective(host: &Flektor) -> Result<Value, IoError> {
        let status = host
            .diagnostics()
            .host_status_with_runtime_safety()
            .await
            .map_err(|_| IoError::other("PERF10 Host status read failed"))?;
        Ok(json!({
            "workerConcurrency": status
                .status
                .worker
                .concurrency_available
                .then_some(status.status.worker.concurrency_effective),
            "retainedPayloadLimitBytes": status
                .retained_payloads
                .and_then(|retained| retained.limit_bytes),
        }))
    }
}

fn env_usize_allow_zero(name: &str, default: usize) -> Result<usize, IoError> {
    env::var(name).map_or(Ok(default), |raw| {
        raw.parse::<usize>().map_err(|_| {
            IoError::new(
                ErrorKind::InvalidInput,
                format!("{name} must be a non-negative integer"),
            )
        })
    })
}

fn env_u64(name: &str, default: u64) -> Result<u64, IoError> {
    env::var(name).map_or(Ok(default), |raw| {
        raw.parse::<u64>().map_err(|_| {
            IoError::new(
                ErrorKind::InvalidInput,
                format!("{name} must be a non-negative integer"),
            )
        })
    })
}

fn env_optional_bool(name: &str) -> Result<Option<bool>, IoError> {
    match env::var(name) {
        Ok(raw) => match raw.as_str() {
            "true" => Ok(Some(true)),
            "false" => Ok(Some(false)),
            _ => Err(IoError::new(
                ErrorKind::InvalidInput,
                format!("{name} must be true or false"),
            )),
        },
        Err(env::VarError::NotPresent) => Ok(None),
        Err(env::VarError::NotUnicode(_)) => Err(IoError::new(
            ErrorKind::InvalidInput,
            format!("{name} must be valid UTF-8"),
        )),
    }
}

fn node_counts(logic_nodes: usize) -> [usize; 6] {
    let total_weight = NodeKind::WEIGHTS.iter().sum::<usize>();
    let mut counts = [0; 6];
    let mut remainders = [0; 6];
    let mut assigned = 0;
    for index in 0..counts.len() {
        let numerator = logic_nodes * NodeKind::WEIGHTS[index];
        counts[index] = numerator / total_weight;
        remainders[index] = numerator % total_weight;
        assigned += counts[index];
    }
    while assigned < logic_nodes {
        let mut best = 0;
        for index in 1..remainders.len() {
            if remainders[index] > remainders[best] {
                best = index;
            }
        }
        counts[best] += 1;
        remainders[best] = 0;
        assigned += 1;
    }
    counts
}

fn kinds_for_nodes(nodes: usize, seed: u64) -> Vec<NodeKind> {
    let counts = node_counts(nodes.saturating_sub(1));
    let mut kinds = Vec::with_capacity(nodes.saturating_sub(1));
    for (index, kind) in NodeKind::ALL.into_iter().enumerate() {
        kinds.extend(repeat_n(kind, counts[index]));
    }
    let mut random = seed;
    for end in (1..kinds.len()).rev() {
        random = splitmix64(random);
        kinds.swap(end, random as usize % (end + 1));
    }
    kinds
}

fn projection_layers(mapping_count: usize) -> Vec<Vec<String>> {
    let mut layers = Vec::<Vec<String>>::new();
    let mut next_mapping = 0;
    let mut layer_width = 1;
    while next_mapping < mapping_count {
        let layer_end = next_mapping.saturating_add(layer_width).min(mapping_count);
        layers.push(
            (next_mapping..layer_end)
                .map(|index| format!("map-{index:03}"))
                .collect(),
        );
        next_mapping = layer_end;
        layer_width = layer_width % 8 + 1;
    }
    layers
}

fn response_body(bytes: usize) -> Result<Vec<u8>, IoError> {
    let fixed_bytes = RESPONSE_PREFIX.len() + RESPONSE_SUFFIX.len();
    if bytes < fixed_bytes {
        return Err(IoError::new(
            ErrorKind::InvalidInput,
            "response size is too small for the JSON fixture",
        ));
    }
    let padding = "x".repeat(bytes - fixed_bytes);
    let body = format!("{RESPONSE_PREFIX}{padding}{RESPONSE_SUFFIX}").into_bytes();
    if body.len() != bytes {
        return Err(IoError::other("HTTP fixture body length is inconsistent"));
    }
    Ok(body)
}

fn decision_asset() -> Value {
    let rules = (0..200)
        .map(|score| {
            json!({
                "id": format!("score-{score}"),
                "when": {"score": {"eq": score}},
                "then": {"decision": score % 7}
            })
        })
        .collect::<Vec<_>>();
    json!({
        "format": "flektor.decision-table/v1",
        "hitPolicy": "first",
        "inputs": [{"name": "score", "type": "integer"}],
        "outputs": [{"name": "decision", "type": "integer"}],
        "rules": rules,
        "default": {"decision": 0}
    })
}

fn node_reference(id: &str, path: &str) -> String {
    format!("@node.{id}.output.{path}")
}

/// A generated workflow: its definition, digest, HTTP node ids, and fault-server routes.
type GeneratedDocument = (Value, String, Vec<String>, BTreeMap<String, String>);

fn make_document(
    nodes: usize,
    response_bytes: usize,
    seed: u64,
    compact: bool,
) -> Result<GeneratedDocument, IoError> {
    let kinds = kinds_for_nodes(nodes, seed);
    let mut node_definitions = Vec::with_capacity(nodes);
    let mut http_ids = Vec::new();
    let mut delay_refs = BTreeMap::new();
    let mut validation_refs = Vec::new();
    let mut decision_refs = Vec::new();
    let mut match_refs = Vec::new();
    let mut decimal_refs = Vec::new();
    let mut decimal_index = 0;
    let mut http_index = 0;
    let mut match_index = 0;
    let mut validation_index = 0;
    let mut decision_index = 0;
    let mut shuffled_index = 0;

    let map_layers = if compact {
        Vec::new()
    } else {
        projection_layers(node_counts(nodes.saturating_sub(1))[1])
    };
    for (layer_index, layer) in map_layers.iter().enumerate() {
        let input_score = map_layers
            .get(layer_index.wrapping_sub(1))
            .and_then(|previous| previous.last())
            .map_or_else(
                || "@event.score".to_owned(),
                |id| node_reference(id, "score"),
            );
        for id in layer {
            node_definitions.push(json!({
                "id": id,
                "operation": "core.mapping",
                "input": {"score": input_score, "projection": "decision-workflow"}
            }));
        }
    }
    let score_reference = if compact || map_layers.is_empty() {
        "@event.score".to_owned()
    } else {
        node_reference(
            map_layers
                .last()
                .and_then(|layer| layer.last())
                .map(String::as_str)
                .unwrap_or(""),
            "score",
        )
    };

    for kind in kinds
        .iter()
        .copied()
        .filter(|kind| *kind != NodeKind::Mapping)
    {
        let shuffled_rank = shuffled_index;
        shuffled_index += 1;
        match kind {
            NodeKind::Http => {
                let id = format!("http-{http_index:03}");
                let route = format!("/response-{http_index:03}");
                let input_url = format!("{BASE_URL_TOKEN}{route}");
                node_definitions.push(json!({
                    "id": id,
                    "operation": "FLEKTOR.HTTP:REQUEST",
                    "input": {
                        "url": input_url,
                        "method": "GET",
                        "response": {"mode": "envelope"}
                    }
                }));
                delay_refs.insert(id.clone(), route);
                http_ids.push(id);
                http_index += 1;
            }
            NodeKind::Match => {
                let id = format!("match-{match_index:03}");
                node_definitions.push(json!({
                    "id": id,
                    "operation": "core.match",
                    "input": {
                        "selector": "@event.score",
                        "cases": [{"id": "decision-route", "branch": "accepted", "equals": "@event.score"}]
                    }
                }));
                match_refs.push((id.clone(), node_reference(&id, "branch")));
                match_index += 1;
            }
            NodeKind::Validation => {
                let id = format!("validate-{validation_index:03}");
                node_definitions.push(json!({
                    "id": id,
                    "operation": "FLEKTOR.DATA:VALIDATE",
                    "input": {
                        "schema": {"type": "integer", "minimum": 0, "maximum": 199},
                        "value": "@event.score",
                        "mode": "return"
                    }
                }));
                validation_refs.push((id.clone(), node_reference(&id, "valid")));
                validation_index += 1;
            }
            NodeKind::Decision => {
                let id = format!("decision-{decision_index:03}");
                let payload = decision_asset();
                let digest = ResolvedAsset::payload_digest(&payload)
                    .map_err(|_| IoError::other("decision table digest could not be computed"))?;
                node_definitions.push(json!({
                    "id": id,
                    "operation": "FLEKTOR.ASSET:DECISION_TABLE",
                    "input": {
                        "asset": {"id": "decision-workload", "version": 1, "digest": digest},
                        "values": {"score": "@event.score"}
                    }
                }));
                decision_refs.push((id.clone(), node_reference(&id, "output.decision")));
                decision_index += 1;
            }
            NodeKind::DecimalMapping => {
                let id = format!("decimal-{decimal_index:03}");
                node_definitions.push(json!({
                    "id": id,
                    "operation": "core.mapping",
                    "input": {
                        "score": "@event.score",
                        "calculated": {
                            "$decimal": {
                                "formula": "amount + offset",
                                "vars": {
                                    "amount": format!("{shuffled_rank}.15"),
                                    "offset": format!("{}.35", seed % 10)
                                },
                                "as": "string"
                            }
                        }
                    }
                }));
                decimal_refs.push((id.clone(), node_reference(&id, "calculated")));
                decimal_index += 1;
            }
            NodeKind::Mapping => {}
        }
    }

    let mut body = json!({
        "requestSeed": "@event.seed",
        "score": score_reference,
        "validations": validation_refs.iter().map(|(id, reference)| (id.clone(), json!(reference))).collect::<serde_json::Map<String, Value>>(),
        "decisions": decision_refs.iter().map(|(id, reference)| (id.clone(), json!(reference))).collect::<serde_json::Map<String, Value>>(),
        "routes": match_refs.iter().map(|(id, reference)| (id.clone(), json!(reference))).collect::<serde_json::Map<String, Value>>(),
        "decimals": decimal_refs.iter().map(|(id, reference)| (id.clone(), json!(reference))).collect::<serde_json::Map<String, Value>>(),
        "externalScores": http_ids.iter().map(|id| (id.clone(), json!(node_reference(id, "body.score")))).collect::<serde_json::Map<String, Value>>(),
        "externalDelays": delay_refs.keys().map(|id| (id.clone(), json!(node_reference(id, "headers.x-flektor-benchmark-delay-nanos")))).collect::<serde_json::Map<String, Value>>()
    });
    if let Some(object) = body.as_object_mut() {
        for value in object.values_mut() {
            if let Some(text) = value.as_str()
                && text.starts_with("@node.")
            {
                *value = Value::String(text.to_owned());
            }
        }
    }
    let end_id = "finish";
    node_definitions.push(json!({
        "id": end_id,
        "operation": "core.end",
        "input": {"kind": "http", "statusCode": 200, "headers": {}, "body": body}
    }));
    let logic_node_ids = node_definitions
        .iter()
        .filter_map(|node| node.get("id").and_then(Value::as_str))
        .filter(|id| *id != end_id)
        .map(str::to_owned)
        .collect::<Vec<_>>();
    let map_ids = map_layers
        .iter()
        .flatten()
        .cloned()
        .collect::<BTreeSet<_>>();
    let non_mapping_ids = logic_node_ids
        .iter()
        .filter(|id| !map_ids.contains(*id))
        .cloned()
        .collect::<Vec<_>>();
    let mut entries = map_layers.first().cloned().unwrap_or_default();
    entries.extend(non_mapping_ids.iter().cloned());
    if entries.is_empty() {
        entries.push(end_id.to_owned());
    }
    let mut edges = Vec::new();
    for adjacent_layers in map_layers.windows(2) {
        for to in &adjacent_layers[1] {
            edges.push(json!({"from": {"all": adjacent_layers[0]}, "to": to}));
        }
    }
    if !logic_node_ids.is_empty() {
        edges.push(json!({"from": {"all": logic_node_ids}, "to": end_id}));
    }
    let workflow_id = format!(
        "perf10-{}-{nodes}-{response_bytes}-{seed}",
        if compact { "compact" } else { "full" }
    );
    let definition = json!({
        "apiVersion": "1.0.0",
        "workflow": {"id": workflow_id, "entry": entries},
        "nodes": node_definitions,
        "edges": edges
    });
    let bytes = serde_json::to_vec(&definition)
        .map_err(|_| IoError::other("decision workload serialization failed"))?;
    let digest = format!("sha256:{}", hex::encode(Sha256::digest(bytes)));
    Ok((definition, digest, http_ids, delay_refs))
}

fn splitmix64(mut value: u64) -> u64 {
    value = value.wrapping_add(0x9e37_79b9_7f4a_7c15);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

fn workflow_circuit_breaker_variant(
    mut definition: Value,
    enabled: bool,
) -> Result<(Value, String), IoError> {
    let workflow = definition
        .get_mut("workflow")
        .and_then(Value::as_object_mut)
        .ok_or_else(|| IoError::other("benchmark workflow header is missing"))?;
    workflow.insert("responseNode".into(), json!("finish"));
    if enabled {
        workflow.insert("policies".into(), json!({"circuitBreaker": {}}));
    }
    let bytes = serde_json::to_vec(&definition)
        .map_err(|_| IoError::other("decision workload serialization failed"))?;
    let digest = format!("sha256:{}", hex::encode(Sha256::digest(bytes)));
    Ok((definition, digest))
}

fn workflow_router_definition(child_workflow_id: &str) -> Result<(Value, String), IoError> {
    let definition = json!({
        "apiVersion": "1.0.0",
        "workflow": {
            "id": format!("lang02-router-{child_workflow_id}"),
            "entry": ["route"],
            "responseNode": "finish"
        },
        "nodes": [
            {
                "id": "route",
                "operation": "workflow_call",
                "input": {
                    "workflowId": child_workflow_id,
                    "version": {"$weightedPick": {
                        "value": "@event.seed",
                        "salt": "lang02-b39",
                        "choices": [["1.0.0", 1], ["2.0.0", 1]]
                    }},
                    "event": {"score": "@event.score", "seed": "@event.seed"}
                }
            },
            {
                "id": "finish",
                "operation": "end",
                "input": {
                    "kind": "@node.route.output.kind",
                    "statusCode": "@node.route.output.statusCode",
                    "headers": "@node.route.output.headers",
                    "body": "@node.route.output.body",
                    "childExecutionId": "@node.route.output.executionId",
                    "childRunId": "@node.route.output.runId"
                }
            }
        ],
        "edges": [{"from": "route", "to": "finish"}]
    });
    let bytes = serde_json::to_vec(&definition)
        .map_err(|_| IoError::other("workflow router serialization failed"))?;
    let digest = format!("sha256:{}", hex::encode(Sha256::digest(bytes)));
    Ok((definition, digest))
}

fn workload_digest(
    nodes: usize,
    response_bytes: usize,
    seed: u64,
    compact: bool,
) -> Result<String, IoError> {
    let descriptor = json!({
        "compact": compact,
        "layerWidths": [1, 2, 3, 4, 5, 6, 7, 8],
        "nodes": nodes,
        "responseBytes": response_bytes,
        "revision": WORKLOAD_REVISION,
        "ruleCount": 200,
        "seed": seed,
        "weights": NodeKind::WEIGHTS,
        "terminalKind": "http"
    });
    let bytes = serde_json::to_vec(&descriptor)
        .map_err(|_| IoError::other("workload descriptor serialization failed"))?;
    Ok(format!("sha256:{}", hex::encode(Sha256::digest(bytes))))
}

struct WorkloadAssets {
    asset: ResolvedAsset,
}

#[async_trait]
impl AssetResolverPort for WorkloadAssets {
    async fn resolve(
        &self,
        _context: &NodeContext,
        reference: &AssetRef,
    ) -> Result<ResolvedAsset, CoreError> {
        if reference.id != self.asset.reference.id
            || reference.version != self.asset.reference.version
        {
            return Err(CoreError::InvalidCommand {
                reason: "benchmark asset is not registered".into(),
            });
        }
        Ok(self.asset.clone())
    }
}

async fn build_host(egress_origin: String, tuning: HostTuning) -> Result<Flektor, Box<dyn Error>> {
    let http_package = http_package();
    let validation_package = DataValidationConnector::package();
    let decision_package = DecisionTableConnector::package();
    let provider = HttpProvider::new([HTTP_REQUEST_CAPABILITY])
        .map_err(|_| IoError::other("PERF10 HTTP provider initialization failed"))?
        .into_capability_provider()
        .map_err(|_| IoError::other("PERF10 HTTP provider binding failed"))?;
    let catalog = provider.catalog();
    let capability = catalog
        .capability(HTTP_REQUEST_CAPABILITY)
        .ok_or_else(|| IoError::other("HTTP capability descriptor is missing"))?;
    let binding = ConnectorProviderBinding::from_descriptor(catalog.provider.clone(), capability);
    let packages = [&http_package, &validation_package, &decision_package];
    let package_pins = packages
        .iter()
        .map(|package| ConnectorPackagePin::from_package(*package))
        .collect::<Vec<_>>();
    let permissions = packages
        .iter()
        .flat_map(|package| package.manifest().permissions.iter().cloned())
        .collect::<BTreeSet<_>>();
    let destination = HttpDestinationTuning::from_environment()?;
    let profile = ConnectorProfile {
        packages: package_pins,
        bindings: vec![binding],
        permissions,
        allow_egress: true,
        ..Default::default()
    };
    let payload = decision_asset();
    let digest = ResolvedAsset::payload_digest(&payload)
        .map_err(|_| IoError::other("PERF10 decision asset digest failed"))?;
    let assets: Arc<dyn AssetResolverPort> = Arc::new(WorkloadAssets {
        asset: ResolvedAsset {
            reference: AssetRef {
                id: "decision-workload".into(),
                version: 1,
                digest: Some(digest),
            },
            payload,
        },
    });
    let options = HostOptions::builder()
        .plugins(PluginOptions::default().with_connectors(Vec::new(), Some(profile), Vec::new()))
        .security(SecurityOptions::default().with_egress(vec![egress_origin], true))
        .storage(tuning.storage_options())
        .limits(tuning.limit_options())
        .build()
        .map_err(|_| IoError::other("PERF10 Host options are invalid"))?;
    let extensions = AdapterBundle::new()
        .port(
            "http",
            Arc::new(ConnectorAdapter::new("http", Arc::new(()))),
        )
        .port("asset_registry", assets);
    let composition = DurableStore::composition(extensions)
        .await?
        .inline_chain_limit(
            env::var("FLEKTOR_BENCH_INLINE_CHAIN")
                .ok()
                .and_then(|value| value.parse().ok())
                .unwrap_or(0),
        )
        .install_connector(http_package)
        .install_connector(validation_package)
        .install_connector(decision_package)
        .register_connector_provider(move |context| {
            let provider = destination
                .apply(HttpProvider::new([HTTP_REQUEST_CAPABILITY])?)?
                .with_egress_authorizer(context.egress_authorizer())
                .into_capability_provider()
                .map_err(|_| {
                    OperatorError::new(CAPABILITY_INVALID, "PERF10 HTTP provider binding failed")
                })?;
            Ok(Arc::new(provider) as Arc<dyn CapabilityProvider>)
        });
    let host = Flektor::builder(Scope::new("local", "decision", "perf10"))
        .options(options)
        .composition(composition)
        .build()
        .await
        .map_err(|_| IoError::other("PERF10 Host composition build failed"))?;
    Ok(host)
}

fn profile_latency(seed: u64) -> Result<SeededLatencyProfile, IoError> {
    let millis = |name: &str, default| -> Result<Duration, IoError> {
        let value = env_usize(name, default)?;
        Ok(Duration::from_millis(value as u64))
    };
    SeededLatencyProfile::new(
        seed,
        millis("FLEKTOR_BENCH_HTTP_P50_MS", 80)?,
        millis("FLEKTOR_BENCH_HTTP_P95_MS", 200)?,
        millis("FLEKTOR_BENCH_HTTP_P99_MS", 300)?,
    )
    .map_err(|_| {
        IoError::new(
            ErrorKind::InvalidInput,
            "HTTP latency percentiles are invalid",
        )
    })
}

async fn start_fault_server(
    routes: &BTreeMap<String, String>,
    response_bytes: usize,
    seed: u64,
    faults: FaultTuning,
) -> Result<FaultyHttpServer, Box<dyn Error>> {
    let body = response_body(response_bytes)?;
    let profile = profile_latency(seed)?;
    let seeded_faults = faults.seeded(seed)?;
    let routes = routes
        .values()
        .map(|route| {
            let behavior = if faults.is_enabled() {
                FaultBehavior::RespondWithSeededFaults {
                    status: 200,
                    body: body.clone(),
                    profile,
                    faults: seeded_faults,
                }
            } else {
                FaultBehavior::RespondWithSeededLatency {
                    status: 200,
                    body: body.clone(),
                    profile,
                }
            };
            (route.clone(), behavior)
        })
        .collect::<Vec<_>>();
    Ok(FaultyHttpServer::start(routes).await?)
}

fn inject_base_url(definition: &mut Value, base_url: &str) {
    if let Some(nodes) = definition.get_mut("nodes").and_then(Value::as_array_mut) {
        for node in nodes {
            if let Some(url) = node
                .pointer("/input/url")
                .and_then(Value::as_str)
                .map(str::to_owned)
                && let Some(url_value) = node.pointer_mut("/input/url")
            {
                *url_value = Value::String(url.replace(BASE_URL_TOKEN, base_url));
            }
        }
    }
}

struct FaultFixture {
    child: Child,
    address: SocketAddr,
    pid: Pid,
    lines: Lines<BufReader<ChildStdout>>,
}

impl FaultFixture {
    async fn start() -> Result<Self, Box<dyn Error>> {
        let mut child = TokioCommand::new(env::current_exe()?)
            .arg(FIXTURE_FLAG)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;
        let pid = child
            .id()
            .map(Pid::from_u32)
            .ok_or_else(|| IoError::other("benchmark fault fixture exited at startup"))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| IoError::other("benchmark fault fixture stdout is unavailable"))?;
        let mut lines = BufReader::new(stdout).lines();
        let address = timeout(Duration::from_secs(15), lines.next_line())
            .await??
            .ok_or_else(|| IoError::other("benchmark fault fixture did not report readiness"))?
            .parse()?;
        Ok(Self {
            child,
            address,
            pid,
            lines,
        })
    }

    /// Stops the fixture and returns how many seeded requests it served.
    async fn shutdown(mut self) -> Result<u64, Box<dyn Error>> {
        drop(self.child.stdin.take());
        let served = timeout(Duration::from_secs(15), self.lines.next_line())
            .await??
            .ok_or_else(|| IoError::other("benchmark fault fixture did not report its count"))?
            .parse::<u64>()?;
        if !timeout(Duration::from_secs(15), self.child.wait())
            .await??
            .success()
        {
            return Err(IoError::other("benchmark fault fixture exited unsuccessfully").into());
        }
        Ok(served)
    }
}

async fn run_fault_fixture() -> Result<(), Box<dyn Error>> {
    let parameters = Parameters::from_environment()?;
    let (_, _, _, routes) = make_document(
        parameters.nodes,
        parameters.response_bytes,
        parameters.seed,
        parameters.compact,
    )?;
    let server = start_fault_server(
        &routes,
        parameters.response_bytes,
        parameters.seed,
        parameters.faults,
    )
    .await?;
    println!("{}", server.address());
    // The parent owns the pipe. EOF also ends the fixture if the parent exits early.
    let _ = stdin().read(&mut [0]).await?;
    println!("{}", server.seeded_requests());
    server.shutdown().await?;
    Ok(())
}

struct ExpectedOutput {
    http_ids: Vec<String>,
    validations: usize,
    decimals: BTreeMap<String, String>,
    workflow_router: bool,
}

impl ExpectedOutput {
    fn new(nodes: usize, seed: u64, http_ids: Vec<String>, workflow_router: bool) -> Self {
        let kinds = kinds_for_nodes(nodes, seed);
        let decimals = kinds
            .iter()
            .filter(|&&kind| kind != NodeKind::Mapping)
            .enumerate()
            .filter_map(|(rank, &kind)| (kind == NodeKind::DecimalMapping).then_some(rank))
            .enumerate()
            .map(|(index, rank)| {
                (
                    format!("decimal-{index:03}"),
                    format!("{}.5", rank as u64 + seed % 10),
                )
            })
            .collect();
        let validations = kinds
            .iter()
            .filter(|&&kind| kind == NodeKind::Validation)
            .count();
        Self {
            http_ids,
            validations,
            decimals,
            workflow_router,
        }
    }

    fn matches(&self, result: &ExecutionResult, seed: u64) -> bool {
        let Some(body) = result.output.as_ref().and_then(|output| output.get("body")) else {
            return false;
        };
        body.get("score").and_then(Value::as_u64) == Some(seed % 200)
            && body
                .get("validations")
                .and_then(Value::as_object)
                .is_some_and(|values| {
                    values.len() == self.validations
                        && values.values().all(|value| value.as_bool() == Some(true))
                })
            && body
                .get("decimals")
                .and_then(Value::as_object)
                .is_some_and(|values| {
                    values.len() == self.decimals.len()
                        && self.decimals.iter().all(|(id, expected)| {
                            values.get(id).and_then(Value::as_str) == Some(expected.as_str())
                        })
                })
            && external_response_scores_are_valid(result, &self.http_ids)
    }
}

fn execution_input(seed: u64) -> Value {
    static PADDING: OnceLock<Value> = OnceLock::new();
    let padding = PADDING.get_or_init(event_padding);
    if padding.is_null() {
        return json!({"score": seed % 200, "seed": seed});
    }
    json!({"score": seed % 200, "seed": seed, "padding": padding})
}

/// Records that enlarge the event by `FLEKTOR_BENCH_EVENT_PADDING_BYTES`; no node reads them.
#[expect(clippy::expect_used, reason = "an invalid setting stops the run")]
fn event_padding() -> Value {
    let bytes = env_usize_allow_zero("FLEKTOR_BENCH_EVENT_PADDING_BYTES", 0)
        .expect("FLEKTOR_BENCH_EVENT_PADDING_BYTES must be a non-negative integer");
    let record = json!({"id": 1_000_000, "name": "padding-record", "tags": ["a", "b"]});
    let count = bytes / record.to_string().len();
    if count == 0 {
        return Value::Null;
    }
    Value::Array(vec![record; count])
}

#[derive(Default)]
struct ExecutionSample {
    end_to_end_nanos: u128,
    critical_external_nanos: u128,
    succeeded: bool,
    missing_trace: bool,
    missing_external_delays: bool,
    incomplete_critical_path: bool,
    post_processing_nanos: u128,
    error_code: Option<String>,
    request: u64,
}

fn external_critical_path(trace: &Value, delays: &BTreeMap<String, u128>) -> Option<u128> {
    let mut nodes = trace
        .get("nodes")?
        .as_array()?
        .iter()
        .map(|node| node.get("nodeId")?.as_str())
        .collect::<Option<Vec<_>>>()?;
    if !nodes.contains(&"finish") || delays.keys().any(|id| !nodes.contains(&id.as_str())) {
        return None;
    }
    let mut predecessors = BTreeMap::<&str, Vec<&str>>::new();
    for edge in trace.get("edges")?.as_array()? {
        let from = edge.get("fromNode")?.as_str()?;
        let to = edge.get("toNode")?.as_str()?;
        predecessors.entry(to).or_default().push(from);
    }
    if delays.keys().any(|id| {
        predecessors
            .get("finish")
            .is_none_or(|parents| !parents.contains(&id.as_str()))
    }) {
        return None;
    }
    let mut path_costs = BTreeMap::<&str, u128>::new();
    while !nodes.is_empty() {
        let index = nodes.iter().position(|node| {
            predecessors
                .get(node)
                .is_none_or(|parents| parents.iter().all(|parent| path_costs.contains_key(parent)))
        })?;
        let node = nodes.remove(index);
        let parent_cost = predecessors
            .get(node)
            .into_iter()
            .flatten()
            .filter_map(|parent| path_costs.get(parent).copied())
            .max()
            .unwrap_or(0);
        let cost = parent_cost.saturating_add(delays.get(node).copied().unwrap_or(0));
        if path_costs.insert(node, cost).is_some() {
            return None;
        }
    }
    path_costs.get("finish").copied()
}

fn delay_values(result: &ExecutionResult, http_ids: &[String]) -> BTreeMap<String, u128> {
    let Some(output) = result.output.as_ref() else {
        return BTreeMap::new();
    };
    let delay_object = output
        .pointer("/body/externalDelays")
        .and_then(Value::as_object);
    http_ids
        .iter()
        .filter_map(|id| {
            delay_object
                .and_then(|object| object.get(id))
                .and_then(|value| {
                    value
                        .as_str()
                        .or_else(|| value.as_array()?.first()?.as_str())
                })
                .filter(|value| value.bytes().all(|byte| byte.is_ascii_digit()))
                .and_then(|value| value.parse::<u128>().ok())
                .filter(|nanos| *nanos < (1_u128 << 53))
                .map(|nanos| (id.clone(), nanos))
        })
        .collect()
}

fn external_response_scores_are_valid(result: &ExecutionResult, http_ids: &[String]) -> bool {
    let Some(scores) = result
        .output
        .as_ref()
        .and_then(|output| output.pointer("/body/externalScores"))
        .and_then(Value::as_object)
    else {
        return false;
    };
    scores.len() == http_ids.len()
        && http_ids.iter().all(|id| {
            scores
                .get(id)
                .and_then(Value::as_u64)
                .is_some_and(|score| score <= 199)
        })
}

async fn execute_one(
    host: Arc<Flektor>,
    workflow_target: WorkflowTarget,
    seed: u64,
    scheduled_at: Instant,
    expected: Arc<ExpectedOutput>,
) -> ExecutionSample {
    let result = host.run(workflow_target, execution_input(seed)).await;
    let end_to_end_nanos = scheduled_at.elapsed().as_nanos();
    match result {
        Ok(result) => {
            let post_processing = Instant::now();
            let delays = delay_values(&result, &expected.http_ids);
            let routed_child_trace = if expected.workflow_router {
                let execution = result.output.as_ref().and_then(|output| {
                    Some(SdkExecutionRef::new(
                        output.get("childExecutionId")?.as_str()?,
                        output.get("childRunId")?.as_str()?,
                    ))
                });
                match execution {
                    Some(execution) => match host.executions().trace(execution).await.ok() {
                        Some(Value::String(serialized)) => serde_json::from_str(&serialized).ok(),
                        trace => trace,
                    },
                    None => None,
                }
            } else {
                None
            };
            let trace = if expected.workflow_router {
                routed_child_trace.as_ref()
            } else {
                result.trace.as_ref()
            }
            .filter(|trace| !trace.is_null());
            let critical_path = trace.and_then(|trace| external_critical_path(trace, &delays));
            let missing_external_delays = delays.len() != expected.http_ids.len();
            let succeeded = result.status.as_str() == "succeeded"
                && expected.matches(&result, seed)
                && !missing_external_delays
                && critical_path.is_some();
            let error_code = result
                .error
                .map(|error| error.code.to_string())
                .or_else(|| (!succeeded).then(|| "PERF10_RESULT_INCOMPLETE".into()));
            ExecutionSample {
                end_to_end_nanos,
                critical_external_nanos: critical_path.unwrap_or(0),
                succeeded,
                missing_trace: trace.is_none(),
                missing_external_delays,
                incomplete_critical_path: trace.is_some() && critical_path.is_none(),
                post_processing_nanos: post_processing.elapsed().as_nanos(),
                error_code,
                request: seed,
            }
        }
        Err(error) => ExecutionSample {
            end_to_end_nanos,
            request: seed,
            error_code: Some(error.to_envelope().code.to_string()),
            ..ExecutionSample::default()
        },
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct RatePhase {
    seconds: usize,
    rate: usize,
}

/// Offered-rate phases of one load window; the default is a single constant phase.
#[derive(Clone, Debug, PartialEq, Eq)]
struct RateSchedule {
    phases: Vec<RatePhase>,
}

impl RateSchedule {
    const ENVIRONMENT: &'static str = "FLEKTOR_BENCH_RATE_SCHEDULE";
    const MAX_RATE: usize = 256;
    const MAX_PHASES: usize = 16;
    const MAX_SECONDS: usize = 7_200;

    fn constant(rate: usize, seconds: usize) -> Self {
        Self {
            phases: vec![RatePhase { seconds, rate }],
        }
    }

    fn from_environment() -> Result<Option<Self>, IoError> {
        env::var(Self::ENVIRONMENT)
            .ok()
            .map(|raw| Self::parse(&raw))
            .transpose()
    }

    /// Parses `seconds:rate` pairs separated by commas, for example `120:25,60:125,300:25`.
    fn parse(raw: &str) -> Result<Self, IoError> {
        let invalid = || {
            IoError::new(
                ErrorKind::InvalidInput,
                "FLEKTOR_BENCH_RATE_SCHEDULE must list seconds:rate pairs, at most 16, with rates from 1 to 256 and at most 7200 seconds in total",
            )
        };
        let phases = raw
            .split(',')
            .map(|pair| {
                let (seconds, rate) = pair.trim().split_once(':').ok_or_else(invalid)?;
                let seconds = seconds.parse::<usize>().map_err(|_| invalid())?;
                let rate = rate.parse::<usize>().map_err(|_| invalid())?;
                if seconds == 0 || !(1..=Self::MAX_RATE).contains(&rate) {
                    return Err(invalid());
                }
                Ok(RatePhase { seconds, rate })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let schedule = Self { phases };
        if schedule.phases.len() > Self::MAX_PHASES || schedule.total_seconds() > Self::MAX_SECONDS
        {
            return Err(invalid());
        }
        Ok(schedule)
    }

    fn total_seconds(&self) -> usize {
        self.phases.iter().map(|phase| phase.seconds).sum()
    }

    fn peak_rate(&self) -> usize {
        self.phases
            .iter()
            .map(|phase| phase.rate)
            .max()
            .unwrap_or(0)
    }

    fn first_rate(&self) -> usize {
        self.phases.first().map_or(0, |phase| phase.rate)
    }

    /// Returns the phase index that covers `elapsed`, or `None` past the last phase.
    fn phase_index_at(&self, elapsed: Duration) -> Option<usize> {
        let mut end = Duration::ZERO;
        self.phases.iter().position(|phase| {
            end += Duration::from_secs(phase.seconds as u64);
            elapsed < end
        })
    }

    fn to_json(&self) -> Value {
        Value::Array(
            self.phases
                .iter()
                .map(|phase| json!({"seconds": phase.seconds, "rate": phase.rate}))
                .collect(),
        )
    }
}

/// Error and slow-response ratios of the fault server; every ratio defaults to zero.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct FaultTuning {
    error_per_mille: u16,
    slow_per_mille: u16,
    slow_millis: u64,
}

impl FaultTuning {
    const ERROR_RATIO: &'static str = "FLEKTOR_BENCH_FAULT_ERROR_RATIO";
    const SLOW_RATIO: &'static str = "FLEKTOR_BENCH_FAULT_SLOW_RATIO";
    const SLOW_MS: &'static str = "FLEKTOR_BENCH_FAULT_SLOW_MS";
    const DEFAULT_SLOW_MILLIS: u64 = 2_000;

    fn from_environment() -> Result<Self, IoError> {
        Self::parse(
            env::var(Self::ERROR_RATIO).ok().as_deref(),
            env::var(Self::SLOW_RATIO).ok().as_deref(),
            env::var(Self::SLOW_MS).ok().as_deref(),
        )
    }

    fn parse(
        error_ratio: Option<&str>,
        slow_ratio: Option<&str>,
        slow_millis: Option<&str>,
    ) -> Result<Self, IoError> {
        let per_mille = |name: &str, raw: Option<&str>| -> Result<u16, IoError> {
            raw.map_or(Ok(0), |raw| {
                raw.parse::<f64>()
                    .ok()
                    .filter(|ratio| (0.0..=1.0).contains(ratio))
                    .map(|ratio| (ratio * 1_000.0).round() as u16)
                    .ok_or_else(|| {
                        IoError::new(
                            ErrorKind::InvalidInput,
                            format!("{name} must be a ratio between 0 and 1"),
                        )
                    })
            })
        };
        let tuning = Self {
            error_per_mille: per_mille(Self::ERROR_RATIO, error_ratio)?,
            slow_per_mille: per_mille(Self::SLOW_RATIO, slow_ratio)?,
            slow_millis: slow_millis
                .map(|raw| {
                    raw.parse::<u64>()
                        .ok()
                        .filter(|millis| (1..=300_000).contains(millis))
                        .ok_or_else(|| {
                            IoError::new(
                                ErrorKind::InvalidInput,
                                "FLEKTOR_BENCH_FAULT_SLOW_MS must be between 1 and 300000",
                            )
                        })
                })
                .transpose()?
                .unwrap_or(Self::DEFAULT_SLOW_MILLIS),
        };
        if u32::from(tuning.error_per_mille) + u32::from(tuning.slow_per_mille) > 1_000 {
            return Err(IoError::new(
                ErrorKind::InvalidInput,
                "the fault error and slow ratios must not add up to more than 1",
            ));
        }
        Ok(tuning)
    }

    fn is_enabled(&self) -> bool {
        self.error_per_mille > 0 || self.slow_per_mille > 0
    }

    fn seeded(&self, seed: u64) -> Result<SeededFaults, IoError> {
        SeededFaults::new(
            seed,
            self.error_per_mille,
            self.slow_per_mille,
            Duration::from_millis(self.slow_millis),
        )
        .map_err(|_| IoError::new(ErrorKind::InvalidInput, "fault tuning is invalid"))
    }

    fn configured(&self) -> Value {
        json!({
            "errorRatio": f64::from(self.error_per_mille) / 1_000.0,
            "slowRatio": f64::from(self.slow_per_mille) / 1_000.0,
            "slowMillis": self.slow_millis,
        })
    }
}

/// Counts of one load window per ten-second bucket, reported for scheduled runs.
#[derive(Clone, Debug, Default)]
struct TimeSeriesBucket {
    offered: usize,
    rejected: usize,
    completed: usize,
    successes: usize,
    overhead_nanos: Vec<u128>,
}

impl TimeSeriesBucket {
    const SECONDS: u64 = 10;

    fn index_at(elapsed: Duration) -> usize {
        (elapsed.as_secs() / Self::SECONDS) as usize
    }

    fn to_json(&self, index: usize) -> Value {
        json!({
            "startSeconds": index as u64 * Self::SECONDS,
            "offered": self.offered,
            "rejected": self.rejected,
            "successes": self.successes,
            "completed": self.completed,
            "engineOverhead": sample_percentiles(self.overhead_nanos.iter().copied())
        })
    }
}

/// Whether every admitted request produced exactly one terminal sample.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct TerminalAccounting {
    admitted: usize,
    terminal_once: usize,
    missing: usize,
    duplicated: usize,
}

impl TerminalAccounting {
    fn from_samples(admitted: usize, samples: &[ExecutionSample]) -> Self {
        let mut terminals = BTreeMap::<u64, usize>::new();
        for sample in samples {
            *terminals.entry(sample.request).or_default() += 1;
        }
        Self {
            admitted,
            terminal_once: terminals.values().filter(|count| **count == 1).count(),
            missing: admitted.saturating_sub(terminals.len()),
            duplicated: terminals.values().filter(|count| **count > 1).count(),
        }
    }

    fn to_json(self) -> Value {
        json!({
            "admitted": self.admitted,
            "terminalOnce": self.terminal_once,
            "missing": self.missing,
            "duplicated": self.duplicated
        })
    }
}

/// The Host the clients call, replaceable in the middle of a window to model a process restart.
#[derive(Clone)]
struct HostSlot {
    shared: Arc<HostSlotShared>,
}

struct HostSlotShared {
    current: StdRwLock<Option<Arc<Flektor>>>,
    ready: Notify,
    plan: Option<RestartPlan>,
    observation: StdMutex<Option<Value>>,
}

/// What a restart rebuilds: the same fixture URL, tuning, and registrations on the same store.
struct RestartPlan {
    base_url: String,
    tuning: HostTuning,
    registrations: Vec<(Value, String)>,
}

impl HostSlot {
    fn new(host: Arc<Flektor>, plan: Option<RestartPlan>) -> Self {
        Self {
            shared: Arc::new(HostSlotShared {
                current: StdRwLock::new(Some(host)),
                ready: Notify::new(),
                plan,
                observation: StdMutex::new(None),
            }),
        }
    }

    fn peek(&self) -> Option<Arc<Flektor>> {
        self.shared
            .current
            .read()
            .ok()
            .and_then(|current| current.clone())
    }

    /// Waits while a restart is in progress, then returns the live Host.
    async fn current(&self) -> Arc<Flektor> {
        loop {
            let notified = self.shared.ready.notified();
            if let Some(host) = self.peek() {
                return host;
            }
            notified.await;
        }
    }

    fn observation(&self) -> Value {
        self.shared
            .observation
            .lock()
            .ok()
            .and_then(|observation| observation.clone())
            .unwrap_or_else(|| json!({"observed": false}))
    }

    /// Stops admitting calls, drains and closes the Host, then rebuilds it on the same store.
    async fn restart(&self, at: Duration) -> Result<(), Box<dyn Error>> {
        let plan = self
            .shared
            .plan
            .as_ref()
            .ok_or_else(|| IoError::other("this lane cannot restart the Host"))?;
        let down = Instant::now();
        let old = self
            .shared
            .current
            .write()
            .map_err(|_| IoError::other("Host slot is poisoned"))?
            .take()
            .ok_or_else(|| IoError::other("Host is already restarting"))?;
        let mut old = old;
        let drain_deadline = Instant::now() + Duration::from_secs(120);
        let drained = loop {
            match Arc::try_unwrap(old) {
                Ok(host) => break host,
                Err(shared) => {
                    if Instant::now() >= drain_deadline {
                        return Err(
                            IoError::other("Host callers did not drain before restart").into()
                        );
                    }
                    old = shared;
                    sleep(Duration::from_millis(20)).await;
                }
            }
        };
        let drain_millis = down.elapsed().as_millis();
        drained
            .close()
            .await
            .map_err(|_| IoError::other("Host close failed during restart"))?;
        let fresh = build_host(plan.base_url.clone(), plan.tuning).await?;
        for (document, version) in &plan.registrations {
            fresh
                .register(VersionedWorkflowRegistration {
                    document: document.clone(),
                    version: version.clone(),
                })
                .await
                .map_err(IoError::other)?;
        }
        *self
            .shared
            .current
            .write()
            .map_err(|_| IoError::other("Host slot is poisoned"))? = Some(Arc::new(fresh));
        if let Ok(mut observation) = self.shared.observation.lock() {
            *observation = Some(json!({
                "observed": true,
                "atSeconds": at.as_secs_f64(),
                "drainMillis": drain_millis,
                "downMillis": down.elapsed().as_millis(),
            }));
        }
        self.shared.ready.notify_waiters();
        Ok(())
    }

    async fn close(self) -> Result<(), Box<dyn Error>> {
        let host = self
            .shared
            .current
            .write()
            .map_err(|_| IoError::other("Host slot is poisoned"))?
            .take()
            .ok_or_else(|| IoError::other("benchmark Host is missing"))?;
        Arc::try_unwrap(host)
            .map_err(|_| IoError::other("benchmark Host still has active callers"))?
            .close()
            .await
            .map_err(|_| IoError::other("PERF10 Host close failed").into())
    }
}

#[derive(Default)]
struct LoadWindow {
    samples: Vec<ExecutionSample>,
    offered_requests: usize,
    admitted_requests: usize,
    rejected_requests: usize,
    admission_seconds: f64,
    wall_seconds: f64,
    successes_by_third: [usize; 3],
    buckets: Vec<TimeSeriesBucket>,
    restart: Value,
}

fn measurement_third(elapsed: Duration, window: Duration) -> Option<usize> {
    let window_nanos = window.as_nanos();
    let elapsed_nanos = elapsed.as_nanos();
    if window_nanos == 0 || elapsed_nanos >= window_nanos {
        return None;
    }
    Some((elapsed_nanos.saturating_mul(3) / window_nanos) as usize)
}

struct LoadGenerator;

impl LoadGenerator {
    fn phase_ticker(rate: usize) -> Interval {
        let interval_nanos = 1_000_000_000_u64 / rate.max(1) as u64;
        let mut ticker = interval_at(
            TokioInstant::now(),
            Duration::from_nanos(interval_nanos.max(1)),
        );
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
        ticker
    }
}

async fn load_window(
    slot: HostSlot,
    workflow_target: WorkflowTarget,
    expected: Arc<ExpectedOutput>,
    schedule: &RateSchedule,
    clients: usize,
    restart_after: Option<Duration>,
) -> Result<LoadWindow, Box<dyn Error>> {
    let seconds = schedule.total_seconds();
    if seconds == 0 {
        return Ok(LoadWindow::default());
    }
    let (sample_tx, mut sample_rx) = mpsc::channel::<ExecutionSample>(clients.saturating_mul(2));
    let mut workers = JoinSet::new();
    let (request_sender, request_rx) =
        mpsc::channel::<(u64, Instant, OwnedSemaphorePermit)>(clients);
    let in_flight = Arc::new(Semaphore::new(clients));
    let mut request_tx = Some(request_sender);
    let request_rx = Arc::new(AsyncMutex::new(request_rx));
    for _ in 0..clients {
        let worker_slot = slot.clone();
        let worker_target = workflow_target.clone();
        let worker_expected = Arc::clone(&expected);
        let worker_requests = Arc::clone(&request_rx);
        let worker_samples = sample_tx.clone();
        let client_task = async move {
            loop {
                let request = worker_requests.lock().await.recv().await;
                let Some((seed, scheduled_at, permit)) = request else {
                    break;
                };
                let sample = execute_one(
                    worker_slot.current().await,
                    worker_target.clone(),
                    seed,
                    scheduled_at,
                    Arc::clone(&worker_expected),
                )
                .await;
                if worker_samples.send(sample).await.is_err() {
                    break;
                }
                drop(permit);
            }
        };
        match client_runtime() {
            Some(runtime) => {
                workers.spawn_on(client_task, runtime.handle());
            }
            None => {
                workers.spawn(client_task);
            }
        }
    }
    drop(sample_tx);
    let restart_task = restart_after.map(|after| {
        let restart_slot = slot.clone();
        tokio::spawn(async move {
            sleep(after).await;
            restart_slot
                .restart(after)
                .await
                .map_err(|error| error.to_string())
        })
    });

    let mut phase_index = 0_usize;
    let mut ticker = LoadGenerator::phase_ticker(schedule.first_rate());
    let deadline = TokioInstant::now() + Duration::from_secs(seconds as u64);
    let mut request_number = 0_u64;
    let mut producer_done = false;
    let mut offered_requests = 0_usize;
    let mut admitted_requests = 0_usize;
    let mut rejected_requests = 0_usize;
    let mut admission_seconds = 0.0_f64;
    let mut samples = Vec::new();
    let mut successes_by_third = [0_usize; 3];
    let mut buckets = Vec::<TimeSeriesBucket>::new();
    let live_samples = env::var_os("FLEKTOR_BENCH_LIVE_SAMPLES").is_some();
    let mut next_progress = Duration::from_secs(30);
    let started = TokioInstant::now();
    while !producer_done || !workers.is_empty() {
        tokio::select! {
            _ = ticker.tick(), if !producer_done => {
                if TokioInstant::now() >= deadline {
                    producer_done = true;
                    admission_seconds = started.elapsed().as_secs_f64();
                    drop(request_tx.take());
                } else {
                    let elapsed = started.elapsed();
                    let current_phase = schedule.phase_index_at(elapsed).unwrap_or(phase_index);
                    if current_phase != phase_index {
                        phase_index = current_phase;
                        ticker = LoadGenerator::phase_ticker(schedule.phases[phase_index].rate);
                    }
                    let bucket = TimeSeriesBucket::index_at(elapsed);
                    if buckets.len() <= bucket {
                        buckets.resize_with(bucket + 1, TimeSeriesBucket::default);
                    }
                    buckets[bucket].offered = buckets[bucket].offered.saturating_add(1);
                    offered_requests = offered_requests.saturating_add(1);
                    let rejected_before = rejected_requests;
                    let scheduled_at = Instant::now();
                    match Arc::clone(&in_flight).try_acquire_owned() {
                        Ok(permit) => {
                            let request = (request_number, scheduled_at, permit);
                            match request_tx
                                .as_ref()
                                .ok_or_else(|| IoError::other("load request queue is closed"))?
                                .try_send(request)
                            {
                                Ok(()) => admitted_requests = admitted_requests.saturating_add(1),
                                Err(TrySendError::Full(_)) => {
                                    rejected_requests = rejected_requests.saturating_add(1);
                                }
                                Err(TrySendError::Closed(_)) => {
                                    return Err(IoError::other("load request queue is closed").into());
                                }
                            }
                        }
                        Err(_) => {
                            rejected_requests = rejected_requests.saturating_add(1);
                        }
                    }
                    if rejected_requests > rejected_before {
                        buckets[bucket].rejected = buckets[bucket].rejected.saturating_add(1);
                    }
                    request_number = request_number.saturating_add(1);
                }
            }
            sample = sample_rx.recv() => {
                if let Some(sample) = sample {
                    if sample.succeeded
                        && let Some(third) = measurement_third(started.elapsed(), Duration::from_secs(seconds as u64))
                    {
                        successes_by_third[third] = successes_by_third[third].saturating_add(1);
                    }
                    let bucket = TimeSeriesBucket::index_at(started.elapsed());
                    if buckets.len() <= bucket {
                        buckets.resize_with(bucket + 1, TimeSeriesBucket::default);
                    }
                    buckets[bucket].completed = buckets[bucket].completed.saturating_add(1);
                    if sample.succeeded {
                        buckets[bucket].successes = buckets[bucket].successes.saturating_add(1);
                        buckets[bucket].overhead_nanos.push(sample_overhead(&sample));
                    }
                    if live_samples && started.elapsed() >= next_progress {
                        eprintln!("FLEKTOR_SUCCESS_SAMPLE elapsedSeconds={} successes={}", started.elapsed().as_secs_f64(), successes_by_third.iter().sum::<usize>());
                        next_progress = started.elapsed() + Duration::from_secs(30);
                    }
                    samples.push(sample);
                }
            }
            joined = workers.join_next(), if !workers.is_empty() => {
                if let Some(Err(error)) = joined {
                    return Err(IoError::other(error.to_string()).into());
                }
            }
        }
    }
    while let Some(sample) = sample_rx.recv().await {
        samples.push(sample);
    }
    if admission_seconds == 0.0 {
        admission_seconds = started.elapsed().as_secs_f64();
    }
    let restart = match restart_task {
        Some(task) => {
            task.await
                .map_err(|_| IoError::other("Host restart task panicked"))?
                .map_err(IoError::other)?;
            slot.observation()
        }
        None => Value::Null,
    };
    Ok(LoadWindow {
        samples,
        offered_requests,
        admitted_requests,
        rejected_requests,
        admission_seconds,
        wall_seconds: started.elapsed().as_secs_f64(),
        successes_by_third,
        buckets,
        restart,
    })
}

const CLIENT_THREAD_NAME: &str = "bench-client";
const LINUX_CLOCK_TICKS_PER_SECOND: u64 = 100;
static CLIENT_RUNTIME: OnceLock<Option<Runtime>> = OnceLock::new();

/// Returns the optional dedicated runtime that runs the client calls, so that their CPU is
/// separable from the Host's by thread name. It is never dropped: the process exits after the run.
fn client_runtime() -> Option<&'static Runtime> {
    CLIENT_RUNTIME
        .get_or_init(|| {
            let threads = env::var("FLEKTOR_BENCH_CLIENT_THREADS")
                .ok()
                .and_then(|value| value.parse::<usize>().ok())
                .filter(|threads| *threads > 0)?;
            RuntimeBuilder::new_multi_thread()
                .worker_threads(threads)
                .thread_name(CLIENT_THREAD_NAME)
                .enable_all()
                .build()
                .ok()
        })
        .as_ref()
}

/// Reads accumulated CPU milliseconds per thread name from `/proc/self/task` (Linux only).
fn thread_cpu_millis_by_name() -> BTreeMap<String, u64> {
    let mut totals = BTreeMap::new();
    let Ok(tasks) = fs::read_dir("/proc/self/task") else {
        return totals;
    };
    for task in tasks.flatten() {
        let Ok(stat) = fs::read_to_string(task.path().join("stat")) else {
            continue;
        };
        let (Some(open), Some(close)) = (stat.find('('), stat.rfind(')')) else {
            continue;
        };
        let name = stat[open + 1..close].to_owned();
        let fields: Vec<&str> = stat[close + 1..].split_whitespace().collect();
        let ticks = fields
            .get(11)
            .zip(fields.get(12))
            .and_then(|(user, system)| {
                Some(user.parse::<u64>().ok()? + system.parse::<u64>().ok()?)
            })
            .unwrap_or(0);
        *totals.entry(name).or_insert(0) += ticks * 1_000 / LINUX_CLOCK_TICKS_PER_SECOND;
    }
    totals
}

fn thread_cpu_delta(start: &BTreeMap<String, u64>, stop: &BTreeMap<String, u64>) -> Value {
    let mut delta = serde_json::Map::new();
    for (name, stop_millis) in stop {
        let start_millis = start.get(name).copied().unwrap_or(0);
        delta.insert(
            name.clone(),
            json!(stop_millis.saturating_sub(start_millis)),
        );
    }
    Value::Object(delta)
}

#[derive(Clone, Copy)]
struct ProcessReading {
    cpu_millis: u64,
    rss_bytes: u64,
}

struct ProcessMeter {
    system: System,
    pid: Pid,
}

impl ProcessMeter {
    fn new() -> Result<Self, IoError> {
        let pid = get_current_pid().map_err(|error| IoError::other(error.to_string()))?;
        Self::for_pid(pid)
    }

    fn for_pid(pid: Pid) -> Result<Self, IoError> {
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

fn cgroup_cpu_stat() -> Value {
    let Ok(contents) = fs::read_to_string("/sys/fs/cgroup/cpu.stat") else {
        return Value::Null;
    };
    let counters = contents
        .lines()
        .filter_map(|line| {
            let (key, value) = line.split_once(' ')?;
            Some((key, value.parse::<u64>().ok()?))
        })
        .collect::<BTreeMap<_, _>>();
    serde_json::to_value(counters).unwrap_or(Value::Null)
}

fn cgroup_snapshot() -> Value {
    let cpu_max = fs::read_to_string("/sys/fs/cgroup/cpu.max")
        .ok()
        .map(|value| value.trim().to_owned());
    let memory_max = fs::read_to_string("/sys/fs/cgroup/memory.max")
        .ok()
        .map(|value| value.trim().to_owned());
    let cpus = fs::read_to_string("/sys/fs/cgroup/cpuset.cpus.effective")
        .ok()
        .map(|value| value.trim().to_owned());
    json!({
        "version": if cpu_max.is_some() && memory_max.is_some() { "v2" } else { "unavailable" },
        "cpuMax": cpu_max,
        "memoryMax": memory_max,
        "cpusetCpus": cpus,
        "cpuStat": cgroup_cpu_stat()
    })
}

fn counter_delta(start: &Value, end: &Value, counter: &str) -> Option<u64> {
    let start = start.pointer(&format!("/cpuStat/{counter}"))?.as_u64()?;
    let end = end.pointer(&format!("/cpuStat/{counter}"))?.as_u64()?;
    Some(end.saturating_sub(start))
}

fn restart_after() -> Result<Option<Duration>, IoError> {
    match env::var("FLEKTOR_BENCH_RESTART_AT_SECONDS") {
        Ok(value) => value
            .parse::<u64>()
            .map(|seconds| Some(Duration::from_secs(seconds)))
            .map_err(|_| {
                IoError::new(
                    ErrorKind::InvalidInput,
                    "FLEKTOR_BENCH_RESTART_AT_SECONDS must be a whole number of seconds",
                )
            }),
        Err(_) => Ok(None),
    }
}

async fn sample_slot_memory_structures(slot: &HostSlot) -> Option<Value> {
    let host = slot.peek()?;
    sample_memory_structures(&host).await
}

async fn collect_process_samples(
    mut stop: oneshot::Receiver<()>,
    ready: oneshot::Sender<()>,
    slot: HostSlot,
) -> Result<Value, IoError> {
    let mut meter = ProcessMeter::new()?;
    let start = meter.sample()?;
    let thread_cpu_start = thread_cpu_millis_by_name();
    ready
        .send(())
        .map_err(|_| IoError::other("load ended before process sampling started"))?;
    let mut peak_rss_bytes = start.rss_bytes;
    let started = Instant::now();
    let mut next_record = Duration::from_secs(30);
    let live_samples = env::var_os("FLEKTOR_BENCH_LIVE_SAMPLES").is_some();
    let mut rss_samples = vec![json!({"elapsedSeconds": 0.0, "rssBytes": start.rss_bytes})];
    let mut memory_structure_samples = Vec::new();
    if let Some(snapshot) = sample_slot_memory_structures(&slot).await {
        memory_structure_samples.push(json!({
            "elapsedSeconds": 0.0,
            "structures": snapshot
        }));
    }
    let mut ticker = interval(Duration::from_millis(100));
    loop {
        tokio::select! {
            _ = ticker.tick() => {
                let reading = meter.sample()?;
                peak_rss_bytes = peak_rss_bytes.max(reading.rss_bytes);
                let elapsed = started.elapsed();
                if elapsed >= next_record {
                    rss_samples.push(json!({"elapsedSeconds": elapsed.as_secs_f64(), "rssBytes": reading.rss_bytes}));
                    if let Some(snapshot) = sample_slot_memory_structures(&slot).await {
                        memory_structure_samples.push(json!({
                            "elapsedSeconds": elapsed.as_secs_f64(),
                            "structures": snapshot
                        }));
                        if live_samples {
                            eprintln!("FLEKTOR_MEMORY_SAMPLE elapsedSeconds={} structures={}", elapsed.as_secs_f64(), snapshot);
                        }
                    }
                    if live_samples {
                        eprintln!("FLEKTOR_RSS_SAMPLE elapsedSeconds={} rssBytes={}", elapsed.as_secs_f64(), reading.rss_bytes);
                    }
                    next_record = elapsed + Duration::from_secs(30);
                }
            },
            stopped = &mut stop => {
                stopped.map_err(|_| IoError::other("load stopped without notifying process sampler"))?;
                break;
            }
        }
    }
    let stop = meter.sample()?;
    peak_rss_bytes = peak_rss_bytes.max(stop.rss_bytes);
    rss_samples.push(
        json!({"elapsedSeconds": started.elapsed().as_secs_f64(), "rssBytes": stop.rss_bytes}),
    );
    Ok(json!({
        "rssSamples": rss_samples,
        "memoryStructureSamples": memory_structure_samples,
        "cpuMillis": stop.cpu_millis.saturating_sub(start.cpu_millis),
        "threadCpuMillisByName": thread_cpu_delta(&thread_cpu_start, &thread_cpu_millis_by_name()),
        "clientThreads": client_runtime().map_or(0, |runtime| runtime.metrics().num_workers()),
        "rssBytesStart": start.rss_bytes,
        "rssBytesPeak": peak_rss_bytes,
        "rssBytesStop": stop.rss_bytes
    }))
}

#[cfg(feature = "memory-diagnostics")]
async fn sample_memory_structures(_host: &Flektor) -> Option<Value> {
    let structures = Value::Null;
    #[cfg(all(feature = "jemalloc-stats", target_os = "linux"))]
    let allocator = allocation_count::jemalloc_memory_stats().map(
        |(allocated, active, resident, mapped, retained)| {
            json!({
                "allocatedBytes": allocated,
                "activeBytes": active,
                "residentBytes": resident,
                "mappedBytes": mapped,
                "retainedBytes": retained
            })
        },
    );
    #[cfg(not(all(feature = "jemalloc-stats", target_os = "linux")))]
    let allocator: Option<Value> = None;
    Some(json!({
        "hostAndRuntime": structures,
        "jemalloc": allocator
    }))
}

#[cfg(not(feature = "memory-diagnostics"))]
async fn sample_memory_structures(_host: &Flektor) -> Option<Value> {
    None
}

fn sample_percentiles(values: impl Iterator<Item = u128>) -> Value {
    let mut values = values.collect::<Vec<_>>();
    if values.is_empty() {
        return Value::Null;
    }
    values.sort_unstable();
    json!({
        "p50Nanos": values[((values.len() - 1) * 50).div_ceil(100)],
        "p95Nanos": values[((values.len() - 1) * 95).div_ceil(100)],
        "p99Nanos": values[((values.len() - 1) * 99).div_ceil(100)]
    })
}

fn sample_overhead(sample: &ExecutionSample) -> u128 {
    sample
        .end_to_end_nanos
        .saturating_sub(sample.critical_external_nanos)
}

fn errors_by_code(samples: &[ExecutionSample]) -> BTreeMap<String, usize> {
    samples
        .iter()
        .filter_map(|sample| sample.error_code.as_ref())
        .fold(BTreeMap::<String, usize>::new(), |mut counts, code| {
            *counts.entry(code.clone()).or_default() += 1;
            counts
        })
}

async fn run_measurement(
    slot: HostSlot,
    workflow_target: WorkflowTarget,
    http_ids: Vec<String>,
    parameters: Parameters,
    fixture_pid: Pid,
) -> Result<Value, Box<dyn Error>> {
    let expected = Arc::new(ExpectedOutput::new(
        parameters.nodes,
        parameters.seed,
        http_ids,
        parameters.workflow_router,
    ));
    let schedule = match RateSchedule::from_environment()? {
        Some(schedule) => schedule,
        None => RateSchedule::constant(parameters.rate, parameters.seconds),
    };
    let warmup = if parameters.warmup_seconds > 0 {
        load_window(
            slot.clone(),
            workflow_target.clone(),
            Arc::clone(&expected),
            &RateSchedule::constant(schedule.first_rate(), parameters.warmup_seconds),
            parameters.clients,
            None,
        )
        .await?
    } else {
        LoadWindow::default()
    };
    let (stop_tx, stop_rx) = oneshot::channel();
    let (ready_tx, ready_rx) = oneshot::channel();
    let process_meter = tokio::spawn(collect_process_samples(stop_rx, ready_tx, slot.clone()));
    ready_rx
        .await
        .map_err(|_| IoError::other("process sampler did not start"))?;
    let mut fixture_meter = ProcessMeter::for_pid(fixture_pid)?;
    let fixture_start = fixture_meter.sample()?;
    let cgroup_start = cgroup_snapshot();
    #[cfg(feature = "stage-metrics")]
    StageTotals::reset();
    let mut load = load_window(
        slot.clone(),
        workflow_target,
        expected,
        &schedule,
        parameters.clients,
        restart_after()?,
    )
    .await?;
    let terminal_accounting =
        TerminalAccounting::from_samples(load.admitted_requests, &load.samples);
    let load_buckets = take(&mut load.buckets);
    let samples = take(&mut load.samples);
    #[cfg(feature = "stage-metrics")]
    let stages = StageTotals::window_per_execution(samples.len() as u64);
    #[cfg(not(feature = "stage-metrics"))]
    let stages = Value::Null;
    let cgroup_stop = cgroup_snapshot();
    let fixture_stop = fixture_meter.sample()?;
    let _ = stop_tx.send(());
    let process = process_meter.await??;
    let successes = samples.iter().filter(|sample| sample.succeeded).count();
    let errors = errors_by_code(&samples);
    let offered_rate = if load.admission_seconds > 0.0 {
        load.offered_requests as f64 / load.admission_seconds
    } else {
        0.0
    };
    let successful = || samples.iter().filter(|sample| sample.succeeded);
    let mut row = json!({
        "lane": if parameters.compact { COMPACT_LANE } else { BENCHMARK_LANE },
        "workflowRouter": parameters.workflow_router,
        "validationInput": "decision event score (integer 0..199)",
        "nodesRequested": parameters.nodes,
        "nodesActual": if parameters.compact {
            parameters.nodes.saturating_sub(
                kinds_for_nodes(parameters.nodes, parameters.seed)
                    .iter()
                    .filter(|kind| **kind == NodeKind::Mapping)
                    .count(),
            )
        } else {
            parameters.nodes
        },
        "responseBytes": parameters.response_bytes,
        "targetRateCallsPerSecond": parameters.rate,
        "offeredRequests": load.offered_requests,
        "admittedRequests": load.admitted_requests,
        "rejectedRequests": load.rejected_requests,
        "offeredRateCallsPerSecond": offered_rate,
        "generatorRateLimited": offered_rate < parameters.rate as f64 * 0.99,
        "admissionWindowSeconds": load.admission_seconds,
        "measurementWallSeconds": load.wall_seconds,
        "drainSeconds": (load.wall_seconds - load.admission_seconds).max(0.0),
        "clientPool": parameters.clients,
        "warmupSeconds": parameters.warmup_seconds,
        "steadyStateSeconds": parameters.seconds,
        "vcpus": parameters.vcpus,
        "completedRequests": samples.len(),
        "successCount": successes,
        "successesByMeasurementThird": load.successes_by_third,

        "errorCount": samples.len().saturating_sub(successes),
        "errorsByCode": errors,
        "stagesPerExecution": stages,
        "throughputCallsPerSecond": if load.wall_seconds > 0.0 {
            successes as f64 / load.wall_seconds
        } else {
            0.0
        },
        "warmup": {
            "offeredRequests": warmup.offered_requests,
            "admittedRequests": warmup.admitted_requests,
            "rejectedRequests": warmup.rejected_requests,
            "completedRequests": warmup.samples.len(),
            "successCount": warmup.samples.iter().filter(|sample| sample.succeeded).count(),
            "errorCount": warmup.samples.iter().filter(|sample| !sample.succeeded).count(),
            "errorsByCode": errors_by_code(&warmup.samples)
        },
        "endToEnd": sample_percentiles(samples.iter().map(|sample| sample.end_to_end_nanos)),
        "engineOverhead": sample_percentiles(samples.iter().map(sample_overhead)),
        "successfulEndToEnd": sample_percentiles(successful().map(|sample| sample.end_to_end_nanos)),
        "successfulEngineOverhead": sample_percentiles(successful().map(sample_overhead)),
        "measurementGaps": {
            "missingTrace": samples.iter().filter(|sample| sample.missing_trace).count(),
            "missingExternalDelays": samples.iter().filter(|sample| sample.missing_external_delays).count(),
            "incompleteCriticalPath": samples.iter().filter(|sample| sample.incomplete_critical_path).count()
        },
        "clientPostProcessing": sample_percentiles(samples.iter().filter(|sample| sample.post_processing_nanos > 0).map(|sample| sample.post_processing_nanos)),
        "process": process,
        "fixtureProcess": {"cpuMillis": fixture_stop.cpu_millis.saturating_sub(fixture_start.cpu_millis)},
        "cgroup": {
            "start": cgroup_start,
            "stop": cgroup_stop,
            "throttledPeriodsDelta": counter_delta(&cgroup_start, &cgroup_stop, "nr_throttled"),
            "throttledNanosDelta": counter_delta(&cgroup_start, &cgroup_stop, "throttled_usec").map(|micros| micros.saturating_mul(1_000))
        },
        "externalCriticalPathIncluded": true,
        "allocations": "separate-dhat-run-required"
    });
    row["rateSchedule"] = if parameters.scheduled {
        schedule.to_json()
    } else {
        Value::Null
    };
    row["timeSeries"] = if parameters.scheduled {
        Value::Array(
            load_buckets
                .iter()
                .enumerate()
                .map(|(index, bucket)| bucket.to_json(index))
                .collect(),
        )
    } else {
        Value::Null
    };
    row["faults"] = if parameters.faults.is_enabled() {
        parameters.faults.configured()
    } else {
        Value::Null
    };
    row["terminalAccounting"] = terminal_accounting.to_json();
    row["restart"] = take(&mut load.restart);
    row["store"] = json!(env_text("FLEKTOR_BENCH_STORE").unwrap_or_else(|| "volatile".into()));
    Ok(row)
}

fn command_output(program: &str, args: &[&str]) -> Option<String> {
    let output = Command::new(program).args(args).output().ok()?;
    if !output.status.success() {
        return None;
    }
    let value = String::from_utf8(output.stdout).ok()?.trim().to_owned();
    (!value.is_empty()).then_some(value)
}

fn runtime_metadata_file(name: &str) -> Option<String> {
    let value = fs::read_to_string(format!("/usr/share/flektor-perf10/{name}")).ok()?;
    let value = value.trim().to_owned();
    (!value.is_empty()).then_some(value)
}

fn rustc_version() -> Option<String> {
    command_output("rustc", &["--version"]).or_else(|| runtime_metadata_file("rustc-version"))
}

fn target_triple() -> Option<String> {
    command_output("rustc", &["-vV"])
        .and_then(|value| {
            value
                .lines()
                .find_map(|line| line.strip_prefix("host: "))
                .map(str::to_owned)
        })
        .or_else(|| runtime_metadata_file("target-triple"))
}

fn source_commit() -> Option<String> {
    command_output("git", &["rev-parse", "HEAD"])
        .or_else(|| env::var("FLEKTOR_BENCH_SOURCE_COMMIT").ok())
}

fn source_dirty() -> bool {
    env::var("FLEKTOR_BENCH_SOURCE_DIRTY")
        .map(|value| value == "true")
        .unwrap_or_else(|_| {
            command_output("git", &["status", "--porcelain"]).is_some_and(|value| !value.is_empty())
        })
}

fn output_path() -> Result<String, IoError> {
    let arguments = env::args().collect::<Vec<_>>();
    arguments
        .windows(2)
        .find(|pair| pair[0] == "--output")
        .map(|pair| pair[1].clone())
        .or_else(|| env::var("FLEKTOR_BENCH_OUTPUT").ok())
        .ok_or_else(|| {
            IoError::new(
                ErrorKind::InvalidInput,
                "--output or FLEKTOR_BENCH_OUTPUT is required",
            )
        })
}

fn load_feature_set() -> String {
    let mut features = vec!["decision-workflow"];
    if cfg!(feature = "stage-metrics") {
        features.push("stage-metrics");
    }
    if cfg!(feature = "alloc-jemalloc") {
        features.push("alloc-jemalloc");
    }
    if cfg!(feature = "memory-diagnostics") {
        features.push("memory-diagnostics");
    }
    if cfg!(feature = "jemalloc-stats") {
        features.push("jemalloc-stats");
    }
    features.join(",")
}

async fn run() -> Result<(), Box<dyn Error>> {
    #[cfg(feature = "alloc-profile")]
    if env::var("FLEKTOR_BENCH_LANE").as_deref() != Ok(ALLOCATION_LANE) {
        return Err(IoError::new(
            ErrorKind::InvalidInput,
            "timing lanes must run without alloc-profile; use decision_load_alloc for one profiled execution",
        )
        .into());
    }
    let parameters = Parameters::from_environment()?;
    let tuning = HostTuning::from_environment()?;
    let output = output_path()?;
    let (definition, digest, http_ids, _) = make_document(
        parameters.nodes,
        parameters.response_bytes,
        parameters.seed,
        parameters.compact,
    )?;
    let (mut definition, digest) = match parameters.workflow_circuit_breaker {
        Some(enabled) => workflow_circuit_breaker_variant(definition, enabled)?,
        None => (definition, digest),
    };
    let server = FaultFixture::start().await?;
    let base_url = format!("http://{}", server.address);
    inject_base_url(&mut definition, &base_url);
    let child_workflow_id = definition
        .get("workflow")
        .and_then(|workflow| workflow.get("id"))
        .and_then(Value::as_str)
        .ok_or_else(|| IoError::other("decision workflow id is missing"))?
        .to_owned();
    let host = Arc::new(build_host(base_url.clone(), tuning).await?);
    let effective_tuning = HostTuning::effective(&host).await?;
    let definition = serde_json::to_value(definition)?;
    let mut workflow_target = None;
    let registered_workflow_versions = if parameters.workflow_router {
        parameters.registered_workflow_versions.max(2)
    } else {
        parameters.registered_workflow_versions
    };
    let mut report_digest = digest;
    if parameters.workflow_router {
        for version in 0..registered_workflow_versions {
            let version = match version {
                0 => "1.0.0".to_owned(),
                1 => "2.0.0".to_owned(),
                patch => format!("2.0.{patch}"),
            };
            host.register(VersionedWorkflowRegistration {
                document: definition.clone(),
                version,
            })
            .await
            .map_err(IoError::other)?;
        }
        let (router_definition, router_digest) = workflow_router_definition(&child_workflow_id)?;
        let registration = host
            .register(VersionedWorkflowRegistration {
                document: router_definition,
                version: "1.0.0".into(),
            })
            .await
            .map_err(IoError::other)?;
        workflow_target = Some(WorkflowTarget::from(registration));
        report_digest = router_digest;
    } else {
        for version in 0..registered_workflow_versions {
            let registration = host
                .register(VersionedWorkflowRegistration {
                    document: definition.clone(),
                    version: format!("1.0.{version}"),
                })
                .await
                .map_err(IoError::other)?;
            workflow_target = Some(WorkflowTarget::from(registration));
        }
    }
    let workflow_target = workflow_target
        .ok_or_else(|| IoError::other("CAP01 benchmark registered no workflow versions"))?;
    let http_node_count = http_ids.len();
    let restart_plan = if parameters.workflow_router {
        None
    } else {
        Some(RestartPlan {
            base_url,
            tuning,
            registrations: (0..registered_workflow_versions)
                .map(|version| (definition.clone(), format!("1.0.{version}")))
                .collect(),
        })
    };
    let slot = HostSlot::new(host, restart_plan);
    let mut measurement = run_measurement(
        slot.clone(),
        workflow_target,
        http_ids,
        parameters,
        server.pid,
    )
    .await
    .map_err(|_| IoError::other("PERF10 measurement failed"))?;
    let close_result = slot.close().await;
    let served_requests = server
        .shutdown()
        .await
        .map_err(|_| IoError::other("PERF10 fault server shutdown failed"))?;
    close_result.map_err(|_| IoError::other("PERF10 Host close failed"))?;
    let warmup_admitted = measurement["warmup"]["admittedRequests"]
        .as_u64()
        .unwrap_or(0);
    let measured_admitted = measurement["admittedRequests"].as_u64().unwrap_or(0);
    measurement["externalCalls"] = json!({
        "servedRequests": served_requests,
        "executionsAdmitted": warmup_admitted + measured_admitted,
        "httpNodesPerExecution": http_node_count,
        "declaredAttemptsPerCall": 1
    });

    let report = json!({
        "schemaVersion": 3,
        "benchmark": if parameters.compact { COMPACT_LANE } else { BENCHMARK_LANE },
        "workloadRevision": WORKLOAD_REVISION,
        "registeredWorkflowVersions": registered_workflow_versions,
        "workflowRouter": parameters.workflow_router,
        "workflowCircuitBreaker": parameters.workflow_circuit_breaker.unwrap_or(false),
        "workflowCircuitBreakerBenchmark": parameters.workflow_circuit_breaker.is_some(),
        "digest": report_digest,
        "workloadDigest": workload_digest(parameters.nodes, parameters.response_bytes, parameters.seed, parameters.compact)?,
        "profile": if cfg!(debug_assertions) { "debug" } else { "release" },
        "featureSet": load_feature_set(),
        "allocator": GLOBAL_ALLOCATOR_NAME,
        "rustc": rustc_version(),
        "targetTriple": target_triple(),
        "git": {
            "commit": source_commit(),
            "dirty": source_dirty()
        },
        "platform": {"os": env::consts::OS, "arch": env::consts::ARCH},
        "machine": {
            "logicalCores": available_parallelism().ok().map(usize::from),
            "osVersion": System::long_os_version().ok(),
            "kernel": System::kernel_version().ok()
        },
        "container": {
            "imageDigest": env::var("FLEKTOR_BENCH_CONTAINER_IMAGE_DIGEST").ok(),
            "cgroup": cgroup_snapshot()
        },
        "host": {
            "configured": tuning.configured(),
            "httpDestination": HttpDestinationTuning::from_environment()?.configured(),
            "effective": effective_tuning
        },
        "command": env::args().collect::<Vec<_>>(),
        "measurements": [measurement]
    });
    let serialized = serde_json::to_vec_pretty(&report)?;
    fs::write(output, serialized)?;
    Ok(())
}

#[cfg(feature = "alloc-profile")]
async fn run_allocation() -> Result<(), Box<dyn Error>> {
    let parameters = Parameters::from_environment()?;
    let output = output_path()?;
    let (mut definition, digest, http_ids, route_map) = make_document(
        parameters.nodes,
        parameters.response_bytes,
        parameters.seed,
        false,
    )?;
    let server = start_fault_server(
        &route_map,
        parameters.response_bytes,
        parameters.seed,
        parameters.faults,
    )
    .await?;
    let base_url = format!("http://{}", server.address());
    inject_base_url(&mut definition, &base_url);
    let host = Arc::new(build_host(base_url, HostTuning::from_environment()?).await?);
    let registration = host.register(definition).await?;
    let started = Instant::now();
    let profiler = AllocationProfiler::start()?;
    let result = host
        .run(
            registration.workflow_id.clone(),
            execution_input(parameters.seed),
        )
        .await?;
    let elapsed_nanos = started.elapsed().as_nanos();
    drop(profiler);
    if result.status.as_str() != "succeeded" {
        return Err(IoError::other("decision workload allocation execution failed").into());
    }
    let close_result = Arc::try_unwrap(host)
        .map_err(|_| IoError::other("allocation Host still has active callers"))?
        .close()
        .await;
    server.shutdown().await?;
    close_result?;
    let report = json!({
        "schemaVersion": 3,
        "benchmark": ALLOCATION_LANE,
        "workloadRevision": WORKLOAD_REVISION,
        "digest": digest,
        "workloadDigest": workload_digest(parameters.nodes, parameters.response_bytes, parameters.seed, false)?,
        "profile": if cfg!(debug_assertions) { "debug" } else { "release" },
        "featureSet": "decision-workflow,alloc-profile",
        "git": {
            "commit": source_commit(),
            "dirty": source_dirty()
        },
        "platform": {"os": env::consts::OS, "arch": env::consts::ARCH},
        "machine": {
            "logicalCores": available_parallelism().ok().map(usize::from),
            "osVersion": System::long_os_version().ok(),
            "kernel": System::kernel_version().ok()
        },
        "container": {
            "imageDigest": env::var("FLEKTOR_BENCH_CONTAINER_IMAGE_DIGEST").ok(),
            "cgroup": cgroup_snapshot()
        },
        "allocationProfileFile": env::var("FLEKTOR_DHAT_OUTPUT")?,
        "measurement": {
            "iterations": 1,
            "nodes": parameters.nodes,
            "responseBytes": parameters.response_bytes,
            "elapsedNanos": elapsed_nanos,
            "successful": true,
            "httpCallCount": http_ids.len(),
            "allocationProfileSeparateFromTiming": true
        }
    });
    fs::write(output, serde_json::to_vec_pretty(&report)?)?;
    Ok(())
}

#[cfg(feature = "stage-metrics")]
async fn run_stages() -> Result<(), Box<dyn Error>> {
    let parameters = Parameters::from_environment()?;
    let samples = env_usize("FLEKTOR_BENCH_STAGE_SAMPLES", 50)?;
    let warmup = env_usize_allow_zero("FLEKTOR_BENCH_STAGE_WARMUP", 5)?;
    let output = output_path()?;
    let (mut definition, digest, _, route_map) = make_document(
        parameters.nodes,
        parameters.response_bytes,
        parameters.seed,
        false,
    )?;
    let server = start_fault_server(
        &route_map,
        parameters.response_bytes,
        parameters.seed,
        parameters.faults,
    )
    .await?;
    let base_url = format!("http://{}", server.address());
    inject_base_url(&mut definition, &base_url);
    let host = build_host(base_url, HostTuning::from_environment()?).await?;
    let registration = host.register(definition).await?;
    for iteration in 0..warmup {
        let seed = parameters.seed.wrapping_add(iteration as u64);
        let result = host
            .run(registration.workflow_id.clone(), execution_input(seed))
            .await?;
        if result.status.as_str() != "succeeded" {
            return Err(IoError::other("decision stage warmup execution failed").into());
        }
    }
    let mut totals = StageTotals::default();
    let mut meter = ProcessMeter::new()?;
    #[cfg(feature = "alloc-count")]
    AllocationCounts::reset_peak();
    #[cfg(feature = "alloc-count")]
    let allocation_start = AllocationCounts::now();
    let start = meter.sample()?;
    let mut durations = Vec::with_capacity(samples);
    for iteration in 0..samples {
        let seed = parameters.seed.wrapping_add((warmup + iteration) as u64);
        StageTotals::reset();
        let started = Instant::now();
        let result = host
            .run(registration.workflow_id.clone(), execution_input(seed))
            .await?;
        durations.push(started.elapsed().as_nanos());
        if result.status.as_str() != "succeeded" {
            return Err(IoError::other("decision stage execution failed").into());
        }
        totals.record_execution();
    }
    let stop = meter.sample()?;
    let executions = u64::try_from(samples)?;
    #[cfg(feature = "alloc-count")]
    let allocations = {
        let allocated = AllocationCounts::now().since(allocation_start);
        json!({
            "bytesPerExecution": allocated.bytes as f64 / executions as f64,
            "blocksPerExecution": allocated.blocks as f64 / executions as f64,
            "peakLiveBytes": AllocationCounts::peak_live_bytes()
        })
    };
    #[cfg(not(feature = "alloc-count"))]
    let allocations = Value::Null;
    host.close().await?;
    server.shutdown().await?;
    durations.sort_unstable();
    let report = json!({
        "schemaVersion": 3,
        "benchmark": STAGE_LANE,
        "workloadRevision": WORKLOAD_REVISION,
        "digest": digest,
        "workloadDigest": workload_digest(parameters.nodes, parameters.response_bytes, parameters.seed, false)?,
        "profile": if cfg!(debug_assertions) { "debug" } else { "release" },
        "featureSet": if cfg!(feature = "alloc-count") {
            "decision-workflow,stage-metrics,alloc-count"
        } else {
            "decision-workflow,stage-metrics"
        },
        "rustc": rustc_version(),
        "targetTriple": target_triple(),
        "git": {
            "commit": source_commit(),
            "dirty": source_dirty()
        },
        "platform": {"os": env::consts::OS, "arch": env::consts::ARCH},
        "machine": {
            "logicalCores": available_parallelism().ok().map(usize::from),
            "osVersion": System::long_os_version().ok(),
            "kernel": System::kernel_version().ok()
        },
        "measurement": {
            "nodes": parameters.nodes,
            "responseBytes": parameters.response_bytes,
            "warmupExecutions": warmup,
            "executions": samples,
            "sequential": true,
            "endToEnd": {
                "p50Nanos": durations[(durations.len() - 1) / 2],
                "p95Nanos": durations[(durations.len() - 1) * 95 / 100],
                "maxNanos": durations[durations.len() - 1]
            },
            "processCpuMillisPerExecution": stop.cpu_millis.saturating_sub(start.cpu_millis) as f64 / executions as f64,
            "stagesPerExecution": totals.per_execution(),
            "allocations": allocations
        }
    });
    fs::write(output, serde_json::to_vec_pretty(&report)?)?;
    Ok(())
}

async fn start_partially_failing_server(
    routes: &BTreeMap<String, String>,
    response_bytes: usize,
) -> Result<FaultyHttpServer, Box<dyn Error>> {
    let body = response_body(response_bytes)?;
    let routes = routes
        .values()
        .enumerate()
        .map(|(index, route)| {
            let status = if index % 3 == 2 { 500 } else { 200 };
            (
                route.clone(),
                FaultBehavior::Respond {
                    status,
                    body: body.clone(),
                },
            )
        })
        .collect::<Vec<_>>();
    Ok(FaultyHttpServer::start(routes).await?)
}

struct StoredViewDigest;

impl StoredViewDigest {
    fn of(snapshot: &Value) -> Result<String, Box<dyn Error>> {
        let encoded = snapshot
            .get("redactedViewJson")
            .and_then(Value::as_str)
            .ok_or_else(|| IoError::other("snapshot has no stored view"))?;
        let view: Value = serde_json::from_slice(&BASE64.decode(encoded)?)?;
        let nodes = view
            .get("nodes")
            .and_then(Value::as_object)
            .map(|nodes| {
                nodes
                    .iter()
                    .map(|(name, node)| {
                        (
                            name.clone(),
                            Self::fields(node, &["status", "attempts", "error", "output"]),
                        )
                    })
                    .collect::<BTreeMap<_, _>>()
            })
            .unwrap_or_default();
        let canonical = json!({
            "status": view.get("status"),
            "revision": view.get("revision"),
            "state": view.get("state"),
            "timeline": Self::sorted_entries(
                &view,
                "timeline",
                &["kind", "node_id", "terminal_status", "error_message"],
            ),
            "incidents": Self::sorted_entries(
                &view,
                "incidents",
                &["type", "nodeId", "state", "message"],
            ),
            "nodes": nodes,
        });
        Ok(format!(
            "sha256:{}",
            hex::encode(Sha256::digest(serde_json::to_vec(&canonical)?))
        ))
    }

    fn fields(entry: &Value, names: &[&str]) -> Value {
        Value::Array(
            names
                .iter()
                .map(|name| entry.get(*name).cloned().unwrap_or(Value::Null))
                .collect(),
        )
    }

    fn sorted_entries(view: &Value, key: &str, names: &[&str]) -> Vec<String> {
        let mut entries = view
            .get(key)
            .and_then(Value::as_array)
            .map(|entries| {
                entries
                    .iter()
                    .map(|entry| Self::fields(entry, names).to_string())
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        entries.sort_unstable();
        entries
    }
}

struct BenchmarkEgressResolver;

#[async_trait]
impl EgressResolver for BenchmarkEgressResolver {
    async fn resolve(&self, host: &str, port: u16) -> Result<Vec<IpAddr>, EgressError> {
        lookup_host((host, port))
            .await
            .map(|addresses| addresses.map(|address| address.ip()).collect())
            .map_err(|error| EgressError::Resolution {
                host: host.into(),
                message: error.to_string(),
            })
    }
}

fn build_inline_kernel(
    document: &WorkflowDocument,
    address: SocketAddr,
) -> Result<ExecutionKernel, Box<dyn Error>> {
    let registry = Arc::new(BuiltinOperators::with_builtins()?);
    install_connector_package(&http_package(), registry.as_ref())?;
    install_connector_package(&DataValidationConnector::package(), registry.as_ref())?;
    install_connector_package(&DecisionTableConnector::package(), registry.as_ref())?;
    if document
        .clone()
        .into_validated(registry.as_operator_registry())
        .is_err()
    {
        return Err(IoError::other("decision workflow document failed validation").into());
    }
    let provider = HttpProvider::new([HTTP_REQUEST_CAPABILITY])
        .map_err(|_| IoError::other("PERF16 HTTP provider initialization failed"))?;
    let payload = decision_asset();
    let digest = ResolvedAsset::payload_digest(&payload)
        .map_err(|_| IoError::other("PERF16 decision asset digest failed"))?;
    let assets: Arc<dyn AssetResolverPort> = Arc::new(WorkloadAssets {
        asset: ResolvedAsset {
            reference: AssetRef {
                id: "decision-workload".into(),
                version: 1,
                digest: Some(digest),
            },
            payload,
        },
    });
    let mut ports = RuntimePorts::default();
    ports.insert_connector::<CapabilityConnectorKey>(Arc::new(provider));
    ports.asset_registry = Some(assets);
    let policy = EgressPolicy {
        allowed_origins: [OriginRule::new(
            "http",
            address.ip().to_string(),
            Some(address.port()),
        )]
        .into_iter()
        .collect(),
        deny_by_default: true,
        allow_private_networks: true,
        ..Default::default()
    };
    let authorizer: Arc<dyn EgressAuthorizer> =
        Arc::new(PolicyEgressAuthorizer::new(policy, BenchmarkEgressResolver));
    ports.insert_connector::<EgressAuthorizerConnectorKey>(authorizer);
    Ok(ExecutionKernel::in_process(InProcessOptions {
        registry,
        ports,
        ..InProcessOptions::default()
    })?)
}

async fn run_inline_execution(
    kernel: &ExecutionKernel,
    document: &WorkflowDocument,
    seed: u64,
) -> Result<Option<String>, Box<dyn Error>> {
    let context = NodeContext::default();
    let event = execution_input(seed)
        .as_object()
        .cloned()
        .unwrap_or_default();
    let result = kernel
        .apply(KernelContext::start(
            &context,
            Signal::Start {
                definition: document.clone(),
                event,
                context: Map::new(),
                options: Box::new(StartOptions::default()),
            },
        ))
        .await
        .map_err(|_error| IoError::other("inline kernel execution could not run"))?;
    match result {
        KernelExecutionResult::Finished(run) if run.status.as_str() == "succeeded" => Ok(None),
        KernelExecutionResult::Finished(run) => {
            let failed = run
                .nodes
                .iter()
                .filter(|(_, node)| !node.error.is_empty())
                .take(3)
                .map(|(name, node)| {
                    format!(
                        "{name}: {}",
                        format!("{node:?}").chars().take(700).collect::<String>()
                    )
                })
                .collect::<Vec<_>>();
            Ok(Some(format!("{} {failed:?}", run.status.as_str())))
        }
        _ => Ok(Some("not finished".into())),
    }
}

async fn run_inline_stages() -> Result<(), Box<dyn Error>> {
    let parameters = Parameters::from_environment()?;
    let samples = env_usize("FLEKTOR_BENCH_STAGE_SAMPLES", 50)?;
    let warmup = env_usize_allow_zero("FLEKTOR_BENCH_STAGE_WARMUP", 5)?;
    let output = output_path()?;
    let (mut definition, digest, _, route_map) = make_document(
        parameters.nodes,
        parameters.response_bytes,
        parameters.seed,
        false,
    )?;
    let server = start_fault_server(
        &route_map,
        parameters.response_bytes,
        parameters.seed,
        parameters.faults,
    )
    .await?;
    let base_url = format!("http://{}", server.address());
    inject_base_url(&mut definition, &base_url);
    let authoring: AuthoringWorkflow = serde_json::from_value(definition)?;
    let document = AuthoringConverter::convert(&authoring)
        .map_err(|_| IoError::other("PERF16 authoring conversion failed"))?;
    let kernel = build_inline_kernel(&document, server.address())?;
    for iteration in 0..warmup {
        let seed = parameters.seed.wrapping_add(iteration as u64);
        if let Some(failure) = run_inline_execution(&kernel, &document, seed).await? {
            return Err(IoError::other(failure).into());
        }
    }
    let mut meter = ProcessMeter::new()?;
    #[cfg(feature = "alloc-count")]
    AllocationCounts::reset_peak();
    #[cfg(feature = "alloc-count")]
    let allocation_start = AllocationCounts::now();
    let start = meter.sample()?;
    let mut durations = Vec::with_capacity(samples);
    for iteration in 0..samples {
        let seed = parameters.seed.wrapping_add((warmup + iteration) as u64);
        let started = Instant::now();
        let failure = run_inline_execution(&kernel, &document, seed).await?;
        durations.push(started.elapsed().as_nanos());
        if let Some(failure) = failure {
            return Err(IoError::other(failure).into());
        }
    }
    let stop = meter.sample()?;
    let executions = u64::try_from(samples)?;
    #[cfg(feature = "alloc-count")]
    let allocations = {
        let allocated = AllocationCounts::now().since(allocation_start);
        json!({
            "bytesPerExecution": allocated.bytes as f64 / executions as f64,
            "blocksPerExecution": allocated.blocks as f64 / executions as f64,
            "peakLiveBytes": AllocationCounts::peak_live_bytes()
        })
    };
    #[cfg(not(feature = "alloc-count"))]
    let allocations = Value::Null;
    server.shutdown().await?;
    durations.sort_unstable();
    let report = json!({
        "schemaVersion": 3,
        "benchmark": INLINE_LANE,
        "backend": "in_process",
        "workloadRevision": WORKLOAD_REVISION,
        "digest": digest,
        "workloadDigest": workload_digest(parameters.nodes, parameters.response_bytes, parameters.seed, false)?,
        "profile": if cfg!(debug_assertions) { "debug" } else { "release" },
        "featureSet": if cfg!(feature = "alloc-count") {
            "decision-workflow,alloc-count"
        } else {
            "decision-workflow"
        },
        "rustc": rustc_version(),
        "targetTriple": target_triple(),
        "git": {
            "commit": source_commit(),
            "dirty": source_dirty()
        },
        "platform": {"os": env::consts::OS, "arch": env::consts::ARCH},
        "machine": {
            "logicalCores": available_parallelism().ok().map(usize::from),
            "osVersion": System::long_os_version().ok(),
            "kernel": System::kernel_version().ok()
        },
        "measurement": {
            "nodes": parameters.nodes,
            "responseBytes": parameters.response_bytes,
            "warmupExecutions": warmup,
            "executions": samples,
            "sequential": true,
            "endToEnd": {
                "p50Nanos": durations[(durations.len() - 1) / 2],
                "p95Nanos": durations[(durations.len() - 1) * 95 / 100],
                "maxNanos": durations[durations.len() - 1]
            },
            "processCpuMillisPerExecution": stop.cpu_millis.saturating_sub(start.cpu_millis) as f64 / executions as f64,
            "allocations": allocations
        }
    });
    fs::write(output, serde_json::to_vec_pretty(&report)?)?;
    Ok(())
}

async fn run_differential() -> Result<(), Box<dyn Error>> {
    let parameters = Parameters::from_environment()?;
    let seeds = env_usize("FLEKTOR_BENCH_DIFF_SEEDS", 100)?;
    let output = output_path()?;
    let mut cells = Vec::new();
    let only_cell = env::var("FLEKTOR_BENCH_DIFF_CELL")
        .ok()
        .and_then(|value| value.parse::<usize>().ok());
    let mut cell_index = 0_usize;
    for nodes in [40_usize, 80, 160] {
        for (compact, faulty) in [(false, false), (true, false), (false, true), (true, true)] {
            cell_index += 1;
            if only_cell.is_some_and(|only| only != cell_index) {
                continue;
            }
            let (mut definition, _, _, route_map) =
                make_document(nodes, parameters.response_bytes, parameters.seed, compact)?;
            let server = if faulty {
                start_partially_failing_server(&route_map, parameters.response_bytes).await?
            } else {
                start_fault_server(
                    &route_map,
                    parameters.response_bytes,
                    parameters.seed,
                    parameters.faults,
                )
                .await?
            };
            let base_url = format!("http://{}", server.address());
            inject_base_url(&mut definition, &base_url);
            let host = build_host(base_url, HostTuning::from_environment()?).await?;
            eprintln!("differential cell nodes={nodes} compact={compact} faulty={faulty}");
            let registration = host.register(definition).await?;
            let mut digests = Vec::with_capacity(seeds);
            for iteration in 0..seeds {
                let seed = parameters.seed.wrapping_add(iteration as u64);
                let result = match host
                    .run(registration.workflow_id.clone(), execution_input(seed))
                    .await
                {
                    Ok(result) => result,
                    Err(error) => {
                        let observed = json!({ "runError": error.to_string() });
                        let encoded = serde_json::to_vec(&observed)?;
                        digests.push(format!("sha256:{}", hex::encode(Sha256::digest(encoded))));
                        continue;
                    }
                };
                let reference = SdkExecutionRef::new(&result.execution_id, &result.run_id);
                let snapshot = host.executions().get(reference).await?;
                let stored_view = StoredViewDigest::of(&snapshot.raw)?;
                let observed = json!({
                    "status": result.status.as_str(),
                    "revision": result.revision,
                    "output": result.output,
                    "errorCode": result.error.map(|error| error.code.to_string()),
                    "storedView": stored_view,
                });
                let encoded = serde_json::to_vec(&observed)?;
                digests.push(format!("sha256:{}", hex::encode(Sha256::digest(encoded))));
            }
            host.close().await?;
            server.shutdown().await?;
            cells.push(
                json!({ "nodes": nodes, "compact": compact, "faulty": faulty, "digests": digests }),
            );
        }
    }
    let report = json!({ "lane": DIFFERENTIAL_LANE, "seeds": seeds, "cells": cells });
    fs::write(output, serde_json::to_vec_pretty(&report)?)?;
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    if env::args_os().nth(1).is_some_and(|arg| arg == FIXTURE_FLAG) {
        return run_fault_fixture().await;
    }
    let lane = env::var("FLEKTOR_BENCH_LANE").unwrap_or_else(|_| BENCHMARK_LANE.into());
    if lane == STAGE_LANE {
        #[cfg(feature = "stage-metrics")]
        {
            black_box(run_stages().await?);
            return Ok(());
        }
        #[cfg(not(feature = "stage-metrics"))]
        return Err(IoError::new(
            ErrorKind::InvalidInput,
            "decision_stages requires the stage-metrics Cargo feature",
        )
        .into());
    }
    if lane == DIFFERENTIAL_LANE {
        return run_differential().await;
    }
    if lane == INLINE_LANE {
        return run_inline_stages().await;
    }
    if lane == ALLOCATION_LANE {
        #[cfg(feature = "alloc-profile")]
        {
            black_box(run_allocation().await?);
            return Ok(());
        }
        #[cfg(not(feature = "alloc-profile"))]
        return Err(IoError::new(
            ErrorKind::InvalidInput,
            "decision_load_alloc requires the alloc-profile Cargo feature",
        )
        .into());
    }
    black_box(run().await?);
    Ok(())
}

#[cfg(test)]
#[path = "decision_workflow_benchmark_tests.rs"]
mod tests;

/// Selects the volatile store or, with the `postgres-state` feature, one shared PostgreSQL store.
struct DurableStore;

impl DurableStore {
    #[cfg(not(feature = "postgres-state"))]
    async fn composition(extensions: AdapterBundle) -> Result<HostComposition, IoError> {
        let _ = env_text("FLEKTOR_BENCH_STORE");
        HostComposition::stateless()
            .with_extensions(extensions)
            .map_err(|_| IoError::other("PERF10 Host extension composition failed"))
    }

    #[cfg(feature = "postgres-state")]
    async fn composition(extensions: AdapterBundle) -> Result<HostComposition, IoError> {
        if env_text("FLEKTOR_BENCH_STORE").as_deref() != Some("postgres") {
            return HostComposition::stateless()
                .with_extensions(extensions)
                .map_err(|_| IoError::other("PERF10 Host extension composition failed"));
        }
        let dsn = env_text("FLEKTOR_BENCH_POSTGRES_URL")
            .ok_or_else(|| IoError::other("FLEKTOR_BENCH_POSTGRES_URL is required"))?;
        let options = PostgresOptions::new("perf10/postgres-dsn")
            .with_tls(PostgresTls {
                mode: TlsMode::Disable,
                root_certificate: None,
                client_certificate: None,
                client_key: None,
            })
            .map_err(|_| IoError::other("PostgreSQL options are invalid"))?;
        let storage = PostgresStorage::connect(options, &EnvironmentDsn(dsn))
            .await
            .map_err(|_| IoError::other("PostgreSQL connection failed"))?;
        storage
            .migrate_schema()
            .await
            .map_err(|_| IoError::other("PostgreSQL migration failed"))?;
        let queue = Arc::new(PostgresJobQueue::new(storage.clone()));
        let state: Arc<dyn StateStorePort> = Arc::new(PostgresStateStore::new(storage.clone()));
        let flow_state: Arc<dyn StateStorePort> =
            if env_text("FLEKTOR_BENCH_FLOW_STATE").as_deref() == Some("memory") {
                VolatileStateStore::new()
            } else {
                Arc::clone(&state)
            };
        let flow = Arc::new(StateBackedFlowControlStore::new(flow_state));
        let membership = Arc::new(
            PostgresMembership::new(storage.clone(), EngineMembershipConfig::default())
                .map_err(|_| IoError::other("PostgreSQL membership is invalid"))?,
        );
        let adapters = extensions
            .persistence(PersistenceBundle::new(Arc::new(storage.clone())).with_state_store(state))
            .queue(QueueBundle::new(queue.clone(), queue))
            .resource(Arc::new(storage.readiness_resource()))
            .port(
                "engine_membership",
                membership as Arc<dyn EngineMembershipPort>,
            )
            .port("flow_control", flow as Arc<dyn FlowControlStorePort>)
            .port(
                "timer",
                Arc::new(PostgresTimer::new(storage.clone())) as Arc<dyn TimerPort>,
            )
            .port(
                "scheduler",
                Arc::new(PostgresScheduler::new(storage)) as Arc<dyn SchedulerAdapter>,
            );
        Ok(HostComposition::durable(adapters))
    }
}

#[cfg(feature = "postgres-state")]
struct EnvironmentDsn(String);

#[cfg(feature = "postgres-state")]
impl SecretHandleResolver for EnvironmentDsn {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        if handle == "perf10/postgres-dsn" {
            Ok(self.0.as_bytes().to_vec())
        } else {
            Err(OperatorError::new(
                "secret.not_found",
                "unknown benchmark handle",
            ))
        }
    }
}
