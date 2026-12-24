use std::env;
use std::error::Error;
use std::fs;
use std::hint::black_box;
use std::io::{Error as IoError, ErrorKind};
use std::mem::{replace, take};
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::thread::{self, JoinHandle};
use std::time::Instant;

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use flektor_contracts::domain::node::{
    EventSubscription, SubscriptionKind, SubscriptionState, Subscriptions,
};
use flektor_core::expressions::{AggregateEvaluator, Env, ExprPlanCache};
use flektor_decision_table::{DecisionTableConnector, KIND as DECISION_TABLE_KIND};
use flektor_host::plugin_manager::{
    PluginArtifact, PluginArtifactLane, PluginArtifactMode, PluginDependency, PluginIndex,
    PluginIndexEntry, PluginPackageMetadata, PluginPackageType, PluginPermissions,
    PluginProvenance,
};
use flektor_plugin_sdk::json_schema::{SchemaLimits, SchemaValidator};
use flektor_plugin_sdk::{
    ComponentExecutionPolicy, ConnectorServices, Invocation, OperatorError, OperatorHandler,
    ResourceResolver, canonical_request_digest,
};
use flektor_provider_http::provider::internal::normalize_graphql_output;
use futures::executor::block_on;
use rand::seq::SliceRandom;
use rand::{SeedableRng, rngs::StdRng};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

#[cfg(feature = "alloc-profile")]
mod allocation_profile;

#[cfg(feature = "alloc-profile")]
use allocation_profile::AllocationProfiler;

const WORKLOAD_REVISION: &str = "domain-suspicion-perf00-v2";
const SUBSCRIPTION_SIZES: [usize; 3] = [64, 1_024, 8_192];
const AGGREGATE_SIZES: [usize; 2] = [1_000, 10_000];
const DISTINCT_SIZES: [usize; 3] = [500, 2_000, 8_000];
const SORT_SIZES: [usize; 3] = [1_000, 4_000, 10_000];
const SCHEMA_UNIQUE_SIZES: [usize; 3] = [200, 800, 3_000];
const PATTERN_PROPERTY_SIZES: [usize; 3] = [16, 64, 256];
const PLAN_CACHE_THREADS: [usize; 3] = [1, 4, 16];
const PLUGIN_INDEX_SIZES: [usize; 3] = [100, 1_000, 8_000];
const DECISION_TABLE_SIZES: [usize; 3] = [100, 1_000, 10_000];
const GRAPHQL_PAYLOAD_SIZES: [usize; 3] = [1 << 20, 8 << 20, 64 << 20];
const PLAN_CACHE_OPERATIONS: usize = 16_384;
const SCHEMA_UNIQUE_VALIDATION_STEPS: usize = 10_000_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Lane {
    SubscriptionsRegister,
    AggregateCount,
    AggregateSum,
    AggregateDistinctUnique,
    AggregateDistinctDuplicates,
    AggregateSortNested,
    SchemaUniqueItems,
    SchemaPatternProperties,
    PlanCacheHit,
    PluginIndexValidate,
    DecisionTableInvoke,
    GraphqlSizeCheck,
}

impl Lane {
    const ALL: [Self; 12] = [
        Self::SubscriptionsRegister,
        Self::AggregateCount,
        Self::AggregateSum,
        Self::AggregateDistinctUnique,
        Self::AggregateDistinctDuplicates,
        Self::AggregateSortNested,
        Self::SchemaUniqueItems,
        Self::SchemaPatternProperties,
        Self::PlanCacheHit,
        Self::PluginIndexValidate,
        Self::DecisionTableInvoke,
        Self::GraphqlSizeCheck,
    ];

    fn from_name(value: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|lane| lane.name() == value)
    }

    const fn name(self) -> &'static str {
        match self {
            Self::SubscriptionsRegister => "subscriptions_register",
            Self::AggregateCount => "aggregate_count",
            Self::AggregateSum => "aggregate_sum",
            Self::AggregateDistinctUnique => "aggregate_distinct_unique",
            Self::AggregateDistinctDuplicates => "aggregate_distinct_duplicates",
            Self::AggregateSortNested => "aggregate_sort_nested",
            Self::SchemaUniqueItems => "schema_unique_items",
            Self::SchemaPatternProperties => "schema_pattern_properties",
            Self::PlanCacheHit => "plan_cache_hit",
            Self::PluginIndexValidate => "plugin_index_validate",
            Self::DecisionTableInvoke => "decision_table_invoke",
            Self::GraphqlSizeCheck => "graphql_size_check",
        }
    }

    const fn sizes(self) -> &'static [usize] {
        match self {
            Self::SubscriptionsRegister => &SUBSCRIPTION_SIZES,
            Self::AggregateCount | Self::AggregateSum => &AGGREGATE_SIZES,
            Self::AggregateDistinctUnique | Self::AggregateDistinctDuplicates => &DISTINCT_SIZES,
            Self::AggregateSortNested => &SORT_SIZES,
            Self::SchemaUniqueItems => &SCHEMA_UNIQUE_SIZES,
            Self::SchemaPatternProperties => &PATTERN_PROPERTY_SIZES,
            Self::PlanCacheHit => &PLAN_CACHE_THREADS,
            Self::PluginIndexValidate => &PLUGIN_INDEX_SIZES,
            Self::DecisionTableInvoke => &DECISION_TABLE_SIZES,
            Self::GraphqlSizeCheck => &GRAPHQL_PAYLOAD_SIZES,
        }
    }

    const fn size_unit(self) -> &'static str {
        match self {
            Self::SubscriptionsRegister => "nodes",
            Self::AggregateCount
            | Self::AggregateSum
            | Self::AggregateDistinctUnique
            | Self::AggregateDistinctDuplicates
            | Self::AggregateSortNested
            | Self::SchemaUniqueItems
            | Self::SchemaPatternProperties => "elements",
            Self::PlanCacheHit => "threads",
            Self::PluginIndexValidate => "packages",
            Self::DecisionTableInvoke => "rules",
            Self::GraphqlSizeCheck => "bytes",
        }
    }
}

#[expect(
    clippy::large_enum_variant,
    reason = "Benchmark workload payloads stay inline so fixture construction does not add heap allocations."
)]
enum DomainOperation {
    Subscription,
    Builtin,
    Schema(SchemaValidator),
    PlanCache(PlanCacheWorkload),
    PluginIndex(PluginIndex),
    DecisionTable(DecisionTableWorkload),
    GraphqlSizeCheck(GraphqlSizeCheckWorkload),
}

struct DomainWorkload {
    lane: Lane,
    size: usize,
    input: Value,
    payload_bytes: usize,
    expected: Value,
    digest: String,
    registered_at: DateTime<Utc>,
    operation: DomainOperation,
}

impl DomainWorkload {
    fn new(lane: Lane, size: usize) -> Result<Self, Box<dyn Error>> {
        let (input, expected, payload_bytes, operation) = match lane {
            Lane::SubscriptionsRegister => (
                Value::Null,
                json!({
                    "activeCount": size,
                    "ordered": true,
                    "registeredCount": size,
                }),
                0,
                DomainOperation::Subscription,
            ),
            Lane::AggregateCount | Lane::AggregateSum => {
                let input = Value::Array((0..size).map(|value| json!(value)).collect());
                let expected = if lane == Lane::AggregateCount {
                    json!(size)
                } else {
                    json!((size as u64) * ((size - 1) as u64) / 2)
                };
                (input, expected, 0, DomainOperation::Builtin)
            }
            Lane::AggregateDistinctUnique | Lane::AggregateDistinctDuplicates => {
                let count = if lane == Lane::AggregateDistinctDuplicates {
                    size.min(16)
                } else {
                    size
                };
                let mut expected = Vec::with_capacity(count);
                let input = (0..size)
                    .map(|index| {
                        let value = if lane == Lane::AggregateDistinctDuplicates {
                            index % 16
                        } else {
                            index
                        };
                        let item = json!({"id": value, "tag": format!("t{value}")});
                        if index < 16 || lane == Lane::AggregateDistinctUnique {
                            expected.push(item.clone());
                        }
                        item
                    })
                    .collect::<Vec<_>>();
                (
                    Value::Array(input),
                    Value::Array(expected),
                    0,
                    DomainOperation::Builtin,
                )
            }
            Lane::AggregateSortNested => {
                let mut expected = (0..size).map(nested_sort_item).collect::<Vec<_>>();
                let mut input = expected.clone();
                input.shuffle(&mut StdRng::seed_from_u64(0xF1EC_7000));
                let expected = Value::Array(take(&mut expected));
                (Value::Array(input), expected, 0, DomainOperation::Builtin)
            }
            Lane::SchemaUniqueItems => {
                let input = Value::Array(
                    (0..size)
                        .map(|index| json!({"id": index, "tag": format!("item-{index}")}))
                        .collect(),
                );
                let schema = json!({"type": "array", "uniqueItems": true});
                let limits = SchemaLimits {
                    max_validation_steps: SCHEMA_UNIQUE_VALIDATION_STEPS,
                    ..SchemaLimits::default()
                };
                let validator = SchemaValidator::compile_value(&schema, limits)
                    .map_err(|_| IoError::other("benchmark unique-items schema is invalid"))?;
                (
                    input,
                    json!({"valid": true}),
                    0,
                    DomainOperation::Schema(validator),
                )
            }
            Lane::SchemaPatternProperties => {
                let mut properties = Map::new();
                for index in 0..size {
                    let group = index % 8;
                    properties.insert(format!("field{group}-key-{index:04}"), json!(index));
                }
                let input = Value::Object(properties);
                let schema = json!({
                    "type": "object",
                    "patternProperties": {
                        "^field0-": {"type": "integer"},
                        "^field1-": {"type": "integer"},
                        "^field2-": {"type": "integer"},
                        "^field3-": {"type": "integer"},
                        "^field4-": {"type": "integer"},
                        "^field5-": {"type": "integer"},
                        "^field6-": {"type": "integer"},
                        "^field7-": {"type": "integer"}
                    },
                    "additionalProperties": false
                });
                let validator = SchemaValidator::compile_value(&schema, SchemaLimits::default())
                    .map_err(|_| {
                        IoError::other("benchmark pattern-properties schema is invalid")
                    })?;
                (
                    input,
                    json!({"valid": true}),
                    0,
                    DomainOperation::Schema(validator),
                )
            }
            Lane::PlanCacheHit => {
                let input = json!({
                    "expression": "@execution.startedAt",
                    "operations": PLAN_CACHE_OPERATIONS,
                    "threads": size
                });
                (
                    input,
                    json!({"cacheEntries": 1, "operations": PLAN_CACHE_OPERATIONS}),
                    0,
                    DomainOperation::PlanCache(PlanCacheWorkload::new(size)?),
                )
            }
            Lane::PluginIndexValidate => {
                let index = plugin_index(size)?;
                let input = serde_json::to_value(&index)?;
                (
                    input,
                    json!({"valid": true, "packages": size}),
                    0,
                    DomainOperation::PluginIndex(index),
                )
            }
            Lane::DecisionTableInvoke => {
                let (workload, input, expected) = DecisionTableWorkload::new(size)?;
                (input, expected, 0, DomainOperation::DecisionTable(workload))
            }
            Lane::GraphqlSizeCheck => {
                let (workload, input, expected) = GraphqlSizeCheckWorkload::new(size);
                (
                    input,
                    expected,
                    size,
                    DomainOperation::GraphqlSizeCheck(workload),
                )
            }
        };
        let input_bytes = serde_json::to_vec(&input)?;
        let mut digest = Sha256::new();
        digest.update(lane.name().as_bytes());
        digest.update(b":");
        digest.update(size.to_le_bytes());
        digest.update(b":");
        if lane == Lane::SchemaUniqueItems {
            digest.update(SCHEMA_UNIQUE_VALIDATION_STEPS.to_le_bytes());
            digest.update(b":");
        }
        digest.update(&input_bytes);
        Ok(Self {
            lane,
            size,
            input,
            payload_bytes: if payload_bytes == 0 {
                input_bytes.len()
            } else {
                payload_bytes
            },
            expected,
            digest: format!("sha256:{}", hex::encode(digest.finalize())),
            registered_at: DateTime::UNIX_EPOCH,
            operation,
        })
    }

    fn execute(&mut self) -> Result<Value, Box<dyn Error>> {
        match self.lane {
            Lane::SubscriptionsRegister => Ok(self.register_subscriptions()),
            Lane::AggregateCount => self.evaluate_aggregate("$count"),
            Lane::AggregateSum => self.evaluate_aggregate("$sum"),
            Lane::AggregateDistinctUnique | Lane::AggregateDistinctDuplicates => {
                self.evaluate_collection("$distinct")
            }
            Lane::AggregateSortNested => self.evaluate_collection("$sort"),
            _ => match &mut self.operation {
                DomainOperation::Subscription | DomainOperation::Builtin => {
                    Err(IoError::other("benchmark operation does not match its lane").into())
                }
                DomainOperation::Schema(validator) => {
                    Ok(json!({"valid": validator.validate(&self.input).is_ok()}))
                }
                DomainOperation::PlanCache(workload) => workload.execute(),
                DomainOperation::PluginIndex(index) => Ok(json!({
                    "valid": index.validate().is_ok(),
                    "packages": self.size,
                })),
                DomainOperation::DecisionTable(workload) => workload.execute(),
                DomainOperation::GraphqlSizeCheck(workload) => workload.execute(),
            },
        }
    }

    fn register_subscriptions(&self) -> Value {
        let mut subscriptions = Subscriptions::default();
        for index in 0..self.size {
            subscriptions.register(EventSubscription {
                node: format!("node-{index}"),
                invocation_id: format!("invocation-{index}"),
                kind: SubscriptionKind::event_any("benchmark.ready"),
                registered_at: self.registered_at,
                expires_at: None,
                state: SubscriptionState::Pending,
                registration: Value::Null,
                requested_wake: None,
            });
        }
        let ordered = subscriptions
            .entries()
            .iter()
            .enumerate()
            .all(|(index, item)| item.node == format!("node-{index}"));
        json!({
            "activeCount": subscriptions.active_count(),
            "ordered": ordered,
            "registeredCount": subscriptions.len(),
        })
    }

    fn evaluate_aggregate(&self, operator: &str) -> Result<Value, Box<dyn Error>> {
        let input = json!({"from": self.input});
        Ok(AggregateEvaluator::evaluate_aggregate(
            operator,
            &input,
            &Env::empty(),
            0,
        )?)
    }

    fn evaluate_collection(&self, operator: &str) -> Result<Value, Box<dyn Error>> {
        let input = json!({"from": self.input});
        Ok(AggregateEvaluator::evaluate_collection(
            operator,
            &input,
            &Env::empty(),
            0,
        )?)
    }
}

fn nested_sort_item(index: usize) -> Value {
    let key = format!("{index:05}");
    json!({
        "field0": {"index": key, "value": {"score": index, "label": "a"}},
        "field1": {"index": key, "value": {"score": index + 1, "label": "b"}},
        "field2": {"index": key, "value": {"score": index + 2, "label": "c"}},
        "field3": {"index": key, "value": {"score": index + 3, "label": "d"}},
        "field4": {"index": key, "value": {"score": index + 4, "label": "e"}},
        "field5": {"index": key, "value": {"score": index + 5, "label": "f"}}
    })
}

struct PlanCacheWorkload {
    cache: Arc<ExprPlanCache>,
    barrier: Arc<Barrier>,
    stopping: Arc<AtomicBool>,
    completed: Arc<AtomicUsize>,
    workers: Vec<JoinHandle<()>>,
}

impl PlanCacheWorkload {
    #[expect(
        clippy::expect_used,
        reason = "The fixed cache fixture uses an expression validated before its workers start."
    )]
    fn new(threads: usize) -> Result<Self, Box<dyn Error>> {
        let expression = Arc::new(json!("@execution.startedAt"));
        let cache = Arc::new(ExprPlanCache::new(1));
        cache.get_or_compile("sha256:benchmark", "started-at", &expression)?;
        let barrier = Arc::new(Barrier::new(threads + 1));
        let stopping = Arc::new(AtomicBool::new(false));
        let completed = Arc::new(AtomicUsize::new(0));
        let operations_per_thread = PLAN_CACHE_OPERATIONS / threads;
        let mut workers = Vec::with_capacity(threads);
        for _ in 0..threads {
            let cache = Arc::clone(&cache);
            let expression = Arc::clone(&expression);
            let barrier = Arc::clone(&barrier);
            let stopping = Arc::clone(&stopping);
            let completed = Arc::clone(&completed);
            workers.push(thread::Builder::new().spawn(move || {
                loop {
                    barrier.wait();
                    if stopping.load(Ordering::Relaxed) {
                        break;
                    }
                    for _ in 0..operations_per_thread {
                        let plan = cache
                            .get_or_compile("sha256:benchmark", "started-at", &expression)
                            .expect("the warm plan cache hit remains valid");
                        black_box(plan);
                    }
                    completed.fetch_add(operations_per_thread, Ordering::Relaxed);
                    barrier.wait();
                }
            })?);
        }
        Ok(Self {
            cache,
            barrier,
            stopping,
            completed,
            workers,
        })
    }

    fn execute(&self) -> Result<Value, Box<dyn Error>> {
        self.completed.store(0, Ordering::Relaxed);
        self.barrier.wait();
        self.barrier.wait();
        let operations = self.completed.load(Ordering::Relaxed);
        if operations != PLAN_CACHE_OPERATIONS || self.cache.len() != 1 {
            return Err(IoError::other("plan-cache benchmark fixture changed").into());
        }
        Ok(json!({"cacheEntries": self.cache.len(), "operations": operations}))
    }
}

impl Drop for PlanCacheWorkload {
    fn drop(&mut self) {
        self.stopping.store(true, Ordering::Relaxed);
        self.barrier.wait();
        for worker in self.workers.drain(..) {
            let _ = worker.join();
        }
    }
}

fn plugin_index(size: usize) -> Result<PluginIndex, Box<dyn Error>> {
    let digest = format!("sha256:{}", "a".repeat(64));
    let permissions_hash = PluginPermissions::default().normalized_hash()?;
    let package_ids = (0..size)
        .map(|index| format!("benchmark-package-{index:05}"))
        .collect::<Vec<_>>();
    let packages = (0..size)
        .map(|index| {
            let dependencies = match index {
                0 => [1, 2],
                1 => [0, 2],
                _ => [0, 1],
            }
            .map(|dependency| PluginDependency {
                package_id: package_ids[dependency].clone(),
                version_compatibility: "^1.0.0".into(),
            })
            .into();
            let package_id = &package_ids[index];
            let provenance = PluginProvenance::new(
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "https://github.com/flektor-io/flektor",
                "flektor-perf-00-benchmark/1",
            )?;
            Ok(PluginIndexEntry {
                package_id: package_id.clone(),
                namespace: format!("benchmark.namespace.{index:05}"),
                version: "1.0.0".into(),
                engine_compatibility: "^1.0.0".into(),
                protocol_compatibility: "^1.0.0".into(),
                metadata: PluginPackageMetadata {
                    package_type: PluginPackageType::Connector,
                    license: "MIT".into(),
                    provenance,
                    contract_compatibility: "^1.0.0".into(),
                    abi_compatibility: "^1.0.0".into(),
                    dependencies,
                    adapter_descriptor: None,
                },
                artifacts: vec![PluginArtifact {
                    lane: PluginArtifactLane::Native,
                    profile: ComponentExecutionPolicy::TrustedNative,
                    mode: PluginArtifactMode::Sidecar,
                    target_triple: Some("x86_64-pc-windows-msvc".into()),
                    executable_path: "bin/operator.exe".into(),
                    executable_sha256: digest.clone(),
                    asset_name: format!("{package_id}-1.0.0.tar.zst"),
                    download_url: format!("https://packages.example.invalid/{package_id}.tar.zst"),
                    mirror_urls: Vec::new(),
                    sha256: digest.clone(),
                    compressed_size: 16,
                    unpacked_size: 32,
                    capabilities: Vec::new(),
                    permissions: PluginPermissions::default(),
                    operator_descriptors_digest: digest.clone(),
                }],
                permissions_hash: permissions_hash.clone(),
                operator_descriptors_digest: digest.clone(),
                operator_kinds: Vec::new(),
            })
        })
        .collect::<Result<Vec<_>, Box<dyn Error>>>()?;
    let now = Utc::now();
    Ok(PluginIndex {
        schema: "flektor.plugin-index/v1".into(),
        registry: "benchmark-registry".into(),
        sequence: 1,
        generated_at: now,
        expires_at: now + ChronoDuration::hours(1),
        release: "1.0.0".into(),
        source_revision: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
        revoked_roots: Vec::new(),
        next_roots: Vec::new(),
        packages,
    })
}

struct DecisionTableWorkload {
    handler: Arc<dyn OperatorHandler>,
    invocation: Invocation,
}

struct DecisionTableResourceResolver {
    payload: Value,
    digest: String,
}

impl ResourceResolver for DecisionTableResourceResolver {
    fn resolve(&self, resource: &str) -> Result<Value, OperatorError> {
        if resource != "asset:benchmark.rules:1" {
            return Err(OperatorError::new(
                "FLEKTOR.RESOURCE.NOT_FOUND",
                "benchmark rule asset is unavailable",
            ));
        }
        Ok(json!({"digest": self.digest, "payload": self.payload}))
    }
}

impl DecisionTableWorkload {
    fn new(size: usize) -> Result<(Self, Value, Value), Box<dyn Error>> {
        let rules = (0..size)
            .map(|index| {
                json!({
                    "id": format!("rule-{index:05}"),
                    "when": {"score": {"gte": 0}},
                    "then": {"decision": index}
                })
            })
            .collect::<Vec<_>>();
        let payload = json!({
            "format": "flektor.decision-table/v1",
            "hitPolicy": "first",
            "inputs": [{"name": "score", "type": "integer"}],
            "outputs": [{"name": "decision", "type": "integer"}],
            "rules": rules
        });
        let digest = canonical_request_digest(&payload)?;
        let input = json!({
            "asset": {"id": "benchmark.rules", "version": 1, "digest": digest},
            "values": {"score": 1}
        });
        let resolver = DecisionTableResourceResolver {
            payload: payload.clone(),
            digest,
        };
        let services = ConnectorServices {
            resources: Arc::new(resolver),
            ..ConnectorServices::default()
        };
        let invocation = Invocation {
            operation_kind: DECISION_TABLE_KIND.into(),
            input: input.clone(),
            services,
            ..Invocation::default()
        };
        let handler = DecisionTableConnector::registration().handler;
        let expected = json!({"matched": ["rule-00000"], "output": {"decision": 0}});
        Ok((
            Self {
                handler,
                invocation,
            },
            json!({"asset": payload, "invocation": input}),
            expected,
        ))
    }

    fn execute(&self) -> Result<Value, Box<dyn Error>> {
        let result = block_on(self.handler.invoke(self.invocation.clone()))?;
        Ok(result.output)
    }
}

struct GraphqlSizeCheckWorkload {
    response: Value,
    payload_bytes: usize,
    max_bytes: u64,
}

impl GraphqlSizeCheckWorkload {
    fn new(payload_bytes: usize) -> (Self, Value, Value) {
        let body = "x".repeat(payload_bytes);
        let payload_digest = hex::encode(Sha256::digest(body.as_bytes()));
        let response = json!({"data": body});
        let input = json!({"payloadBytes": payload_bytes, "payloadDigest": payload_digest});
        let max_bytes = (payload_bytes as u64).saturating_add(1_024);
        let expected = json!({"accepted": true, "payloadBytes": payload_bytes});
        (
            Self {
                response,
                payload_bytes,
                max_bytes,
            },
            input,
            expected,
        )
    }

    fn execute(&mut self) -> Result<Value, Box<dyn Error>> {
        let response = replace(&mut self.response, Value::Null);
        let normalized = normalize_graphql_output(response, self.max_bytes)?;
        let payload_bytes = normalized
            .get("data")
            .and_then(Value::as_str)
            .map(str::len)
            .unwrap_or_default();
        self.response = normalized;
        if payload_bytes != self.payload_bytes {
            return Err(IoError::other("GraphQL benchmark fixture changed").into());
        }
        Ok(json!({"accepted": true, "payloadBytes": payload_bytes}))
    }
}

struct BenchmarkCommand {
    lane: Lane,
    size: usize,
    warmup: usize,
    iterations: usize,
    output: String,
}

impl BenchmarkCommand {
    fn from_environment() -> Result<Self, Box<dyn Error>> {
        let lane_name =
            env::var("FLEKTOR_BENCH_LANE").unwrap_or_else(|_| Lane::ALL[0].name().into());
        let lane = Lane::from_name(&lane_name).ok_or_else(|| {
            IoError::new(
                ErrorKind::InvalidInput,
                format!("unsupported domain benchmark lane: {lane_name}"),
            )
        })?;
        let size = Self::environment_usize("FLEKTOR_BENCH_SIZE", lane.sizes()[0])?;
        if !lane.sizes().contains(&size) {
            return Err(IoError::new(
                ErrorKind::InvalidInput,
                format!("unsupported size {size} for {}", lane.name()),
            )
            .into());
        }
        let output = env::args()
            .skip_while(|argument| argument != "--output")
            .nth(1)
            .unwrap_or_else(|| "target/profiling/domain-results.json".into());
        Ok(Self {
            lane,
            size,
            warmup: Self::environment_usize("FLEKTOR_BENCH_WARMUP", 1)?,
            iterations: Self::environment_usize("FLEKTOR_BENCH_ITERATIONS", 5)?,
            output,
        })
    }

    fn environment_usize(name: &str, default: usize) -> Result<usize, Box<dyn Error>> {
        match env::var(name) {
            Ok(value) => Ok(value.parse()?),
            Err(env::VarError::NotPresent) => Ok(default),
            Err(error) => Err(error.into()),
        }
    }

    fn run(self) -> Result<(), Box<dyn Error>> {
        let mut workload = DomainWorkload::new(self.lane, self.size)?;
        let expected = workload.expected.clone();
        let validation = workload.execute()?;
        if validation != expected {
            return Err(IoError::other(format!(
                "{} fixture returned {validation}, expected {expected}",
                self.lane.name(),
                validation = "<redacted>"
            ))
            .into());
        }
        let measurement = self.measure(&mut workload, &expected)?;
        let result = json!({
            "schemaVersion": 3,
            "benchmark": "domain-suspicion",
            "workloadRevision": WORKLOAD_REVISION,
            "digest": workload.digest,
            "iterations": self.iterations,
            "warmupIterations": self.warmup,
            "repeatedCalls": 1,
            "profile": env::var("FLEKTOR_BENCH_PROFILE").unwrap_or_else(|_| {
                if cfg!(debug_assertions) { "debug".into() } else { "release".into() }
            }),
            "featureSet": env::var("FLEKTOR_BENCH_FEATURES").unwrap_or_else(|_| "[]".into()),
            "rustc": Self::command_output("rustc", &["--version"]),
            "targetTriple": Self::command_output("rustc", &["-vV"]).and_then(|value| {
                value.lines().find_map(|line| line.strip_prefix("host: ")).map(str::to_owned)
            }),
            "git": {
                "commit": Self::command_output("git", &["rev-parse", "HEAD"]),
                "dirty": Self::command_output("git", &["status", "--porcelain"])
                    .is_some_and(|status| !status.is_empty()),
            },
            "platform": {"os": env::consts::OS, "arch": env::consts::ARCH},
            "boundary": "in-process domain operation",
            "providerIncluded": false,
            "measurements": [measurement],
        });
        if let Some(parent) = Path::new(&self.output).parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }
        fs::write(&self.output, serde_json::to_vec_pretty(&result)?)?;
        Ok(())
    }

    fn measure(
        &self,
        workload: &mut DomainWorkload,
        expected: &Value,
    ) -> Result<Value, Box<dyn Error>> {
        for _ in 0..self.warmup {
            let result = workload.execute()?;
            if result != *expected {
                return Err(IoError::other("domain benchmark warmup changed its result").into());
            }
            black_box(result);
        }
        let mut samples = Vec::with_capacity(self.iterations);
        let mut output_bytes = 0;
        for _ in 0..self.iterations {
            let started = Instant::now();
            let result = workload.execute()?;
            let elapsed = started.elapsed().as_nanos();
            if result != *expected {
                return Err(
                    IoError::other("domain benchmark result changed during measurement").into(),
                );
            }
            output_bytes = serde_json::to_vec(&result)?.len();
            black_box(result);
            samples.push(elapsed);
        }
        samples.sort_unstable();
        let elapsed = samples.iter().sum::<u128>();
        Ok(json!({
            "lane": self.lane.name(),
            "sizeUnit": self.lane.size_unit(),
            "payload": format!("{}-{}", self.lane.name(), self.size),
            "size": self.size,
            "payloadBytes": workload.payload_bytes,
            "warmupIterations": self.warmup,
            "measuredIterations": self.iterations,
            "repeatedCalls": 1,
            "boundary": "in-process domain operation",
            "cacheState": "fresh subscriptions per call; aggregate input prepared once",
            "p50Nanos": Self::percentile(&samples, 50),
            "p95Nanos": Self::percentile(&samples, 95),
            "p99Nanos": Self::percentile(&samples, 99),
            "throughputCallsPerSecond": if elapsed == 0 { Value::Null } else {
                json!(self.iterations as f64 / (elapsed as f64 / 1_000_000_000.0))
            },
            "outputBytes": output_bytes,
            "providerIncluded": false,
            "startupIncluded": false,
            "counters": Self::counters(self.lane, self.size, self.iterations),
        }))
    }

    fn counters(lane: Lane, size: usize, iterations: usize) -> Value {
        match lane {
            Lane::SubscriptionsRegister => json!({"nodes": size, "operations": iterations}),
            Lane::AggregateCount
            | Lane::AggregateSum
            | Lane::AggregateDistinctUnique
            | Lane::AggregateDistinctDuplicates
            | Lane::AggregateSortNested
            | Lane::SchemaPatternProperties => json!({"elements": size, "operations": iterations}),
            Lane::SchemaUniqueItems => json!({
                "elements": size,
                "validationStepBudget": SCHEMA_UNIQUE_VALIDATION_STEPS,
                "operations": iterations,
            }),
            Lane::PlanCacheHit => json!({
                "threads": size,
                "cacheOperationsPerIteration": PLAN_CACHE_OPERATIONS,
                "operations": iterations,
            }),
            Lane::PluginIndexValidate => json!({"packages": size, "operations": iterations}),
            Lane::DecisionTableInvoke => json!({"rules": size, "operations": iterations}),
            Lane::GraphqlSizeCheck => json!({"payloadBytes": size, "operations": iterations}),
        }
    }

    fn percentile(samples: &[u128], percentile: usize) -> u128 {
        samples[((samples.len() - 1) * percentile).div_ceil(100)]
    }

    fn command_output(program: &str, args: &[&str]) -> Option<String> {
        if env::var("FLEKTOR_PROFILE_STEADY_STATE").as_deref() == Ok("1") {
            return None;
        }
        let output = Command::new(program).args(args).output().ok()?;
        if !output.status.success() {
            return None;
        }
        let value = String::from_utf8(output.stdout).ok()?.trim().to_owned();
        (!value.is_empty()).then_some(value)
    }
}

fn main() -> Result<(), Box<dyn Error>> {
    #[cfg(feature = "alloc-profile")]
    let _allocation_profiler = AllocationProfiler::start()?;

    BenchmarkCommand::from_environment()?.run()
}

#[cfg(test)]
mod tests {
    use super::{DomainWorkload, Lane};
    use serde_json::json;

    #[test]
    fn aggregate_lanes_return_the_expected_count_and_sum() {
        // Arrange
        let mut count = DomainWorkload::new(Lane::AggregateCount, 10).expect("count workload");
        let mut sum = DomainWorkload::new(Lane::AggregateSum, 10).expect("sum workload");

        // Act
        let count_result = count.execute().expect("count aggregate");
        let sum_result = sum.execute().expect("sum aggregate");

        // Assert
        assert_eq!(count_result, json!(10));
        assert_eq!(sum_result, json!(45));
    }

    #[test]
    fn subscription_registration_preserves_order_and_active_count() {
        // Arrange
        let mut workload =
            DomainWorkload::new(Lane::SubscriptionsRegister, 4).expect("subscription workload");

        // Act
        let result = workload.execute().expect("subscription registration");

        // Assert
        assert_eq!(
            result,
            json!({"activeCount": 4, "ordered": true, "registeredCount": 4})
        );
    }

    #[test]
    fn every_domain_lane_returns_its_expected_result_at_the_smallest_size() {
        for lane in Lane::ALL {
            // Arrange
            let mut workload =
                DomainWorkload::new(lane, lane.sizes()[0]).expect("benchmark fixture");
            let expected = workload.expected.clone();

            // Act
            let actual = workload.execute().expect("benchmark lane executes");

            // Assert
            assert_eq!(actual, expected, "lane {}", lane.name());
        }
    }

    #[test]
    fn schema_unique_items_lane_validates_every_scheduled_size() {
        for size in Lane::SchemaUniqueItems.sizes() {
            let mut workload =
                DomainWorkload::new(Lane::SchemaUniqueItems, *size).expect("unique-items fixture");
            assert_eq!(
                workload.execute().expect("unique-items lane executes"),
                json!({"valid": true}),
                "unique-items size {size}"
            );
        }
    }
}
