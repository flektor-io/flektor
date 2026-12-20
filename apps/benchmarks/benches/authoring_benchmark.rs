use std::env::{self, var};
use std::error::Error;
use std::fs;
use std::hint::black_box;
use std::io::{Error as IoError, ErrorKind};
use std::path::Path;
use std::process::Command;
use std::time::Instant;

#[cfg(feature = "alloc-profile")]
mod allocation_profile;
#[cfg(feature = "alloc-profile")]
use allocation_profile::AllocationProfiler;

use serde_json::{Value, json};

use flektor_contracts::domain::{
    node::Precondition,
    utils::JsonMap,
    workflow::{DocumentHash, Edge, Endpoint, WorkflowDocument},
};
use flektor_contracts::telemetry::Metrics;
use flektor_core::application::operators::BuiltinOperators;
use flektor_core::application::plan::{Options, Planner, WorkflowCompiler};
use flektor_core::application::semantic::{
    AUTHORING_API_VERSION, AuthoringConverter, AuthoringNode, AuthoringWorkflow, OperationCatalog,
    SemanticCompiler, WorkflowMetadata,
};
use flektor_core::application::validate::WorkflowDocumentIntoValidatedExt;
use flektor_sdk::Workflow;

const GRAPH_SIZES: [usize; 3] = [1_024, 2_048, 4_096];
const PRECONDITION_SIZES: [usize; 3] = [512, 2_048, 8_192];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Lane {
    CanonicalDigest,
    FanInValidate,
    FanInCompile,
    FanInCompileHot,
    AllEntryReadiness,
    ChainValidate,
    FanOutValidate,
    PreconditionValidateSparse,
    PreconditionValidateDense,
    SemanticValidate,
}

impl Lane {
    const ALL: [Self; 10] = [
        Self::CanonicalDigest,
        Self::FanInValidate,
        Self::FanInCompile,
        Self::FanInCompileHot,
        Self::AllEntryReadiness,
        Self::ChainValidate,
        Self::FanOutValidate,
        Self::PreconditionValidateSparse,
        Self::PreconditionValidateDense,
        Self::SemanticValidate,
    ];

    fn from_name(value: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|lane| lane.name() == value)
    }

    const fn name(self) -> &'static str {
        match self {
            Self::CanonicalDigest => "canonical_digest",
            Self::FanInValidate => "fan_in_validate",
            Self::FanInCompile => "fan_in_compile",
            Self::FanInCompileHot => "fan_in_compile_hot",
            Self::AllEntryReadiness => "all_entry_readiness",
            Self::ChainValidate => "chain_validate",
            Self::FanOutValidate => "fan_out_validate",
            Self::PreconditionValidateSparse => "precondition_validate_sparse",
            Self::PreconditionValidateDense => "precondition_validate_dense",
            Self::SemanticValidate => "semantic_validate",
        }
    }

    const fn sizes(self) -> &'static [usize] {
        match self {
            Self::PreconditionValidateSparse | Self::PreconditionValidateDense => {
                &PRECONDITION_SIZES
            }
            _ => &GRAPH_SIZES,
        }
    }

    const fn has_preconditions(self) -> bool {
        matches!(
            self,
            Self::PreconditionValidateSparse | Self::PreconditionValidateDense
        )
    }

    const fn workload_revision(self) -> &'static str {
        if self.has_preconditions() {
            "precondition-validation-v1"
        } else if matches!(self, Self::SemanticValidate) {
            "offline-semantic-validation-v1"
        } else {
            "core-graph-v2"
        }
    }
}

fn env_usize(name: &str, default: usize) -> usize {
    env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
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

impl Lane {
    fn graph_workflow(self, size: usize) -> AuthoringWorkflow {
        let lane = self;
        let fan_in = matches!(
            lane,
            Lane::FanInValidate | Lane::FanInCompile | Lane::FanInCompileHot
        );
        let node_count = if fan_in { size + 1 } else { size };
        let entry = match lane {
            Lane::FanInValidate
            | Lane::FanInCompile
            | Lane::FanInCompileHot
            | Lane::AllEntryReadiness => (0..size).map(|index| format!("node-{index}")).collect(),
            _ => vec!["node-0".into()],
        };
        let edges = match lane {
            Lane::FanInValidate | Lane::FanInCompile | Lane::FanInCompileHot => (0..size)
                .map(|index| Edge {
                    from: Endpoint::reference(format!("node-{index}")),
                    to: Endpoint::reference(format!("node-{size}")),
                    on: None,
                    when: None,
                    error: None,
                })
                .collect(),
            Lane::ChainValidate
            | Lane::CanonicalDigest
            | Lane::SemanticValidate
            | Lane::PreconditionValidateSparse
            | Lane::PreconditionValidateDense => (1..size)
                .map(|index| Edge {
                    from: Endpoint::reference(format!("node-{}", index - 1)),
                    to: Endpoint::reference(format!("node-{index}")),
                    on: None,
                    when: None,
                    error: None,
                })
                .collect(),
            Lane::FanOutValidate => (1..size)
                .map(|index| Edge {
                    from: Endpoint::reference("node-0"),
                    to: Endpoint::reference(format!("node-{index}")),
                    on: None,
                    when: None,
                    error: None,
                })
                .collect(),
            Lane::AllEntryReadiness => Vec::new(),
        };
        AuthoringWorkflow {
            api_version: AUTHORING_API_VERSION.into(),
            workflow: WorkflowMetadata {
                id: format!("authoring-{}-{size}", lane.name()),
                entry,
                ..Default::default()
            },
            nodes: (0..node_count)
                .map(|index| AuthoringNode {
                    id: format!("node-{index}"),
                    operation: "core.mapping".into(),
                    input: json!({"value": index}),
                    ..Default::default()
                })
                .collect(),
            edges,
            ..Default::default()
        }
    }

    fn precondition_document(self, size: usize) -> Result<WorkflowDocument, Box<dyn Error>> {
        let lane = self;
        let source = lane.graph_workflow(size);
        let mut document = AuthoringConverter::convert(&source).map_err(|_diagnostics| {
            IoError::other(format!(
                "authoring conversion failed: {diagnostics:?}",
                diagnostics = "<redacted>"
            ))
        })?;
        let preconditions_per_node = if lane == Lane::PreconditionValidateDense {
            8
        } else {
            1
        };
        for index in 1..size {
            let expression = json!({
                "$eq": [format!("@node.node-{}.output.value", index - 1), index - 1]
            });
            let condition = expression.as_object().cloned().ok_or_else(|| {
                IoError::other("benchmark precondition fixture must be an expression object")
            })?;
            let preconditions = (0..preconditions_per_node)
                .map(|_| Precondition {
                    condition: condition.clone(),
                    negate: false,
                    id: None,
                })
                .collect();
            let node = document.nodes.get_mut(index).ok_or_else(|| {
                IoError::other("benchmark precondition node index is out of range")
            })?;
            node.preconditions = preconditions;
        }
        Ok(document)
    }
}

#[derive(Clone, Copy)]
struct MeasurementShape<'a> {
    lane: &'a str,
    payload: &'a str,
    size: usize,
    payload_bytes: usize,
    node_count: usize,
    edge_count: usize,
    warmup: usize,
    iterations: usize,
}

struct Measurement;

impl Measurement {
    fn run<F>(shape: MeasurementShape<'_>, mut operation: F) -> Result<Value, Box<dyn Error>>
    where
        F: FnMut() -> String,
    {
        Self::with_setup(shape, || (), |_| Ok(operation()))
    }

    fn with_setup<P, Prepare, F>(
        shape: MeasurementShape<'_>,
        mut prepare: Prepare,
        mut operation: F,
    ) -> Result<Value, Box<dyn Error>>
    where
        Prepare: FnMut() -> P,
        F: FnMut(P) -> Result<String, Box<dyn Error>>,
    {
        let MeasurementShape {
            lane,
            payload,
            size,
            payload_bytes,
            node_count,
            edge_count,
            warmup,
            iterations,
        } = shape;
        for _ in 0..warmup {
            black_box(operation(prepare())?);
        }
        let mut samples = Vec::with_capacity(iterations);
        let mut output_bytes = 0usize;
        for _ in 0..iterations {
            let prepared = prepare();
            let started = Instant::now();
            let output = operation(prepared)?;
            output_bytes = output.len();
            black_box(output);
            samples.push(started.elapsed().as_nanos());
        }
        let elapsed = samples.iter().copied().sum::<u128>();
        Ok(json!({
            "lane": lane,
            "payload": payload,
            "size": size,
            "payloadBytes": payload_bytes,
            "warmupIterations": warmup,
            "measuredIterations": iterations,
            "repeatedCalls": 1,
            "boundary": "in-process core graph algorithm",
            "cacheState": if lane == "fan_in_compile" {
                "compiler direct call; uncached; input prepared outside timing"
            } else if lane == "fan_in_compile_hot" {
                "global compiler cache prewarmed; lookup included"
            } else if lane == "all_entry_readiness" {
                "precompiled graph; fresh planner state per sample"
            } else {
                "no external cache"
            },
            "p50Nanos": Self::percentile(&mut samples, 50),
            "p95Nanos": Self::percentile(&mut samples, 95),
            "p99Nanos": Self::percentile(&mut samples, 99),
            "throughputCallsPerSecond": if elapsed == 0 {
                Value::Null
            } else {
                json!(iterations as f64 / (elapsed as f64 / 1_000_000_000.0))
            },
            "outputBytes": output_bytes,
            "providerIncluded": false,
            "startupIncluded": false,
            "counters": {"nodes": node_count, "edges": edge_count, "operations": iterations},
        }))
    }

    fn percentile(samples: &mut [u128], percentile: usize) -> u128 {
        samples.sort_unstable();
        samples[((samples.len() - 1) * percentile).div_ceil(100)]
    }
}

#[cfg(feature = "alloc-profile")]
fn run_semantic_allocation_profile(
    workflow: &Workflow,
    warmup: usize,
    iterations: usize,
) -> Result<Option<String>, Box<dyn Error>> {
    if env::var("FLEKTOR_BENCH_ALLOC_LANE").as_deref() != Ok("semantic_validate") {
        return Ok(None);
    }
    for _ in 0..warmup {
        let report = workflow.validate_semantic();
        assert!(report.valid(), "semantic workload is invalid");
        black_box(report.diagnostics.len());
    }
    let output = env::var("FLEKTOR_DHAT_OUTPUT")?;
    let _profiler = AllocationProfiler::start()?;
    for _ in 0..iterations {
        let report = workflow.validate_semantic();
        assert!(report.valid(), "semantic workload is invalid");
        black_box(report.diagnostics.len());
    }
    Ok(Some(output))
}

#[cfg(not(feature = "alloc-profile"))]
fn run_semantic_allocation_profile(
    _workflow: &Workflow,
    _warmup: usize,
    _iterations: usize,
) -> Result<Option<String>, Box<dyn Error>> {
    Ok(None)
}

#[expect(
    clippy::expect_used,
    reason = "The workload builder and compiler consume fixed authoring graphs validated before measurement."
)]
fn main() -> Result<(), Box<dyn Error>> {
    let output = env::args()
        .skip_while(|arg| arg != "--output")
        .nth(1)
        .unwrap_or_else(|| "target/profiling/authoring-results.json".into());
    let warmup = env_usize("FLEKTOR_BENCH_WARMUP", 1);
    let iterations = env_usize("FLEKTOR_BENCH_ITERATIONS", 5).min(100);
    if iterations == 0 {
        return Err(IoError::new(ErrorKind::InvalidInput, "iterations must be positive").into());
    }
    let registry = BuiltinOperators::with_builtins().expect("built-in registry");
    let catalog = OperationCatalog::from_registry(&registry, |_| None);
    let mut measurements = Vec::new();
    let requested_lane = env::var("FLEKTOR_BENCH_LANE")
        .ok()
        .map(|name| {
            Lane::from_name(&name).ok_or_else(|| {
                IoError::new(
                    ErrorKind::InvalidInput,
                    format!("unsupported authoring benchmark lane: {name}"),
                )
            })
        })
        .transpose()?;
    let requested_size = env::var("FLEKTOR_BENCH_SIZE")
        .ok()
        .and_then(|value| value.parse::<usize>().ok());
    if let (Some(lane), Some(size)) = (requested_lane, requested_size)
        && !lane.sizes().contains(&size)
    {
        return Err(IoError::new(
            ErrorKind::InvalidInput,
            format!("unsupported size {size} for {}", lane.name()),
        )
        .into());
    }

    let mut digests = Vec::new();
    for lane in Lane::ALL {
        if requested_lane.is_some_and(|selected| selected != lane) {
            continue;
        }
        for &size in lane.sizes() {
            if requested_size.is_some_and(|selected| selected != size) {
                continue;
            }
            let lane_name = lane.name();
            if lane.has_preconditions() {
                let document = lane.precondition_document(size)?;
                let validated = document
                    .clone()
                    .into_validated(&registry)
                    .map_err(|_report| {
                        IoError::other(format!(
                            "precondition workload is invalid: {report}",
                            report = "<redacted>"
                        ))
                    })?;
                let expected_digest = validated.definition_hash().to_owned();
                let preconditions_per_node = if lane == Lane::PreconditionValidateDense {
                    8
                } else {
                    1
                };
                let precondition_count = size.saturating_sub(1) * preconditions_per_node;
                digests.push(json!({
                    "lane": lane_name,
                    "size": size,
                    "digest": expected_digest,
                    "preconditions": precondition_count
                }));
                Metrics::reset_campaign_metrics();
                let payload = format!("{lane_name}_{size}");
                let shape = MeasurementShape {
                    lane: lane_name,
                    payload: &payload,
                    size,
                    payload_bytes: DocumentHash::canonical_definition_bytes(&document)?.len(),
                    node_count: document.nodes.len(),
                    edge_count: document.edges.len(),
                    warmup,
                    iterations: if size == 8_192 {
                        iterations.min(1)
                    } else {
                        iterations
                    },
                };
                let mut measurement = Measurement::with_setup(
                    shape,
                    || document.clone(),
                    |document| {
                        let validated = document.into_validated(&registry).map_err(|_report| {
                            IoError::other(format!(
                                "precondition workload became invalid: {report}",
                                report = "<redacted>"
                            ))
                        })?;
                        assert_eq!(validated.definition_hash(), expected_digest);
                        Ok(expected_digest.clone())
                    },
                )?;
                let metric_snapshot = Metrics::campaign_metrics();
                let validation_calls = shape.warmup + shape.iterations;
                if validation_calls == 0
                    || !metric_snapshot
                        .readiness_index_builds
                        .is_multiple_of(validation_calls as u64)
                {
                    return Err(IoError::other(
                        "readiness-index counter did not produce an integral per-validation count",
                    )
                    .into());
                }
                measurement["counters"]["preconditions"] = json!(precondition_count);
                measurement["counters"]["readinessIndexBuilds"] =
                    json!(metric_snapshot.readiness_index_builds);
                measurement["counters"]["readinessIndexBuildsPerValidation"] =
                    json!(metric_snapshot.readiness_index_builds / validation_calls as u64);
                measurements.push(measurement);
                continue;
            }
            let document = lane.graph_workflow(size);
            let payload_bytes = document.canonical_bytes().len();
            let diagnostics = document.validate(Default::default());
            assert!(
                diagnostics.is_empty(),
                "workload is invalid: {diagnostics:?}"
            );
            let expected_digest = document.digest();
            digests.push(json!({"lane": lane_name, "size": size, "digest": expected_digest}));
            let node_count = document.nodes.len();
            let edge_count = document.edges.len();
            let operation_iterations = if lane == Lane::FanInCompile {
                iterations.min(3)
            } else {
                iterations
            };
            let payload = format!("{lane_name}_{size}");
            let shape = MeasurementShape {
                lane: lane_name,
                payload: &payload,
                size,
                payload_bytes,
                node_count,
                edge_count,
                warmup,
                iterations: operation_iterations,
            };

            match lane {
                Lane::CanonicalDigest => {
                    measurements.push(Measurement::run(shape, || {
                        let digest = document.digest();
                        assert_eq!(digest, expected_digest);
                        digest
                    })?);
                }
                Lane::FanInValidate | Lane::ChainValidate | Lane::FanOutValidate => {
                    measurements.push(Measurement::run(shape, || {
                        let diagnostics = document.validate(Default::default());
                        assert!(
                            diagnostics.is_empty(),
                            "workload is invalid: {diagnostics:?}"
                        );
                        expected_digest.clone()
                    })?);
                }
                Lane::SemanticValidate => {
                    let workflow = Workflow::parse(&document.canonical_bytes())
                        .map_err(|_| IoError::other("semantic benchmark document is invalid"))?;
                    if !workflow.validate_semantic().valid() {
                        return Err(IoError::other(
                            "semantic benchmark document failed validation",
                        )
                        .into());
                    }
                    let mut measurement = Measurement::run(shape, || {
                        let report = workflow.validate_semantic();
                        assert!(report.valid(), "semantic workload is invalid");
                        black_box(report.diagnostics.len());
                        expected_digest.clone()
                    })?;
                    if let Some(profile_path) =
                        run_semantic_allocation_profile(&workflow, warmup, operation_iterations)?
                    {
                        measurement["allocationProfileTool"] = json!("dhat");
                        measurement["allocationProfileFile"] = json!(profile_path);
                    }
                    measurements.push(measurement);
                }
                Lane::FanInCompile => {
                    measurements.push(Measurement::with_setup(
                        shape,
                        || document.clone(),
                        |document| {
                            let compiled = SemanticCompiler::compile(document, &catalog)
                                .expect("benchmark workflow compiles");
                            assert_eq!(compiled.digest, expected_digest);
                            Ok(compiled.digest)
                        },
                    )?);
                }
                Lane::FanInCompileHot => {
                    #[expect(
                        clippy::expect_used,
                        reason = "synthetic benchmark fixtures are validated before conversion"
                    )]
                    let validated = AuthoringConverter::convert(&document)
                        .expect("synthetic benchmark fixture converts")
                        .into_validated(&registry)
                        .expect("fan-in workload validates");
                    let cached = WorkflowCompiler::global()
                        .get_or_compile(&validated)
                        .expect("fan-in workload compiles");
                    let compiled_hash = cached.key.definition_hash.clone();
                    measurements.push(Measurement::run(shape, || {
                        let cached = WorkflowCompiler::global()
                            .get_or_compile(&validated)
                            .expect("fan-in workload remains cached");
                        assert_eq!(cached.key.definition_hash, compiled_hash);
                        compiled_hash.clone()
                    })?);
                }
                Lane::AllEntryReadiness => {
                    #[expect(
                        clippy::expect_used,
                        reason = "synthetic benchmark fixtures are validated before conversion"
                    )]
                    let validated = AuthoringConverter::convert(&document)
                        .expect("synthetic benchmark fixture converts")
                        .into_validated(&registry)
                        .expect("all-entry workload validates");
                    let compiled = WorkflowCompiler::global()
                        .get_or_compile(&validated)
                        .expect("all-entry workload compiles");
                    let expected_order: Vec<_> = document.workflow.entry.clone();
                    let mut planner = Planner::new_with_compiled(
                        compiled.clone(),
                        JsonMap::new(),
                        JsonMap::new(),
                        Options::default(),
                    )
                    .expect("all-entry workload plans");
                    let actual_order: Vec<_> = planner
                        .initial_scheduled()
                        .iter()
                        .map(|scheduled| scheduled.spec.id.clone())
                        .collect();
                    assert_eq!(actual_order, expected_order);
                    measurements.push(Measurement::with_setup(
                        shape,
                        || compiled.clone(),
                        |compiled| {
                            let mut planner = Planner::new_with_compiled(
                                compiled,
                                JsonMap::new(),
                                JsonMap::new(),
                                Options::default(),
                            )
                            .expect("all-entry workload plans");
                            let scheduled = planner.initial_scheduled();
                            let order: Vec<_> = scheduled
                                .iter()
                                .map(|scheduled| scheduled.spec.id.clone())
                                .collect();
                            assert_eq!(order, expected_order);
                            Ok(expected_digest.clone())
                        },
                    )?);
                }
                Lane::PreconditionValidateSparse | Lane::PreconditionValidateDense => {
                    unreachable!("precondition lanes are handled before the authoring graph lanes")
                }
            }
        }
    }
    assert!(
        !measurements.is_empty(),
        "selected benchmark workload is empty"
    );

    let result = json!({
        "schemaVersion": 3,
        "benchmark": "authoring-compilation",
        "workloadRevision": requested_lane
            .map(Lane::workload_revision)
            .unwrap_or("core-graph-v2"),
        "digest": digests,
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
        "boundary": "in-process authoring and compilation",
        "providerIncluded": false,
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
    use super::{Endpoint, Lane, Measurement};
    #[cfg(feature = "campaign-metrics")]
    use flektor_contracts::telemetry::Metrics;
    use flektor_core::application::operators::BuiltinOperators;
    use flektor_core::application::validate::WorkflowDocumentIntoValidatedExt;

    #[test]
    fn fan_in_fixture_contains_one_edge_per_source_to_the_same_sink() {
        // Arrange
        let size = 3;

        // Act
        let fixture = Lane::FanInValidate.graph_workflow(size);
        let hot_compile = Lane::FanInCompileHot.graph_workflow(size);

        // Assert
        assert_eq!(fixture.nodes.len(), size + 1);
        assert_eq!(fixture.edges.len(), size);
        assert_eq!(hot_compile.edges.len(), size);
        assert!(fixture.edges.iter().all(|edge| {
            matches!(&edge.to, Endpoint::Reference(reference) if reference.node == format!("node-{size}"))
        }));
    }

    #[test]
    fn all_entry_fixture_preserves_canonical_entry_order() {
        // Arrange
        let size = 4;

        // Act
        let fixture = Lane::AllEntryReadiness.graph_workflow(size);
        let entries = fixture.workflow.entry;

        // Assert
        assert_eq!(
            entries,
            (0..size)
                .map(|index| format!("node-{index}"))
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn topology_control_fixtures_have_the_requested_edge_count() {
        // Arrange
        let size = 4;

        // Act
        let chain = Lane::ChainValidate.graph_workflow(size);
        let fan_out = Lane::FanOutValidate.graph_workflow(size);

        // Assert
        assert_eq!(chain.edges.len(), size - 1);
        assert_eq!(fan_out.edges.len(), size - 1);
    }

    #[test]
    fn canonical_digest_fixture_scales_nodes_and_keeps_a_chain() {
        // Arrange
        let size = 4;

        // Act
        let fixture = Lane::CanonicalDigest.graph_workflow(size);
        let digest = fixture.digest();
        let same_fixture = Lane::CanonicalDigest.graph_workflow(size);

        // Assert
        assert_eq!(fixture.nodes.len(), size);
        assert_eq!(fixture.edges.len(), size - 1);
        assert_eq!(digest, same_fixture.digest());
    }

    #[test]
    fn percentile_is_deterministic_at_boundaries() {
        // Arrange
        let mut samples = [10, 20, 30, 40];

        // Act
        let first = Measurement::percentile(&mut samples, 0);
        let median = Measurement::percentile(&mut samples, 50);
        let last = Measurement::percentile(&mut samples, 100);

        // Assert
        assert_eq!(first, 10);
        assert_eq!(median, 30);
        assert_eq!(last, 40);
    }

    #[test]
    fn sparse_and_dense_precondition_workloads_validate() {
        // Arrange
        let registry = BuiltinOperators::with_builtins().expect("built-in registry");
        let sparse = Lane::PreconditionValidateSparse
            .precondition_document(4)
            .expect("sparse precondition fixture");
        let dense = Lane::PreconditionValidateDense
            .precondition_document(4)
            .expect("dense precondition fixture");

        // Act
        let sparse_result = sparse.clone().into_validated(&registry);
        let dense_result = dense.clone().into_validated(&registry);

        // Assert
        assert!(sparse_result.is_ok());
        assert!(dense_result.is_ok());
        assert_eq!(sparse.nodes[1].preconditions.len(), 1);
        assert_eq!(dense.nodes[1].preconditions.len(), 8);
    }

    #[cfg(feature = "campaign-metrics")]
    #[test]
    fn validation_counts_readiness_index_builds_with_campaign_metrics() {
        // Arrange
        let registry = BuiltinOperators::with_builtins().expect("built-in registry");
        let document = Lane::PreconditionValidateSparse
            .precondition_document(4)
            .expect("precondition fixture");
        Metrics::reset_campaign_metrics();

        // Act
        let result = document.into_validated(&registry);
        let builds = Metrics::campaign_metrics().readiness_index_builds;

        // Assert
        assert!(result.is_ok());
        assert!(builds > 0);
    }
}
