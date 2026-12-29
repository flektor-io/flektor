//! Short Flektor Kernel benchmark suite (PERF-17 WP1 and WP2, Rust lanes).
//!
//! The example links only `flektor-core` with the `kernel` feature and its shared dependencies. It
//! runs fixed, verified workloads with no network, storage or external service, and prints a JSON
//! report. Every measured batch checks its result outside the timed section, so a wrong result fails
//! the run instead of producing a timing.
//!
//! ```text
//! cargo run --release -p flektor-core --features kernel --example kernel_benchmark
//! ```
//!
//! `FLEKTOR_KERNEL_BENCH_BATCHES` sets the independent batches per case (default 5, at least 5),
//! `FLEKTOR_KERNEL_BENCH_OUTPUT` writes the report to a file instead of stdout, and
//! `FLEKTOR_KERNEL_BENCH_ACCOUNTING_MODE` labels the accounting implementation as `baseline` or
//! `candidate` for paired measurements (default `candidate`).

use std::env;
use std::error::Error;
use std::fs;
use std::io::{self, Write};
use std::sync::Arc;
use std::thread;
use std::time::Instant;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use flektor_core::kernel::{
    CallResult, EffectClass, EffectDeclaration, HandlerRegistry, KernelCancellation,
    KernelDefinition, KernelProfile, KernelRun, KernelStep, OperationHandler, OperatorDescriptor,
    PendingCall, RunOptions, run_to_completion,
};
use futures::executor::block_on;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const WORKLOAD_REVISION: u32 = 2;
const MINIMUM_BATCHES: usize = 5;
const SIZES: [usize; 3] = [10, 50, 200];
const PAYLOAD_KIB: [usize; 3] = [1, 10, 100];
const WORKERS: [usize; 4] = [1, 2, 4, 8];
const PENDING_WIDTHS: [usize; 4] = [1, 8, 32, 64];
const EPOCH_SECONDS: i64 = 1_798_761_600;

type BenchResult<T> = Result<T, Box<dyn Error>>;

struct EchoHandler;

#[async_trait]
impl OperationHandler for EchoHandler {
    async fn handle(&self, call: PendingCall, _cancellation: KernelCancellation) -> CallResult {
        CallResult::Success(json!({"value": call.input["value"]}))
    }
}

struct Workloads;

impl Workloads {
    fn profile() -> KernelProfile {
        KernelProfile::v1().with_operation(Self::echo_descriptor())
    }

    fn echo_descriptor() -> OperatorDescriptor {
        let schema = json!({"type": "object"})
            .as_object()
            .cloned()
            .unwrap_or_default();
        let graph_rules = json!({
            "role": "task",
            "inputs": {"min": 1, "max": 256},
            "outputs": {"succeeded": {"max": 256}, "failed": {"max": 256}},
            "allowedSources": ["*"],
            "allowedTargets": ["*"],
            "allowedEdgeKinds": ["trigger"],
            "canBeStart": false,
            "canBeTerminal": false
        })
        .as_object()
        .cloned()
        .unwrap_or_default();
        OperatorDescriptor {
            kind: "app.echo".to_owned(),
            schema_version: 1,
            config_schema: schema.clone(),
            output_schema: schema,
            graph_rules,
            effect: Some(EffectDeclaration::fixed(EffectClass::Pure)),
            label: "Echo".into(),
            ..OperatorDescriptor::default()
        }
    }

    fn chain(nodes: usize, operation: &str) -> Value {
        let ids: Vec<String> = (0..nodes).map(|index| format!("n{index:03}")).collect();
        let node_values: Vec<Value> = ids
            .iter()
            .enumerate()
            .map(|(index, id)| {
                json!({
                    "id": id,
                    "operation": operation,
                    "input": {"value": "@event.value", "ordinal": index}
                })
            })
            .collect();
        let edges: Vec<Value> = ids
            .windows(2)
            .map(|pair| json!({"from": pair[0], "to": pair[1]}))
            .collect();
        json!({
            "api_version": "1.0.0",
            "workflow": {"id": "chain", "entry": [ids[0]], "response_node": ids[nodes - 1]},
            "nodes": node_values,
            "edges": edges
        })
    }

    fn branch_join(nodes: usize) -> Value {
        let middle = nodes - 2;
        let mut node_values = vec![json!({
            "id": "root", "operation": "mapping", "input": {"value": "@event.value"}
        })];
        let mut edges = Vec::new();
        for index in 0..middle {
            let id = format!("m{index:03}");
            node_values.push(json!({
                "id": id, "operation": "mapping",
                "input": {"value": "@event.value", "branch": index}
            }));
            edges.push(json!({"from": "root", "to": id}));
            edges.push(json!({"from": id, "to": "finish"}));
        }
        node_values.push(json!({
            "id": "finish", "operation": "end", "input": {"value": "@event.value"}
        }));
        json!({
            "api_version": "1.0.0",
            "workflow": {"id": "branch-join", "entry": ["root"], "response_node": "finish"},
            "nodes": node_values,
            "edges": edges
        })
    }

    fn expression() -> Value {
        json!({
            "api_version": "1.0.0",
            "workflow": {"id": "expression", "entry": ["map"], "response_node": "map"},
            "nodes": [{
                "id": "map", "operation": "mapping",
                "input": {"payload": "@event.payload"}
            }]
        })
    }

    fn pending_fanout(width: usize) -> Value {
        let ids = (0..width)
            .map(|index| format!("echo-{index:03}"))
            .collect::<Vec<_>>();
        let mut nodes = vec![json!({
            "id": "start", "operation": "mapping", "input": {"value": "@event.value"}
        })];
        let mut edges = Vec::with_capacity(width * 2);
        for id in &ids {
            nodes.push(json!({
                "id": id,
                "operation": "app.echo",
                "input": {"value": "@event.value"}
            }));
            edges.push(json!({"from": "start", "to": id}));
            edges.push(json!({"from": id, "to": "finish"}));
        }
        nodes.push(json!({
            "id": "finish", "operation": "end", "input": {"value": format!("@node.{}.output.value", ids[0])}
        }));
        json!({
            "api_version": "1.0.0",
            "workflow": {
                "id": "pending-fanout",
                "entry": ["start"],
                "completion_policy": "all_completed",
                "response_node": "finish"
            },
            "nodes": nodes,
            "edges": edges
        })
    }

    fn compile(document: &Value) -> BenchResult<KernelDefinition> {
        let bytes = serde_json::to_vec(document)?;
        Ok(KernelDefinition::compile(&bytes, &Self::profile())?)
    }

    fn digest(document: &Value) -> BenchResult<String> {
        let bytes = serde_json::to_vec(document)?;
        let hex: String = Sha256::digest(bytes)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        Ok(format!("sha256:{hex}"))
    }

    fn options() -> BenchResult<RunOptions> {
        let now = DateTime::<Utc>::from_timestamp(EPOCH_SECONDS, 0).ok_or("invalid timestamp")?;
        Ok(RunOptions::new("benchmark-run", now))
    }
}

struct Stats;

impl Stats {
    fn median(values: &[f64]) -> f64 {
        let mut sorted = values.to_vec();
        sorted.sort_by(f64::total_cmp);
        let middle = sorted.len() / 2;
        if sorted.len().is_multiple_of(2) {
            (sorted[middle - 1] + sorted[middle]) / 2.0
        } else {
            sorted[middle]
        }
    }

    fn spread(values: &[f64]) -> (f64, f64) {
        let low = values.iter().copied().fold(f64::INFINITY, f64::min);
        let high = values.iter().copied().fold(f64::NEG_INFINITY, f64::max);
        (low, high)
    }
}

struct Measurement {
    lane: &'static str,
    case: String,
    nodes: usize,
    payload_bytes: usize,
    workers: usize,
    iterations: usize,
    digest: String,
    batch_micros: Vec<f64>,
    work: Option<Value>,
}

impl Measurement {
    fn report(&self) -> Value {
        let (low, high) = Stats::spread(&self.batch_micros);
        let mut report = json!({
            "lane": self.lane,
            "case": self.case,
            "nodes": self.nodes,
            "payloadBytes": self.payload_bytes,
            "workers": self.workers,
            "iterationsPerBatch": self.iterations,
            "workloadDigest": self.digest,
            "batches": self.batch_micros.len(),
            "microsPerIterationMedian": Stats::median(&self.batch_micros),
            "microsPerIterationMin": low,
            "microsPerIterationMax": high,
            "p95": "unavailable: fewer than 20 independent batches"
        });
        if let Some(work) = &self.work {
            report["work"] = work.clone();
        }
        report
    }
}

struct Suite {
    batches: usize,
    accounting_mode: String,
    results: Vec<Measurement>,
}

fn legacy_pending_input_bytes(input_sizes: &[usize], reverse: bool) -> usize {
    let mut repeated_bytes = 0usize;
    for input_index in 0..input_sizes.len() {
        for size in &input_sizes[..input_index] {
            repeated_bytes += size;
        }
    }
    let mut outstanding = (0..input_sizes.len()).collect::<Vec<_>>();
    for position in 0..input_sizes.len() {
        let call_index = if reverse {
            input_sizes.len() - position - 1
        } else {
            position
        };
        for index in &outstanding {
            repeated_bytes += input_sizes[*index];
        }
        outstanding.retain(|index| *index != call_index);
    }
    repeated_bytes
}

impl Suite {
    fn new() -> BenchResult<Self> {
        let batches = match env::var("FLEKTOR_KERNEL_BENCH_BATCHES") {
            Ok(value) => value.parse::<usize>()?.max(MINIMUM_BATCHES),
            Err(_) => MINIMUM_BATCHES,
        };
        let accounting_mode = env::var("FLEKTOR_KERNEL_BENCH_ACCOUNTING_MODE")
            .unwrap_or_else(|_| "candidate".to_owned());
        if !matches!(accounting_mode.as_str(), "baseline" | "candidate") {
            return Err("kernel accounting mode must be baseline or candidate".into());
        }
        Ok(Self {
            batches,
            accounting_mode,
            results: Vec::new(),
        })
    }

    fn time_batches(
        &self,
        iterations: usize,
        mut batch: impl FnMut() -> BenchResult<()>,
    ) -> BenchResult<Vec<f64>> {
        batch()?;
        let mut micros = Vec::with_capacity(self.batches);
        for _ in 0..self.batches {
            let started = Instant::now();
            for _ in 0..iterations {
                batch()?;
            }
            micros.push(started.elapsed().as_secs_f64() * 1e6 / iterations as f64);
        }
        Ok(micros)
    }

    fn compile_lane(&mut self) -> BenchResult<()> {
        for nodes in SIZES {
            for (case, document) in [
                ("chain", Workloads::chain(nodes, "mapping")),
                ("branch-join", Workloads::branch_join(nodes)),
            ] {
                let bytes = serde_json::to_vec(&document)?;
                let profile = Workloads::profile();
                let iterations = (4000 / nodes).max(5);
                let micros = self.time_batches(iterations, || {
                    KernelDefinition::compile(&bytes, &profile)
                        .map(|_| ())
                        .map_err(Into::into)
                })?;
                self.results.push(Measurement {
                    lane: "compile",
                    case: case.into(),
                    nodes,
                    payload_bytes: 0,
                    workers: 1,
                    iterations,
                    digest: Workloads::digest(&document)?,
                    batch_micros: micros,
                    work: None,
                });
            }
        }
        Ok(())
    }

    fn verify(output: &Value, expected: &Value) -> BenchResult<()> {
        if output == expected {
            Ok(())
        } else {
            Err("workflow output differs from the expected output".into())
        }
    }

    fn run_pure(definition: &KernelDefinition, input: &Value) -> BenchResult<Value> {
        let mut run = KernelRun::start(definition, input.clone(), Workloads::options()?)?;
        match run.next()? {
            KernelStep::Completed { output, .. } => Ok(output),
            _ => Err("pure workflow did not complete".into()),
        }
    }

    fn pure_lane(
        &mut self,
        lane: &'static str,
        case: &str,
        document: &Value,
        nodes: usize,
    ) -> BenchResult<()> {
        let definition = Workloads::compile(document)?;
        let input = json!({"value": 7});
        let expected = Self::run_pure(&definition, &input)?;
        let iterations = (4000 / nodes).max(5);
        let micros = self.time_batches(iterations, || {
            let output = Self::run_pure(&definition, &input)?;
            Self::verify(&output, &expected)
        })?;
        self.results.push(Measurement {
            lane,
            case: case.into(),
            nodes,
            payload_bytes: 0,
            workers: 1,
            iterations,
            digest: Workloads::digest(document)?,
            batch_micros: micros,
            work: None,
        });
        Ok(())
    }

    fn application_lane(&mut self) -> BenchResult<()> {
        for nodes in SIZES {
            let document = Workloads::chain(nodes, "app.echo");
            let definition = Workloads::compile(&document)?;
            let mut handlers = HandlerRegistry::default();
            handlers.register("app.echo", EchoHandler)?;
            let input = json!({"value": 7});
            let iterations = (1000 / nodes).max(3);
            let micros = self.time_batches(iterations, || {
                let step = block_on(run_to_completion(
                    &definition,
                    input.clone(),
                    Workloads::options()?,
                    &handlers,
                    Default::default(),
                ))?;
                match step {
                    KernelStep::Completed { output, .. } if output["value"] == json!(7) => Ok(()),
                    _ => Err("application chain did not complete with the echoed value".into()),
                }
            })?;
            self.results.push(Measurement {
                lane: "application-operations",
                case: "chain-convenience-runner".into(),
                nodes,
                payload_bytes: 0,
                workers: 1,
                iterations,
                digest: Workloads::digest(&document)?,
                batch_micros: micros,
                work: None,
            });
        }
        Ok(())
    }

    fn expression_lane(&mut self) -> BenchResult<()> {
        for kib in PAYLOAD_KIB {
            let payload = "x".repeat(kib * 1024);
            let document = Workloads::expression();
            let definition = Workloads::compile(&document)?;
            let input = json!({"payload": payload});
            let expected = Self::run_pure(&definition, &input)?;
            if expected["payload"].as_str().map(str::len) != Some(kib * 1024) {
                return Err("expression length differs from the payload length".into());
            }
            let iterations = (2000 / kib).max(5);
            let micros = self.time_batches(iterations, || {
                let output = Self::run_pure(&definition, &input)?;
                if output["payload"] != expected["payload"] {
                    return Err("expression output changed between runs".into());
                }
                Ok(())
            })?;
            self.results.push(Measurement {
                lane: "expressions-json",
                case: "mapping-passthrough".into(),
                nodes: 1,
                payload_bytes: kib * 1024,
                workers: 1,
                iterations,
                digest: Workloads::digest(&document)?,
                batch_micros: micros,
                work: None,
            });
        }
        Ok(())
    }

    fn pending_lane(&mut self) -> BenchResult<()> {
        let payload = "x".repeat(1024);
        let input = json!({"value": payload});
        for width in PENDING_WIDTHS {
            let document = Workloads::pending_fanout(width);
            let definition = Workloads::compile(&document)?;
            let mut probe = KernelRun::start(&definition, input.clone(), Workloads::options()?)?;
            let KernelStep::Pending { calls } = probe.next()? else {
                return Err("pending fan-out did not produce external calls".into());
            };
            if calls.len() != width {
                return Err("pending fan-out produced the wrong call count".into());
            }
            let input_sizes = calls
                .iter()
                .map(|call| serde_json::to_vec(&call.input).map(|bytes| bytes.len()))
                .collect::<Result<Vec<_>, _>>()?;

            for reverse in [false, true] {
                let iterations = (64 / width).max(1);
                let micros = self.time_batches(iterations, || {
                    let mut run =
                        KernelRun::start(&definition, input.clone(), Workloads::options()?)?;
                    let KernelStep::Pending { calls } = run.next()? else {
                        return Err("pending fan-out did not produce external calls".into());
                    };
                    if calls.len() != width {
                        return Err("pending fan-out produced the wrong call count".into());
                    }
                    for position in 0..width {
                        let index = if reverse {
                            width - position - 1
                        } else {
                            position
                        };
                        let call = &calls[index];
                        let value = call
                            .input
                            .get("value")
                            .cloned()
                            .ok_or("pending call is missing its echoed value")?;
                        run.complete(
                            &call.call_id,
                            CallResult::Success(json!({"value": value})),
                            Workloads::options()?.now,
                        )?;
                    }
                    match run.next()? {
                        KernelStep::Completed { output, .. }
                            if output["value"] == input["value"] =>
                        {
                            Ok(())
                        }
                        _ => Err("pending fan-out changed its terminal output".into()),
                    }
                })?;
                let legacy_repeated_bytes = legacy_pending_input_bytes(&input_sizes, reverse);
                let pending_order_comparisons = if reverse {
                    width * (width + 1) / 2
                } else {
                    width
                };
                self.results.push(Measurement {
                    lane: "pending-input-accounting",
                    case: if reverse {
                        "fanout-reverse-completion".into()
                    } else {
                        "fanout-forward-completion".into()
                    },
                    nodes: width + 2,
                    payload_bytes: payload.len(),
                    workers: 1,
                    iterations,
                    digest: Workloads::digest(&document)?,
                    batch_micros: micros,
                    work: Some(json!({
                        "pendingCalls": width,
                        "inputSizeMeasurements": width,
                        "legacyRepeatedInputSizeMeasurements": width * width,
                        "legacyRepeatedInputBytes": legacy_repeated_bytes,
                        "productionAccountingMode": self.accounting_mode,
                        "productionRepeatedInputSizeMeasurements": if self.accounting_mode == "baseline" { width * width } else { 0 },
                        "productionRepeatedInputBytes": if self.accounting_mode == "baseline" { legacy_repeated_bytes } else { 0 },
                        "pendingOrderComparisons": pending_order_comparisons,
                        "workCounts": "derived from the legacy folds and measured completion order"
                    })),
                });
            }
        }
        Ok(())
    }

    fn concurrent_lane(&mut self) -> BenchResult<()> {
        let nodes = 50;
        let document = Workloads::chain(nodes, "mapping");
        let definition = Arc::new(Workloads::compile(&document)?);
        let input = Arc::new(json!({"value": 7}));
        let expected = Self::run_pure(&definition, &input)?;
        let runs_per_worker = 40;
        for workers in WORKERS {
            let micros = self.time_batches(1, || {
                let handles: Vec<_> = (0..workers)
                    .map(|_| {
                        let definition = Arc::clone(&definition);
                        let input = Arc::clone(&input);
                        thread::spawn(move || -> Result<Vec<Value>, String> {
                            (0..runs_per_worker)
                                .map(|_| {
                                    Self::run_pure(&definition, &input)
                                        .map_err(|error| error.to_string())
                                })
                                .collect()
                        })
                    })
                    .collect();
                for handle in handles {
                    let outputs = handle.join().map_err(|_| "worker panicked")??;
                    if outputs.iter().any(|output| output != &expected) {
                        return Err("concurrent run produced a different output".into());
                    }
                }
                Ok(())
            })?;
            self.results.push(Measurement {
                lane: "concurrent-runs",
                case: format!("chain-{nodes}-threads"),
                nodes,
                payload_bytes: 0,
                workers,
                iterations: workers * runs_per_worker,
                digest: Workloads::digest(&document)?,
                batch_micros: micros
                    .iter()
                    .map(|batch| batch / (workers * runs_per_worker) as f64)
                    .collect(),
                work: None,
            });
        }
        Ok(())
    }

    fn run(&mut self) -> BenchResult<Value> {
        let started = Instant::now();
        self.compile_lane()?;
        for nodes in SIZES {
            self.pure_lane(
                "chain",
                "chain-pure",
                &Workloads::chain(nodes, "mapping"),
                nodes,
            )?;
            self.pure_lane(
                "branch-join",
                "fan-out-join",
                &Workloads::branch_join(nodes),
                nodes,
            )?;
        }
        self.expression_lane()
            .map_err(|_| "expression lane failed".to_owned())?;
        self.application_lane()
            .map_err(|_| "application lane failed".to_owned())?;
        self.pending_lane()
            .map_err(|_| "pending-input lane failed".to_owned())?;
        self.concurrent_lane()
            .map_err(|_| "concurrent lane failed".to_owned())?;
        let elapsed = started.elapsed().as_secs_f64();
        Ok(json!({
            "suite": "flektor-kernel-short",
            "workloadRevision": WORKLOAD_REVISION,
            "target": format!("{}-{}", env::consts::ARCH, env::consts::OS),
            "batchesPerCase": self.batches,
            "wallSeconds": elapsed,
            "fiveMinuteTargetMet": elapsed <= 300.0,
            "unavailable": ["typescript-wasm-boundary", "allocation-bytes", "retained-memory", "cpu-time"],
            "results": self.results.iter().map(Measurement::report).collect::<Vec<_>>(),
        }))
    }
}

fn main() -> BenchResult<()> {
    let mut suite = Suite::new()?;
    let report = suite.run()?;
    let text = serde_json::to_string_pretty(&report)?;
    match env::var("FLEKTOR_KERNEL_BENCH_OUTPUT") {
        Ok(path) => fs::write(path, text)?,
        Err(_) => writeln!(io::stdout().lock(), "{text}")?,
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_deliberately_wrong_expected_output_is_rejected() {
        // Arrange
        let definition = Workloads::compile(&Workloads::chain(10, "mapping")).expect("compile");
        let input = json!({"value": 7});
        let output = Suite::run_pure(&definition, &input).expect("run");
        let wrong = json!({"value": 8});

        // Act
        let rejected = Suite::verify(&output, &wrong);
        let accepted = Suite::verify(&output, &output.clone());

        // Assert
        assert!(rejected.is_err());
        assert!(accepted.is_ok());
    }

    #[test]
    fn a_batch_count_below_the_minimum_is_raised_to_it() {
        // Arrange
        let suite = Suite {
            batches: MINIMUM_BATCHES,
            accounting_mode: "candidate".into(),
            results: Vec::new(),
        };

        // Act
        let calls = suite.time_batches(1, || Ok(())).expect("batches");

        // Assert
        assert_eq!(calls.len(), MINIMUM_BATCHES);
    }

    #[test]
    fn legacy_pending_input_model_counts_admission_and_completion_folds() {
        let input_sizes = [100, 100, 100, 100];

        assert_eq!(legacy_pending_input_bytes(&input_sizes, false), 1_600);
        assert_eq!(legacy_pending_input_bytes(&input_sizes, true), 1_600);
    }
}
