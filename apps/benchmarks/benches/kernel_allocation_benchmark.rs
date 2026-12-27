//! PERF-17 WP3: allocation counts and bytes of one Flektor Kernel run, by workflow size.
//!
//! Runs the pure chain and the branch-and-join workflows of the kernel short suite through
//! `KernelRun` under the benchmark-only counting allocator, one run at a time, and reports blocks,
//! bytes and the peak live bytes per run. The counts are process-wide, so the lane is sequential and
//! the compile step happens outside the counted window.

use std::env;
use std::error::Error;
use std::fs;

use chrono::{DateTime, Utc};
use flektor_core::kernel::{KernelDefinition, KernelProfile, KernelRun, KernelStep, RunOptions};
use serde_json::{Value, json};

#[allow(unsafe_code)]
mod allocation_count;

use allocation_count::AllocationCounts;

const WORKLOAD_REVISION: u32 = 1;
const SIZES: [usize; 3] = [10, 50, 200];
const RUNS: usize = 20;
const EPOCH_SECONDS: i64 = 1_798_761_600;

type BenchResult<T> = Result<T, Box<dyn Error>>;

struct Workloads;

impl Workloads {
    fn chain(nodes: usize) -> Value {
        let ids: Vec<String> = (0..nodes).map(|index| format!("n{index:03}")).collect();
        let node_values: Vec<Value> = ids
            .iter()
            .enumerate()
            .map(|(index, id)| {
                json!({
                    "id": id, "operation": "mapping",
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
        let mut node_values = vec![json!({
            "id": "root", "operation": "mapping", "input": {"value": "@event.value"}
        })];
        let mut edges = Vec::new();
        for index in 0..nodes - 2 {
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
}

struct Lane;

impl Lane {
    fn run_once(definition: &KernelDefinition, input: &Value) -> BenchResult<Value> {
        let now = DateTime::<Utc>::from_timestamp(EPOCH_SECONDS, 0).ok_or("invalid timestamp")?;
        let mut run =
            KernelRun::start(definition, input.clone(), RunOptions::new("alloc-run", now))?;
        match run.next()? {
            KernelStep::Completed { output, .. } => Ok(output),
            _ => Err("workflow did not complete".into()),
        }
    }

    fn measure(case: &str, nodes: usize, document: &Value) -> BenchResult<Value> {
        let definition =
            KernelDefinition::compile(&serde_json::to_vec(document)?, &KernelProfile::v1())?;
        let input = json!({"value": 7});
        let expected = Self::run_once(&definition, &input)?;
        AllocationCounts::reset_peak();
        let start = AllocationCounts::now();
        for _ in 0..RUNS {
            let output = Self::run_once(&definition, &input)?;
            if output != expected {
                return Err("kernel output changed between runs".into());
            }
        }
        let used = AllocationCounts::now().since(start);
        Ok(json!({
            "case": case,
            "nodes": nodes,
            "runs": RUNS,
            "blocksPerRun": used.blocks as f64 / RUNS as f64,
            "bytesPerRun": used.bytes as f64 / RUNS as f64,
            "peakLiveBytes": AllocationCounts::peak_live_bytes(),
        }))
    }
}

fn main() -> BenchResult<()> {
    let mut results = Vec::new();
    for nodes in SIZES {
        results.push(Lane::measure("chain", nodes, &Workloads::chain(nodes))?);
        results.push(Lane::measure(
            "branch-join",
            nodes,
            &Workloads::branch_join(nodes),
        )?);
    }
    let report = json!({
        "benchmark": "kernel_allocation",
        "workloadRevision": WORKLOAD_REVISION,
        "allocator": "benchmark-only counting allocator over the system allocator",
        "results": results,
    });
    let text = serde_json::to_string_pretty(&report)?;
    match env::var("FLEKTOR_KERNEL_BENCH_OUTPUT") {
        Ok(path) => fs::write(path, text)?,
        Err(_) => println!("{text}"),
    }
    Ok(())
}
