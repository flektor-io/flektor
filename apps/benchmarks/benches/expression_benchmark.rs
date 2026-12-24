use std::env;
use std::error::Error;
use std::fs;
use std::hint::black_box;
use std::io::{Error as IoError, ErrorKind};
use std::path::Path;
use std::time::Instant;

#[cfg(feature = "alloc-profile")]
mod allocation_profile;
#[cfg(feature = "alloc-profile")]
use allocation_profile::AllocationProfiler;

use flektor_core::expressions::{Env, Expr, OperatorEvaluator};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

struct Lane {
    name: &'static str,
    evaluation: Evaluation,
    expected: Value,
    workload_digest: String,
}

enum Evaluation {
    Planned(Expr),
    Direct {
        operator: &'static str,
        arguments: Value,
    },
}

fn env_usize(name: &str, default: usize) -> usize {
    env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn percentile(samples: &[u128], percentile: usize) -> u128 {
    samples[(samples.len() - 1) * percentile / 100]
}

fn workload_digest(expression: &Value, event: &Value) -> Result<String, Box<dyn Error>> {
    let bytes = serde_json::to_vec(&json!({"event": event, "expression": expression}))?;
    Ok(format!("sha256:{}", hex::encode(Sha256::digest(bytes))))
}

fn lane(
    name: &'static str,
    source: &Value,
    event: &Value,
    expected: Value,
) -> Result<Lane, Box<dyn Error>> {
    Ok(Lane {
        workload_digest: workload_digest(source, event)?,
        evaluation: Evaluation::Planned(Expr::compile(source)?),
        name,
        expected,
    })
}

fn operator_lane(
    name: &'static str,
    operator: &'static str,
    arguments: &Value,
    event: &Value,
    expected: Value,
) -> Result<Lane, Box<dyn Error>> {
    let source = json!({(operator): arguments});
    Ok(Lane {
        workload_digest: workload_digest(&source, event)?,
        evaluation: Evaluation::Direct {
            operator,
            arguments: source[operator].clone(),
        },
        name,
        expected,
    })
}

fn lanes(event: &Value) -> Result<Vec<Lane>, Box<dyn Error>> {
    Ok(vec![
        lane(
            "scalar",
            &json!({"$gt": ["@event.total", 20]}),
            event,
            json!(true),
        )?,
        lane(
            "text",
            &json!({"$concat": ["@event.prefix", "@event.label"]}),
            event,
            json!("order:paid"),
        )?,
        lane(
            "text_transform",
            &json!({"$split": {"value": "@event.label", "separator": "i"}}),
            event,
            json!(["pa", "d"]),
        )?,
        lane(
            "numeric",
            &json!({"$div": {"left": "@event.total", "right": 2, "precision": 2}}),
            event,
            json!(21),
        )?,
        lane(
            "regex",
            &json!({"$regexTest": {"pattern": "^Flektor", "value": "@event.text"}}),
            event,
            json!(true),
        )?,
        lane(
            "encoding",
            &json!({"$base64Encode": {"value": "@event.label"}}),
            event,
            json!("cGFpZA=="),
        )?,
        lane(
            "hash",
            &json!({"$sha512": ["@event.label"]}),
            event,
            json!(
                "87f79399a4a23f93de15d469e9228bb90777c3c341a8f84a5fb6550817dfb0c1eb47b0f8748bbd675c1f7d951921a046e64798a0fd2d55a2b32a0b02ef0d223c"
            ),
        )?,
        lane(
            "collection_predicate",
            &json!({"$some": {"from": "@event.items", "where": {"$eq": ["@item.score", "128"]}}}),
            event,
            json!(true),
        )?,
        lane(
            "object",
            &json!({"$get": {"from": "@event", "path": "label"}}),
            event,
            json!("paid"),
        )?,
        lane(
            "collection",
            &json!({"$sort": {"from": "@event.items", "by": "score"}}),
            event,
            Value::Array(
                (0..256)
                    .map(|score| {
                        json!({
                            "score": format!("{score:03}"),
                            "label": format!("item-{score:03}")
                        })
                    })
                    .collect(),
            ),
        )?,
        lane(
            "sort_by",
            &json!({"$sortBy": {"from": "@event.items", "by": [{"path": "score", "order": "asc"}]}}),
            event,
            Value::Array(
                (0..256)
                    .map(|score| {
                        json!({
                            "score": format!("{score:03}"),
                            "label": format!("item-{score:03}")
                        })
                    })
                    .collect(),
            ),
        )?,
        lane(
            "mixed",
            &json!({
                "$concat": [
                    "sum=",
                    {"$toString": [{"$sum": {"from": "@event.numbers"}}]},
                    ";count=",
                    {"$toString": [{"$count": {"from": "@event.items"}}]}
                ]
            }),
            event,
            json!("sum=2016;count=256"),
        )?,
        lane(
            "folded",
            &json!({"$eq": [{"$concat": ["Flek", "tor"]}, "Flektor"]}),
            event,
            json!(true),
        )?,
        lane(
            "budget_overhead",
            &json!({"$eq": ["@event.total", 42]}),
            event,
            json!(true),
        )?,
        lane(
            "set",
            &json!({"$union": [[1, 2, 2], [2, 3]]}),
            event,
            json!([1, 2, 3]),
        )?,
        lane(
            "projected_aggregate",
            &json!({"$sumBy": {"from": "@event.numbers", "select": "@item"}}),
            event,
            json!(2016),
        )?,
        lane(
            "statistics",
            &json!({"$median": {"from": "@event.numbers"}}),
            event,
            json!(31.5),
        )?,
        lane(
            "template",
            &json!({"$template": {"template": "order {{label}}", "values": {"label": "@event.label"}}}),
            event,
            json!("order paid"),
        )?,
        lane(
            "text_extended",
            &json!({"$normalize": {"value": "é", "form": "NFC"}}),
            event,
            json!("é"),
        )?,
        lane(
            "numeric_extended",
            &json!({"$sqrt": [2]}),
            event,
            json!("1.414213562373095049"),
        )?,
        lane(
            "object_extended",
            &json!({"$omit": {"from": {"a": 1, "b": 2}, "keys": ["b"]}}),
            event,
            json!({"a": 1}),
        )?,
        lane(
            "reduce",
            &json!({"$reduce": {"from": "@event.numbers", "initial": 0, "with": {"$add": ["@accumulator", "@item"]}}}),
            event,
            json!(2016),
        )?,
        lane(
            "table_format",
            &json!({"$csvParse": ["name,amount\r\nAda,1"]}),
            event,
            json!([{"name": "Ada", "amount": "1"}]),
        )?,
        operator_lane(
            "time_parse",
            "$timeparse",
            &json!({"value": "2025-01-02T03:04:05Z"}),
            event,
            json!("2025-01-02T03:04:05Z"),
        )?,
        operator_lane(
            "time_compare",
            "$timecompare",
            &json!({"left": "2025-01-01T00:00:00Z", "right": "2025-01-02T03:04:05Z"}),
            event,
            json!(-1),
        )?,
        operator_lane(
            "time_format",
            "$timeformat",
            &json!({
                "value": "2025-01-02T03:04:05Z",
                "format": "RFC3339",
                "zone": "America/New_York"
            }),
            event,
            json!("2025-01-01T22:04:05-05:00"),
        )?,
        operator_lane(
            "time_add",
            "$timeadd",
            &json!({
                "value": "2025-01-02T03:04:05Z",
                "duration": "PT90S",
                "zone": "America/New_York"
            }),
            event,
            json!("2025-01-02T03:05:35Z"),
        )?,
        operator_lane(
            "time_zone",
            "$tozone",
            &json!({
                "value": "2025-01-02T03:04:05Z",
                "zone": "America/New_York"
            }),
            event,
            json!("2025-01-01T22:04:05-05:00"),
        )?,
    ])
}

fn evaluate(lane: &Lane, environment: &Env<'_>) -> Result<Value, Box<dyn Error>> {
    match &lane.evaluation {
        Evaluation::Planned(expression) => Ok(expression.evaluate(environment)?),
        Evaluation::Direct {
            operator,
            arguments,
        } => Ok(OperatorEvaluator::evaluate_operator(
            operator,
            arguments,
            environment,
        )?),
    }
}

#[cfg(feature = "alloc-profile")]
fn run_allocation_lane(
    lanes: &[Lane],
    environment: &Env<'_>,
    warmup: usize,
    iterations: usize,
) -> Result<bool, Box<dyn Error>> {
    let Ok(name) = env::var("FLEKTOR_BENCH_ALLOC_LANE") else {
        return Ok(false);
    };
    let lane = lanes
        .iter()
        .find(|lane| lane.name == name)
        .ok_or_else(|| IoError::new(ErrorKind::InvalidInput, "unknown allocation lane"))?;
    for _ in 0..warmup {
        black_box(evaluate(lane, environment)?);
    }
    let _profiler = AllocationProfiler::start()?;
    for _ in 0..iterations {
        black_box(evaluate(lane, environment)?);
    }
    Ok(true)
}

#[cfg(not(feature = "alloc-profile"))]
fn run_allocation_lane(
    _lanes: &[Lane],
    _environment: &Env<'_>,
    _warmup: usize,
    _iterations: usize,
) -> Result<bool, Box<dyn Error>> {
    Ok(false)
}

fn main() -> Result<(), Box<dyn Error>> {
    let output = env::args()
        .skip_while(|argument| argument != "--output")
        .nth(1)
        .ok_or_else(|| IoError::new(ErrorKind::InvalidInput, "--output is required"))?;
    let warmup = env_usize("FLEKTOR_BENCH_WARMUP", 100);
    let iterations = env_usize("FLEKTOR_BENCH_ITERATIONS", 1_000);
    if iterations == 0 {
        return Err(IoError::new(ErrorKind::InvalidInput, "iterations must be positive").into());
    }

    let items: Vec<Value> = (0..256)
        .rev()
        .map(|score| {
            json!({
                "score": format!("{score:03}"),
                "label": format!("item-{score:03}")
            })
        })
        .collect();
    let numbers: Vec<usize> = (0..64).collect();
    let event = json!({
        "total": 42,
        "prefix": "order:",
        "label": "paid",
        "text": "Flektor paid",
        "items": items,
        "numbers": numbers,
        "timestamp": "2025-01-02T03:04:05Z",
        "zone": "America/New_York"
    });
    let environment = Env {
        event: &event,
        ..Env::empty()
    };
    let lanes = lanes(&event)?;

    for lane in &lanes {
        let actual = evaluate(lane, &environment)?;
        if actual != lane.expected {
            return Err(IoError::other(format!(
                "{} benchmark fixture changed its result",
                lane.name
            ))
            .into());
        }
    }
    if run_allocation_lane(&lanes, &environment, warmup, iterations)? {
        return Ok(());
    }

    let mut results = Vec::with_capacity(lanes.len());
    for lane in &lanes {
        for _ in 0..warmup {
            black_box(evaluate(lane, &environment)?);
        }
        let mut samples = Vec::with_capacity(iterations);
        for _ in 0..iterations {
            let started = Instant::now();
            black_box(evaluate(lane, &environment)?);
            samples.push(started.elapsed().as_nanos());
        }
        samples.sort_unstable();
        results.push(json!({
            "lane": lane.name,
            "workloadDigest": lane.workload_digest,
            "p50Ns": percentile(&samples, 50),
            "p95Ns": percentile(&samples, 95),
            "warmupIterations": warmup,
            "measuredIterations": iterations,
        }));
    }

    let report = json!({
        "benchmark": "expression-evaluator",
        "features": if cfg!(feature = "decimal") { "decimal" } else { "default" },
        "lanes": results,
    });
    let output = Path::new(&output);
    if let Some(parent) = output.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(output, serde_json::to_vec_pretty(&report)?)?;
    Ok(())
}
