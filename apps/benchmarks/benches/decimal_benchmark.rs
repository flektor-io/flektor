use std::env;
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

use flektor_core::expressions::{Env, Expr};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

fn env_usize(name: &str, default: usize) -> usize {
    env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn command_output(program: &str, args: &[&str]) -> Option<String> {
    let output = Command::new(program).args(args).output().ok()?;
    if !output.status.success() {
        return None;
    }
    let value = String::from_utf8(output.stdout).ok()?.trim().to_owned();
    (!value.is_empty()).then_some(value)
}

fn percentile(samples: &[u128], percentile: usize) -> u128 {
    samples[(samples.len() - 1) * percentile / 100]
}

fn measure<F>(
    name: &str,
    warmup: usize,
    iterations: usize,
    mut operation: F,
) -> Result<Value, Box<dyn Error>>
where
    F: FnMut() -> Result<Value, Box<dyn Error>>,
{
    for _ in 0..warmup {
        black_box(operation()?);
    }
    let mut samples = Vec::with_capacity(iterations);
    for _ in 0..iterations {
        let started = Instant::now();
        black_box(operation()?);
        samples.push(started.elapsed().as_nanos());
    }
    samples.sort_unstable();
    Ok(json!({
        "lane": name,
        "warmupIterations": warmup,
        "measuredIterations": iterations,
        "p50Ns": percentile(&samples, 50),
        "p95Ns": percentile(&samples, 95),
    }))
}

fn evaluate(expression: &Expr, environment: &Env<'_>) -> Result<Value, Box<dyn Error>> {
    Ok(expression.evaluate(environment)?)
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

    let fast_input = json!({
        "$decimal": {
            "formula": "a + b",
            "vars": {"a": 123, "b": 456},
        }
    });
    let wide_input = json!({
        "$decimal": {
            "formula": "a * b / 1e38",
            "vars": {
                "a": 18_000_000_000_000_000_000_u64,
                "b": 18_000_000_000_000_000_000_u64,
            },
            "precision": 38,
        }
    });
    let math_input = json!({
        "$math": {
            "formula": "a + b",
            "vars": {"a": 123, "b": 456},
        }
    });
    let environment = Env::empty();
    let fast_expression = Expr::compile(&fast_input)?;
    let wide_expression = Expr::compile(&wide_input)?;
    let math_expression = Expr::compile(&math_input)?;

    let fast_result = fast_expression.evaluate(&environment)?;
    let math_result = math_expression.evaluate(&environment)?;
    let wide_result = wide_expression.evaluate(&environment)?;
    if fast_result != json!(579)
        || math_result.as_f64() != Some(579.0)
        || wide_result != json!(3.24)
    {
        return Err(IoError::other(
            "benchmark fixture produced unexpected results for the fast, math, or wide expression",
        )
        .into());
    }

    #[cfg(feature = "alloc-profile")]
    if let Ok(lane) = env::var("FLEKTOR_BENCH_ALLOC_LANE") {
        let expression = match lane.as_str() {
            "evaluate_fast_decimal" => &fast_expression,
            "evaluate_wide_decimal" => &wide_expression,
            _ => {
                return Err(IoError::new(
                    ErrorKind::InvalidInput,
                    "FLEKTOR_BENCH_ALLOC_LANE must select a decimal evaluation lane",
                )
                .into());
            }
        };
        for _ in 0..warmup {
            black_box(expression.evaluate(&environment)?);
        }
        {
            let _profiler = AllocationProfiler::start()?;
            for _ in 0..iterations {
                black_box(expression.evaluate(&environment)?);
            }
        }
        return Ok(());
    }

    let compile_input = fast_input.clone();
    let lanes = vec![
        measure(
            "compile_fast_formula",
            warmup / 10,
            iterations.min(100),
            || {
                Expr::compile(black_box(&compile_input))?;
                Ok(Value::Null)
            },
        )?,
        measure("evaluate_fast_decimal", warmup, iterations, || {
            evaluate(&fast_expression, &environment)
        })?,
        measure("evaluate_wide_decimal", warmup, iterations, || {
            evaluate(&wide_expression, &environment)
        })?,
        measure("evaluate_existing_math", warmup, iterations, || {
            evaluate(&math_expression, &environment)
        })?,
    ];

    let workload = serde_json::to_vec(&json!([fast_input, wide_input, math_input]))?;
    let digest = format!("sha256:{}", hex::encode(Sha256::digest(workload)));
    let target_triple = command_output("rustc", &["-vV"]).and_then(|value| {
        value
            .lines()
            .find_map(|line| line.strip_prefix("host: "))
            .map(str::to_owned)
    });
    let dirty =
        command_output("git", &["status", "--porcelain"]).is_some_and(|status| !status.is_empty());
    let result = json!({
        "schemaVersion": 1,
        "benchmark": "math00-decimal",
        "workloadRevision": "decimal-formula-v1",
        "workloadDigest": digest,
        "commit": command_output("git", &["rev-parse", "HEAD"]),
        "dirty": dirty,
        "toolchain": command_output("rustc", &["--version"]),
        "targetTriple": target_triple,
        "profile": if cfg!(debug_assertions) { "debug" } else { "release" },
        "features": env::var("FLEKTOR_BENCH_FEATURES").unwrap_or_else(|_| "decimal".into()),
        "platform": {"os": env::consts::OS, "arch": env::consts::ARCH},
        "lanes": lanes,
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
