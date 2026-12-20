use std::env;
use std::env::var;
use std::error::Error;
use std::fs;
use std::hint::black_box;
use std::io::{Error as IoError, ErrorKind};
use std::path::Path;
use std::process::Command;
use std::time::Instant;

use flektor_contracts::domain::runtime::{
    IdempotencyKey, ProfileIdentity, RequestFingerprint, RequestIdentity,
};
use serde_json::{Value, json};

const WORKLOAD_REVISION: &str = "domain-idempotency-v1";
const LANES: [&str; 4] = [
    "keyed_execution_id",
    "request_fingerprint",
    "request_fingerprint_with_definition_and_profile",
    "keyless_execution_id",
];
const SIZES: [usize; 3] = [256, 4_096, 65_536];

fn env_usize(name: &str, default: usize) -> usize {
    env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .filter(|value| *value > 0)
        .unwrap_or(default)
}

fn percentile(samples: &mut [u128], percentile: usize) -> u128 {
    samples.sort_unstable();
    let index = ((samples.len() - 1) * percentile).div_ceil(100);
    samples[index]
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

fn git_metadata() -> Value {
    json!({
        "commit": command_output("git", &["rev-parse", "HEAD"]),
        "dirty": command_output("git", &["status", "--porcelain"])
            .is_some_and(|status| !status.is_empty()),
    })
}

fn rustc_metadata() -> Value {
    command_output("rustc", &["--version"]).map_or(Value::Null, Value::String)
}

fn profile_name() -> &'static str {
    if env::var("FLEKTOR_BENCH_PROFILE").as_deref() == Ok("profiling") {
        return "profiling";
    }
    if cfg!(debug_assertions) {
        "debug"
    } else {
        "release"
    }
}

fn selected_lane(lane: &str) -> bool {
    env::var("FLEKTOR_BENCH_LANE")
        .map(|selected| selected == lane)
        .unwrap_or(true)
}

fn selected_size(size: usize) -> bool {
    env::var("FLEKTOR_BENCH_SIZE")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .is_none_or(|selected| selected == size)
}

fn input(payload_bytes: usize) -> Value {
    let item_bytes = payload_bytes.saturating_sub(64).max(1);
    json!({
        "account": "tenant-a",
        "items": [
            {"sku": "sku-1", "quantity": 1, "note": "x".repeat(item_bytes / 2)},
            {"sku": "sku-2", "quantity": 2, "note": "y".repeat(item_bytes / 2)},
        ],
    })
}

fn measure<F>(
    lane: &str,
    payload_name: &str,
    size: usize,
    payload_bytes: usize,
    warmup: usize,
    iterations: usize,
    mut operation: F,
) -> Value
where
    F: FnMut() -> String,
{
    for _ in 0..warmup {
        black_box(operation());
    }
    let mut samples = Vec::with_capacity(iterations);
    let mut output_bytes = 0usize;
    for _ in 0..iterations {
        let started = Instant::now();
        let output = operation();
        output_bytes = output.len();
        black_box(output);
        samples.push(started.elapsed().as_nanos());
    }
    let elapsed = samples.iter().copied().sum::<u128>();
    let p50 = percentile(&mut samples, 50);
    let p95 = percentile(&mut samples, 95);
    let p99 = percentile(&mut samples, 99);
    json!({
        "lane": lane,
        "payload": payload_name,
        "size": size,
        "payloadBytes": payload_bytes,
        "warmupIterations": warmup,
        "measuredIterations": iterations,
        "repeatedCalls": 1,
        "boundary": "microbenchmark",
        "cacheState": "pure operation; no persistence, network, process, or engine startup",
        "p50Nanos": p50,
        "p95Nanos": p95,
        "p99Nanos": p99,
        "throughputCallsPerSecond": if elapsed == 0 {
            Value::Null
        } else {
            json!(iterations as f64 / (elapsed as f64 / 1_000_000_000.0))
        },
        "outputBytes": output_bytes,
        "providerIncluded": false,
        "startupIncluded": false,
        "counters": {"operations": iterations, "inputBytes": payload_bytes},
    })
}

#[expect(
    clippy::expect_used,
    reason = "This benchmark uses fixed local workload inputs; failure indicates a defect in its benchmark fixture."
)]
fn main() -> Result<(), Box<dyn Error>> {
    let output = env::args()
        .skip_while(|arg| arg != "--output")
        .nth(1)
        .unwrap_or_else(|| "target/profiling/idempotency-results.json".into());
    let warmup = env_usize("FLEKTOR_BENCH_WARMUP", 200);
    let iterations = env_usize("FLEKTOR_BENCH_ITERATIONS", 2_500);
    let key = IdempotencyKey::new("order-1").expect("benchmark key");
    let payloads = [("small", 256usize), ("medium", 4_096), ("large", 65_536)];
    let requested_lane = env::var("FLEKTOR_BENCH_LANE").ok();
    let requested_size = env::var("FLEKTOR_BENCH_SIZE")
        .ok()
        .and_then(|value| value.parse::<usize>().ok());
    if let Some(lane) = requested_lane.as_deref()
        && !LANES.contains(&lane)
    {
        return Err(IoError::new(
            ErrorKind::InvalidInput,
            format!("unsupported idempotency benchmark lane: {lane}"),
        )
        .into());
    }
    if let Some(size) = requested_size
        && !SIZES.contains(&size)
    {
        return Err(IoError::new(
            ErrorKind::InvalidInput,
            format!("unsupported idempotency benchmark size: {size}"),
        )
        .into());
    }
    let mut measurements = Vec::new();

    for (payload_name, requested_bytes) in payloads {
        if !selected_size(requested_bytes) {
            continue;
        }
        let input = input(requested_bytes);
        let payload_bytes = serde_json::to_vec(&input).expect("input serializes").len();
        let target = "orders@1.0.0";
        let scope = "tenant-a";
        let identity = RequestIdentity::new(target, scope, &input);
        let enriched = RequestIdentity::new(target, scope, &input)
            .with_definition_hash("sha256:definition")
            .with_profile(Some(ProfileIdentity {
                fingerprint: "sha256:profile",
                version: 3,
            }));

        let keyed_expected = IdempotencyKey::derive_execution_id(target, scope, &key);
        let first = RequestFingerprint::for_identity(&identity);
        let reordered = json!({
            "items": input["items"].clone(),
            "account": input["account"].clone(),
        });
        assert_eq!(
            first,
            RequestFingerprint::of(target, scope, &reordered),
            "canonicalization must ignore object key order"
        );

        if selected_lane("keyed_execution_id") {
            measurements.push(measure(
                "keyed_execution_id",
                payload_name,
                requested_bytes,
                payload_bytes,
                warmup,
                iterations,
                || IdempotencyKey::derive_execution_id(target, scope, &key),
            ));
        }
        if selected_lane("request_fingerprint") {
            measurements.push(measure(
                "request_fingerprint",
                payload_name,
                requested_bytes,
                payload_bytes,
                warmup,
                iterations,
                || RequestFingerprint::for_identity(&identity).to_string(),
            ));
        }
        if selected_lane("request_fingerprint_with_definition_and_profile") {
            measurements.push(measure(
                "request_fingerprint_with_definition_and_profile",
                payload_name,
                requested_bytes,
                payload_bytes,
                warmup,
                iterations,
                || RequestFingerprint::for_identity(&enriched).to_string(),
            ));
        }
        if selected_lane("keyless_execution_id") {
            measurements.push(measure(
                "keyless_execution_id",
                payload_name,
                requested_bytes,
                payload_bytes,
                warmup,
                iterations,
                || {
                    IdempotencyKey::derive_keyless_execution_id(
                        target,
                        scope,
                        &input,
                        Some(32),
                        None,
                    )
                },
            ));
        }
        assert_eq!(
            keyed_expected,
            IdempotencyKey::derive_execution_id(target, scope, &key)
        );
    }
    assert!(
        !measurements.is_empty(),
        "selected benchmark workload is empty"
    );

    let result = json!({
        "schemaVersion": 3,
        "benchmark": "domain-idempotency",
        "workloadRevision": WORKLOAD_REVISION,
        "iterations": iterations,
        "warmupIterations": warmup,
        "repeatedCalls": 1,
        "profile": profile_name(),
        "featureSet": env::var("FLEKTOR_BENCH_FEATURES").unwrap_or_else(|_| "default".into()),
        "rustc": rustc_metadata(),
        "targetTriple": command_output("rustc", &["-vV"])
            .and_then(|value| value.lines().find_map(|line| line.strip_prefix("host: ")).map(str::to_owned)),
        "git": git_metadata(),
        "platform": {"os": env::consts::OS, "arch": env::consts::ARCH},
        "boundary": "microbenchmark",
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
    use crate::{input, percentile};

    #[test]
    fn percentile_is_deterministic_at_boundaries() {
        let mut samples = [10, 20, 30, 40];
        assert_eq!(percentile(&mut samples, 0), 10);
        assert_eq!(percentile(&mut samples, 50), 30);
        assert_eq!(percentile(&mut samples, 100), 40);
    }

    #[test]
    fn generated_inputs_have_monotonic_payload_sizes() {
        assert!(
            serde_json::to_vec(&input(4_096)).unwrap().len()
                > serde_json::to_vec(&input(256)).unwrap().len()
        );
        assert!(
            serde_json::to_vec(&input(65_536)).unwrap().len()
                > serde_json::to_vec(&input(4_096)).unwrap().len()
        );
    }
}
