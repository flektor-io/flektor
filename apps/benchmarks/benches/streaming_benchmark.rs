use std::env::{
    args,
    consts::{ARCH, OS},
    var,
};
use std::error::Error;
use std::fs;
use std::hint::black_box;
use std::path::Path;
use std::process::Command;
use std::time::Instant;

use flektor_host::plugin_host::flektor_plugin_v1::{CapabilityInvocation, CapabilityResult};
use flektor_plugin_sdk::{CAPABILITY_REQUEST_SCHEMA_DIGEST, CAPABILITY_RESPONSE_SCHEMA_DIGEST};
use prost::Message;
use serde_json::{Value, json};
use sysinfo::{Pid, ProcessRefreshKind, ProcessesToUpdate, System, get_current_pid};
use url::Url;

const WARMUP: usize = 100;
const MEASURED: usize = 1_000;
const REPEATED_CALLS: usize = 30;
const SMALL: &[u8] = br#"{"method":"GET","url":"https://example.test/orders"}"#;
const REPRESENTATIVE: &[u8] = br#"{"method":"POST","url":"https://example.test/orders","headers":{"content-type":"application/json","x-tenant":"bench"},"body":{"items":[1,2,3,4,5,6,7,8]}}"#;

type Lane = fn(&[u8]) -> Vec<u8>;

#[expect(
    clippy::expect_used,
    reason = "This benchmark uses fixed local workload inputs; failure indicates a defect in its benchmark fixture."
)]
fn provider(request: &[u8]) -> Vec<u8> {
    let parsed: Value = serde_json::from_slice(request).expect("benchmark request is JSON");
    serde_json::to_vec(&json!({
        "statusCode": 200,
        "body": {"ok": true, "method": parsed.get("method"), "bytes": request.len()}
    }))
    .expect("benchmark response serializes")
}

fn invocation(payload: &[u8]) -> CapabilityInvocation {
    CapabilityInvocation {
        auth_token: "bench-token".into(),
        plugin_id: "bench.operator".into(),
        invocation_id: "bench-invocation".into(),
        invocation_token: "bench-token".into(),
        capability: "flektor.http.request.v1".into(),
        operation: "request".into(),
        deadline_ms: 1_000,
        idempotency_key: "bench-idempotency".into(),
        content_type: "application/json".into(),
        payload: payload.to_vec(),
        hermetic: false,
        egress_policy_json: Vec::new(),
        traceparent: String::new(),
        tracestate: String::new(),
        baggage: String::new(),
        request_schema_digest: CAPABILITY_REQUEST_SCHEMA_DIGEST.into(),
        response_schema_digest: CAPABILITY_RESPONSE_SCHEMA_DIGEST.into(),
    }
}

fn rust_in_process(payload: &[u8]) -> Vec<u8> {
    provider(payload)
}

#[expect(
    clippy::expect_used,
    reason = "This benchmark uses fixed local workload inputs; failure indicates a defect in its benchmark fixture."
)]
fn prost_envelope_roundtrip(payload: &[u8]) -> Vec<u8> {
    let frame = invocation(payload).encode_to_vec();
    let decoded = CapabilityInvocation::decode(frame.as_slice()).expect("request decodes");
    CapabilityResult {
        content_type: "application/json".into(),
        payload: provider(&decoded.payload),
        error: None,
    }
    .encode_to_vec()
}

#[expect(
    clippy::expect_used,
    reason = "This benchmark uses fixed local workload inputs; failure indicates a defect in its benchmark fixture."
)]
fn json_string_conversion(payload: &[u8]) -> Vec<u8> {
    let input = String::from_utf8(payload.to_vec()).expect("JSON is UTF-8");
    serde_json::to_vec(&String::from_utf8(provider(input.as_bytes())).expect("response is UTF-8"))
        .expect("component result serializes")
}

#[expect(
    clippy::expect_used,
    reason = "This benchmark uses fixed local workload inputs; failure indicates a defect in its benchmark fixture."
)]
fn url_parse_provider(payload: &[u8]) -> Vec<u8> {
    let request: Value = serde_json::from_slice(payload).expect("request JSON");
    let url = request.get("url").and_then(Value::as_str).expect("URL");
    assert_eq!(
        Url::parse(url).expect("simulator URL").host_str(),
        Some("example.test")
    );
    provider(payload)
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
            .is_some_and(|status| !status.is_empty())
    })
}

fn profile_name() -> &'static str {
    match var("FLEKTOR_BENCH_PROFILE").as_deref() {
        Ok("profiling") => "profiling",
        Ok("debug") => "debug",
        _ if cfg!(debug_assertions) => "debug",
        _ => "release",
    }
}

fn target_triple() -> Option<String> {
    command_output("rustc", &["-vV"]).and_then(|value| {
        value
            .lines()
            .find_map(|line| line.strip_prefix("host: "))
            .map(str::to_owned)
    })
}

fn lane_metadata(name: &str) -> (&'static str, &'static str, bool) {
    match name {
        "rust_json_provider_in_process" => (
            "in-process JSON provider call",
            "deterministic provider included",
            true,
        ),
        "prost_envelope_roundtrip_in_process" => (
            "in-process Prost encode/decode plus provider call",
            "deterministic provider included",
            true,
        ),
        "json_string_conversion_in_process" => (
            "in-process JSON/string conversion plus provider call",
            "deterministic provider included",
            true,
        ),
        "url_parse_provider_in_process" => (
            "in-process URL parse plus provider call",
            "deterministic provider included",
            true,
        ),
        _ => ("unknown", "unknown", false),
    }
}

struct ProcessMeter {
    system: System,
    pid: Pid,
}

impl ProcessMeter {
    fn new() -> Option<Self> {
        let pid = get_current_pid().ok()?;
        let mut meter = Self {
            system: System::new().ok()?,
            pid,
        };
        meter.sample();
        Some(meter)
    }

    fn sample(&mut self) -> (f64, u64) {
        self.system.refresh_processes_specifics(
            ProcessesToUpdate::Some(&[self.pid]),
            true,
            ProcessRefreshKind::nothing().with_memory().with_cpu(),
        );
        self.system.process(self.pid).map_or((0.0, 0), |process| {
            (f64::from(process.cpu_usage()), process.memory())
        })
    }
}

fn measure(name: &str, payload_name: &str, payload: &[u8], lane: fn(&[u8]) -> Vec<u8>) -> Value {
    for _ in 0..WARMUP {
        black_box(lane(black_box(payload)));
    }
    let mut meter = ProcessMeter::new();
    if let Some(meter) = meter.as_mut() {
        meter.sample();
    }
    let started = Instant::now();
    let mut samples = Vec::with_capacity(MEASURED);
    let mut output_bytes = 0;
    for _ in 0..MEASURED {
        let call_started = Instant::now();
        let output = lane(black_box(payload));
        output_bytes = output.len();
        black_box(output);
        samples.push(call_started.elapsed().as_nanos());
    }
    let elapsed = started.elapsed().as_nanos();
    let (cpu_percent, rss_bytes) = meter.as_mut().map_or((0.0, 0), ProcessMeter::sample);
    let mut repeated_samples = Vec::with_capacity(REPEATED_CALLS);
    for _ in 0..REPEATED_CALLS {
        let call_started = Instant::now();
        black_box(lane(black_box(payload)));
        repeated_samples.push(call_started.elapsed().as_nanos());
    }
    let p50 = percentile(&mut samples, 50);
    let p95 = percentile(&mut samples, 95);
    let p99 = percentile(&mut samples, 99);
    let repeated_p95 = percentile(&mut repeated_samples, 95);
    let (boundary, provider_scope, provider_included) = lane_metadata(name);
    let elapsed_micros = elapsed as f64 / 1_000.0;
    let cpu_micros = elapsed as f64 / 1_000.0 * (cpu_percent / 100.0);
    json!({
        "lane": name,
        "boundary": boundary,
        "providerScope": provider_scope,
        "payload": payload_name,
        "payloadBytes": payload.len(),
        "warmupIterations": WARMUP,
        "measuredIterations": MEASURED,
        "repeatedCalls": REPEATED_CALLS,
        "cacheState": "warmed process; no process, channel, engine, or component construction",
        "p50Micros": p50 as f64 / 1_000.0,
        "p95Micros": p95 as f64 / 1_000.0,
        "p99Micros": p99 as f64 / 1_000.0,
        "repeatedCallP95Micros": repeated_p95 as f64 / 1_000.0,
        "throughputCallsPerSecond": MEASURED as f64 / (elapsed_micros / 1_000_000.0),
        "cpuPercent": cpu_percent,
        "cpuMicros": cpu_micros,
        "cpuMicrosEstimate": cpu_micros,
        "cpuMeasurement": "process-cpu-percent-estimate",
        "rssBytes": rss_bytes,
        "providerIncluded": provider_included,
        "outputBytes": output_bytes,
        "totalMeasuredMicros": elapsed_micros
    })
}

fn main() -> Result<(), Box<dyn Error>> {
    let output = args()
        .skip_while(|arg| arg != "--output")
        .nth(1)
        .unwrap_or_else(|| "target/streaming-results.json".into());
    let payloads = [("small", SMALL), ("representative", REPRESENTATIVE)];
    let lanes: [(&str, Lane); 4] = [
        ("rust_json_provider_in_process", rust_in_process),
        (
            "prost_envelope_roundtrip_in_process",
            prost_envelope_roundtrip,
        ),
        ("json_string_conversion_in_process", json_string_conversion),
        ("url_parse_provider_in_process", url_parse_provider),
    ];
    let mut measurements = Vec::new();
    for (payload_name, payload) in payloads {
        for (lane_name, lane) in lanes {
            measurements.push(measure(lane_name, payload_name, payload, lane));
        }
    }
    let result = json!({
        "schemaVersion": 3,
        "benchmark": "streaming-in-process-diagnostic",
        "workloadRevision": "streaming-stage-a-2026-09-06",
        "provider": "deterministic-in-process-json-provider",
        "iterations": MEASURED,
        "warmupIterations": WARMUP,
        "repeatedCalls": REPEATED_CALLS,
        "featureSet": var("FLEKTOR_BENCH_FEATURES").unwrap_or_else(|_| "unknown".into()),
        "profile": profile_name(),
        "rustc": command_output("rustc", &["--version"]),
        "targetTriple": target_triple(),
        "git": git_metadata(),
        "platform": {
            "os": OS,
            "arch": ARCH,
        },
        "boundary": "mixed in-process plugin diagnostic lanes",
        "providerIncluded": true,
        "measurements": measurements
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
    use crate::{
        MEASURED, REPEATED_CALLS, SMALL, WARMUP, measure, percentile, prost_envelope_roundtrip,
    };

    #[test]
    fn percentile_is_deterministic_at_boundaries() {
        let mut samples = [10, 20, 30, 40];

        assert_eq!(percentile(&mut samples, 0), 10);
        assert_eq!(percentile(&mut samples, 50), 30);
        assert_eq!(percentile(&mut samples, 100), 40);
    }

    #[test]
    fn measurement_schema_describes_the_workload_and_scope() {
        let result = measure(
            "prost_envelope_roundtrip_in_process",
            "small",
            SMALL,
            prost_envelope_roundtrip,
        );

        assert_eq!(result["lane"], "prost_envelope_roundtrip_in_process");
        assert_eq!(result["payloadBytes"], SMALL.len());
        assert_eq!(result["warmupIterations"], WARMUP);
        assert_eq!(result["measuredIterations"], MEASURED);
        assert_eq!(result["repeatedCalls"], REPEATED_CALLS);
        assert_eq!(result["providerIncluded"], true);
        assert!(result["cacheState"].is_string());
        assert!(result["p50Micros"].is_number());
        assert!(result["p95Micros"].is_number());
        assert!(result["throughputCallsPerSecond"].is_number());
    }
}
