use std::env;
use std::error::Error;
use std::fs;
use std::hint::black_box;
use std::io;
use std::mem::size_of;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use flektor_host::plugin_host::wasm::{
    ComponentHost, InvocationContext, WasmComponentLimits, WasmComponentManifest,
};
use flektor_plugin_sdk::{
    ConnectorHostContext, ConnectorPackage, Invocation, InvocationReservation,
    InvocationReservationProvider, OperatorError,
};
use flektor_provider_python::PythonProvider;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const LANES: [&str; 3] = [
    "wasm_cold_compile",
    "wasm_cache_eviction",
    "python_profile_cold_start",
];

struct BenchmarkReservationProvider;

struct BenchmarkReservation;

#[async_trait]
impl InvocationReservationProvider for BenchmarkReservationProvider {
    async fn acquire(
        &self,
        connector: &str,
        resource_scope: &str,
        max_concurrent: u32,
    ) -> Result<Box<dyn InvocationReservation>, OperatorError> {
        if connector != "python" || resource_scope != "python" || max_concurrent != 1 {
            return Err(OperatorError::invalid("unexpected benchmark reservation"));
        }
        Ok(Box::new(BenchmarkReservation))
    }
}

#[async_trait]
impl InvocationReservation for BenchmarkReservation {
    async fn release(self: Box<Self>) -> Result<(), OperatorError> {
        Ok(())
    }

    async fn retain_on_uncertain(self: Box<Self>) -> Result<(), OperatorError> {
        drop(self);
        Ok(())
    }
}

struct WasmStartupBenchmark;

impl WasmStartupBenchmark {
    const PYTHON_SCOPE: &'static str = "benchmark/python";
    const PYTHON_FUNCTION_ID: &'static str = "identity";
    const PYTHON_ABI_MODULE: &'static [u8] = include_bytes!(
        "../../../connectors/python/provider/tests/fixtures/python_abi_identity.wasm"
    );

    fn encode_leb128(mut value: usize, output: &mut Vec<u8>) {
        loop {
            let mut byte = (value & 0x7f) as u8;
            value >>= 7;
            if value != 0 {
                byte |= 0x80;
            }
            output.push(byte);
            if value == 0 {
                return;
            }
        }
    }

    fn leb128_size(mut value: usize) -> usize {
        let mut size = 1;
        while value >= 0x80 {
            value >>= 7;
            size += 1;
        }
        size
    }

    fn component_with_size_and_nonce(
        base: &[u8],
        target_size: usize,
        nonce: u64,
    ) -> Result<Vec<u8>, io::Error> {
        let name = b"flektor.benchmark";
        let section_prefix_size = Self::leb128_size(name.len()) + name.len() + size_of::<u64>();
        for section_length_size in 1..=5 {
            let payload_size = target_size
                .checked_sub(base.len() + 1 + section_length_size)
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "requested component size is smaller than its fixture",
                    )
                })?;
            if Self::leb128_size(payload_size) != section_length_size
                || payload_size < section_prefix_size
            {
                continue;
            }
            let mut payload = Vec::with_capacity(payload_size);
            Self::encode_leb128(name.len(), &mut payload);
            payload.extend_from_slice(name);
            payload.extend_from_slice(&nonce.to_le_bytes());
            payload.resize(payload_size, 0);
            let mut component = Vec::with_capacity(target_size);
            component.extend_from_slice(base);
            component.push(0);
            Self::encode_leb128(payload.len(), &mut component);
            component.extend_from_slice(&payload);
            return Ok(component);
        }
        Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("could not encode a component of exactly {target_size} bytes"),
        ))
    }

    fn append_nonce_section(base: &[u8], nonce: u64) -> Vec<u8> {
        let name = b"flektor.benchmark";
        let mut payload = Vec::with_capacity(name.len() + 16);
        Self::encode_leb128(name.len(), &mut payload);
        payload.extend_from_slice(name);
        payload.extend_from_slice(&nonce.to_le_bytes());
        let mut component = Vec::with_capacity(base.len() + payload.len() + 8);
        component.extend_from_slice(base);
        component.push(0);
        Self::encode_leb128(payload.len(), &mut component);
        component.extend_from_slice(&payload);
        component
    }

    fn manifest(bytes: &[u8]) -> WasmComponentManifest {
        WasmComponentManifest {
            package_id: "flektor.wasm-startup-benchmark".into(),
            package_version: "1.0.0".into(),
            capabilities: Vec::new(),
            permissions: Vec::new(),
            sha256: hex::encode(Sha256::digest(bytes)),
            wit_package: "flektor:node".into(),
            wit_version: "1.0.0".into(),
        }
    }

    fn invocation_context() -> InvocationContext {
        InvocationContext {
            execution_id: "wasm-startup-benchmark".into(),
            invocation_id: "wasm-startup-benchmark".into(),
            workflow_id: "wasm-startup-benchmark".into(),
            version: "1.0.0".into(),
            namespace: "benchmark".into(),
            environment: "release".into(),
            idempotency_key: "wasm-startup-benchmark".into(),
            deadline_at: None,
            extension_state: "{}".into(),
            traceparent: String::new(),
            tracestate: String::new(),
            baggage: String::new(),
            operator_kind: "FLEKTOR.BENCH:RUN".into(),
            secret_handles: Vec::new(),
        }
    }

    fn percentile(samples: &mut [u128], percentile: usize) -> u128 {
        samples.sort_unstable();
        samples[((samples.len() - 1) * percentile).div_ceil(100)]
    }

    fn profile_name() -> &'static str {
        match env::var("FLEKTOR_BENCH_PROFILE").as_deref() {
            Ok("profiling") => "profiling",
            Ok("debug") => "debug",
            _ if cfg!(debug_assertions) => "debug",
            _ => "release",
        }
    }

    fn command_output(program: &str, args: &[&str]) -> Option<String> {
        let output = Command::new(program).args(args).output().ok()?;
        if !output.status.success() {
            return None;
        }
        let value = String::from_utf8(output.stdout).ok()?.trim().to_owned();
        (!value.is_empty()).then_some(value)
    }

    fn workload_digest(base: &[u8], lane: &str, size: usize) -> String {
        let mut digest = Sha256::new();
        digest.update(b"flektor-wasm-startup-v1");
        digest.update(lane.as_bytes());
        digest.update(size.to_le_bytes());
        digest.update(Sha256::digest(base));
        hex::encode(digest.finalize())
    }

    async fn cold_compile(
        host: &ComponentHost,
        base: &[u8],
        component_size: usize,
        warmup: usize,
        iterations: usize,
    ) -> Result<Vec<Value>, Box<dyn Error>> {
        let mut compile_samples = Vec::with_capacity(iterations);
        let mut first_execution_samples = Vec::with_capacity(iterations);
        for iteration in 0..(warmup + iterations) {
            let bytes =
                Self::component_with_size_and_nonce(base, component_size, iteration as u64)?;
            let component_manifest = Self::manifest(&bytes);
            let started = Instant::now();
            let component = host.load_async(bytes, component_manifest).await?;
            let compile_elapsed = started.elapsed().as_nanos();
            let execution_started = Instant::now();
            let output = host
                .execute(&component, r#"{"value":42}"#, Self::invocation_context())
                .await?;
            let execution_elapsed = execution_started.elapsed().as_nanos();
            black_box(output);
            if iteration >= warmup {
                compile_samples.push(compile_elapsed);
                first_execution_samples.push(execution_elapsed);
            }
        }
        Ok(vec![Self::measurement(
            "wasm_cold_compile",
            component_size,
            1,
            compile_samples,
            Some(first_execution_samples),
        )])
    }

    async fn cache_eviction(
        host: &ComponentHost,
        base: &[u8],
        component_count: usize,
    ) -> Result<Vec<Value>, Box<dyn Error>> {
        let mut load_samples = Vec::with_capacity(component_count);
        let mut components = Vec::with_capacity(component_count);
        let mut digest = Sha256::new();
        for nonce in 0..component_count {
            let bytes = Self::append_nonce_section(base, nonce as u64);
            digest.update(Sha256::digest(&bytes));
            let component_manifest = Self::manifest(&bytes);
            let started = Instant::now();
            let component = host
                .load_async(bytes.clone(), component_manifest.clone())
                .await?;
            load_samples.push(started.elapsed().as_nanos());
            black_box(component);
            components.push((bytes, component_manifest));
        }
        let retained_start = component_count.saturating_sub(host.limits().max_cache_components);
        let mut cache_touch_samples = Vec::with_capacity(component_count - retained_start);
        for (bytes, component_manifest) in components.iter().skip(retained_start) {
            let started = Instant::now();
            let component = host.load(bytes, component_manifest.clone())?;
            cache_touch_samples.push(started.elapsed().as_nanos());
            black_box(component);
        }
        let mut measurement = Self::measurement(
            "wasm_cache_eviction",
            component_count,
            component_count,
            load_samples,
            None,
        );
        measurement["digest"] = json!(hex::encode(digest.finalize()));
        measurement["cacheHitCount"] = json!(cache_touch_samples.len());
        measurement["cacheTouchP50Nanos"] = json!(Self::percentile(&mut cache_touch_samples, 50));
        measurement["cacheTouchP95Nanos"] = json!(Self::percentile(&mut cache_touch_samples, 95));
        Ok(vec![measurement])
    }

    async fn python_profile_cold_start(
        function_count: usize,
        warmup: usize,
        iterations: usize,
    ) -> Result<Vec<Value>, Box<dyn Error>> {
        if function_count != 1 {
            return Err("Python startup fixture measures one registered function".into());
        }
        let module_root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../connectors/python/provider/tests/fixtures");
        let module_digest = format!(
            "sha256:{}",
            hex::encode(Sha256::digest(Self::PYTHON_ABI_MODULE))
        );
        let mut registration_samples = Vec::with_capacity(iterations);
        let mut first_execution_samples = Vec::with_capacity(iterations);
        for iteration in 0..(warmup + iterations) {
            let profile = json!({
                "contractVersion": "1.0.0",
                "abiVersion": "flektor.python.abi/v1",
                "moduleRoot": module_root.to_string_lossy(),
                "functions": [{
                    "scopeKey": Self::PYTHON_SCOPE,
                    "functionId": Self::PYTHON_FUNCTION_ID,
                    "modulePath": "python_abi_identity.wasm",
                    "moduleDigest": module_digest,
                    "export": "run"
                }]
            });
            let registration_started = Instant::now();
            let package = PythonProvider::configured_package(profile)?;
            let registration_elapsed = registration_started.elapsed().as_nanos();
            let handler = package.operators()[0]
                .in_process
                .as_ref()
                .ok_or("configured Python package has no in-process handler")?
                .clone();
            let mut invocation = Invocation {
                input: json!({
                    "functionId": Self::PYTHON_FUNCTION_ID,
                    "context": {"value": 42}
                }),
                ..Invocation::default()
            };
            invocation
                .metadata
                .insert("flektor.scopeKey".into(), json!(Self::PYTHON_SCOPE));
            invocation.services.host_context = Some(Arc::new(ConnectorHostContext::new(
                Self::PYTHON_SCOPE,
                Some(Arc::new(BenchmarkReservationProvider)),
            )));
            let execution_started = Instant::now();
            let output = handler.invoke(invocation).await?;
            let execution_elapsed = execution_started.elapsed().as_nanos();
            if output.output["context"]["value"] != 42 {
                return Err("Python Wasm startup fixture returned an unexpected output".into());
            }
            black_box(output);
            if iteration >= warmup {
                registration_samples.push(registration_elapsed);
                first_execution_samples.push(execution_elapsed);
            }
        }
        let mut total_samples = registration_samples
            .iter()
            .zip(&first_execution_samples)
            .map(|(registration, execution)| registration.saturating_add(*execution))
            .collect::<Vec<_>>();
        let mut registration_percentiles = registration_samples;
        let mut execution_percentiles = first_execution_samples;
        let p50 = Self::percentile(&mut total_samples, 50);
        let p95 = Self::percentile(&mut total_samples, 95);
        let p99 = Self::percentile(&mut total_samples, 99);
        let registration_p50 = Self::percentile(&mut registration_percentiles, 50);
        let registration_p95 = Self::percentile(&mut registration_percentiles, 95);
        let first_execution_p50 = Self::percentile(&mut execution_percentiles, 50);
        let first_execution_p95 = Self::percentile(&mut execution_percentiles, 95);
        Ok(vec![json!({
            "lane": "python_profile_cold_start",
            "size": function_count,
            "functionCount": function_count,
            "moduleBytes": Self::PYTHON_ABI_MODULE.len(),
            "warmupIterations": warmup,
            "measuredIterations": iterations,
            "p50Nanos": p50,
            "p95Nanos": p95,
            "p99Nanos": p99,
            "registrationP50Nanos": registration_p50,
            "registrationP95Nanos": registration_p95,
            "firstExecutionP50Nanos": first_execution_p50,
            "firstExecutionP95Nanos": first_execution_p95,
            "phaseNanos": {
                "registrationP50": registration_p50,
                "registrationP95": registration_p95,
                "firstExecutionP50": first_execution_p50,
                "firstExecutionP95": first_execution_p95
            },
            "boundary": "PythonProvider profile preflight and Wasm compile, followed by a first registered JSON invocation with a no-op reservation provider",
            "providerIncluded": true,
            "startupIncluded": true,
            "counters": {
                "functionCount": function_count,
                "moduleBytes": Self::PYTHON_ABI_MODULE.len()
            }
        })])
    }

    fn measurement(
        lane: &str,
        size: usize,
        component_count: usize,
        mut load_samples: Vec<u128>,
        first_execution_samples: Option<Vec<u128>>,
    ) -> Value {
        let measured_iterations = load_samples.len();
        let p50 = Self::percentile(&mut load_samples, 50);
        let p95 = Self::percentile(&mut load_samples, 95);
        let p99 = Self::percentile(&mut load_samples, 99);
        let mut measurement = json!({
            "lane": lane,
            "size": size,
            "componentCount": component_count,
            "warmupIterations": env::var("FLEKTOR_BENCH_WARMUP")
                .ok().and_then(|value| value.parse::<usize>().ok()).unwrap_or(0),
            "measuredIterations": if lane == "wasm_cold_compile" {
                measured_iterations
            } else {
                1
            },
            "p50Nanos": p50,
            "p95Nanos": p95,
            "p99Nanos": p99,
            "totalLoadNanos": load_samples.iter().sum::<u128>(),
            "boundary": if lane == "wasm_cold_compile" {
                "ComponentHost::load_async compilation; first execution includes instantiation and run"
            } else {
                "N distinct cold ComponentHost::load_async compilations with default bounded cache"
            },
            "cacheState": "one new ComponentHost per benchmark process",
            "providerIncluded": false,
            "startupIncluded": false,
            "outputBytes": 0,
            "counters": {
                "componentCount": component_count,
                "componentBytes": if lane == "wasm_cold_compile" {
                    json!(size)
                } else {
                    Value::Null
                }
            }
        });
        if let Some(mut samples) = first_execution_samples {
            measurement["firstExecutionP50Nanos"] = json!(Self::percentile(&mut samples, 50));
            measurement["firstExecutionP95Nanos"] = json!(Self::percentile(&mut samples, 95));
        }
        measurement
    }

    async fn run() -> Result<(), Box<dyn Error>> {
        let output_path = env::args()
            .skip_while(|argument| argument != "--output")
            .nth(1)
            .unwrap_or_else(|| "target/profiling/wasm-startup-results.json".into());
        let fixture_path = env::var_os("FLEKTOR_WASM_FIXTURE_COMPONENT")
            .ok_or("FLEKTOR_WASM_FIXTURE_COMPONENT is required")?;
        let fixture = fs::read(fixture_path)?;
        let lane = env::var("FLEKTOR_BENCH_LANE")?;
        if !LANES.contains(&lane.as_str()) {
            return Err(format!("unsupported Wasm benchmark lane: {lane}").into());
        }
        let size = env::var("FLEKTOR_BENCH_SIZE")?.parse::<usize>()?;
        let warmup = env::var("FLEKTOR_BENCH_WARMUP")
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(0);
        let iterations = env::var("FLEKTOR_BENCH_ITERATIONS")
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .filter(|value| *value > 0)
            .unwrap_or(1);
        let python_lane = lane == "python_profile_cold_start";
        let measurements = match lane.as_str() {
            "wasm_cold_compile" => {
                let host = ComponentHost::new(WasmComponentLimits::default())?;
                Self::cold_compile(&host, &fixture, size, warmup, iterations).await?
            }
            "wasm_cache_eviction" => {
                let host = ComponentHost::new(WasmComponentLimits::default())?;
                Self::cache_eviction(&host, &fixture, size).await?
            }
            "python_profile_cold_start" => {
                Self::python_profile_cold_start(size, warmup, iterations).await?
            }
            _ => unreachable!(),
        };
        let workload_fixture = if python_lane {
            Self::PYTHON_ABI_MODULE
        } else {
            &fixture
        };
        let digest = if lane == "wasm_cache_eviction" {
            measurements[0]["digest"]
                .as_str()
                .unwrap_or_default()
                .to_owned()
        } else {
            Self::workload_digest(workload_fixture, &lane, size)
        };
        let workload_revision = if python_lane {
            "python-startup-python-wasm-startup-v1"
        } else {
            "wasm-startup-wasm-startup-v1"
        };
        let boundary = if python_lane {
            "PythonProvider profile preflight, Wasm compilation, first registered invocation, and Host reservation interface backed by a no-op benchmark provider"
        } else {
            "local Wasmtime component host"
        };
        let measurements = measurements
            .into_iter()
            .map(|mut measurement| {
                measurement
                    .as_object_mut()
                    .map(|values| values.remove("digest"));
                measurement
            })
            .collect::<Vec<_>>();
        let result = json!({
            "schemaVersion": 1,
            "benchmark": "wasm-startup",
            "workloadRevision": workload_revision,
            "digest": digest,
            "iterations": iterations,
            "warmupIterations": warmup,
            "profile": Self::profile_name(),
            "featureSet": env::var("FLEKTOR_BENCH_FEATURES").unwrap_or_else(|_| "plugin-host".into()),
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
            "boundary": boundary,
            "providerIncluded": python_lane,
            "startupIncluded": python_lane,
            "measurements": measurements,
        });
        if let Some(parent) = Path::new(&output_path).parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }
        fs::write(&output_path, serde_json::to_vec_pretty(&result)?)?;
        println!("wrote {output_path}");
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    WasmStartupBenchmark::run().await
}

#[cfg(test)]
mod tests {
    use crate::WasmStartupBenchmark;

    use std::error::Error;

    #[test]
    fn custom_sections_preserve_component_shape_and_nonce_identity() -> Result<(), Box<dyn Error>> {
        // Arrange
        let component = b"component fixture";

        // Act
        let first = WasmStartupBenchmark::append_nonce_section(component, 1);
        let second = WasmStartupBenchmark::append_nonce_section(component, 2);
        let exact = WasmStartupBenchmark::component_with_size_and_nonce(component, 65_536, 1)?;

        // Assert
        assert_ne!(first, second);
        assert_eq!(exact.len(), 65_536);
        assert_eq!(&exact[..component.len()], component);
        Ok(())
    }
}
