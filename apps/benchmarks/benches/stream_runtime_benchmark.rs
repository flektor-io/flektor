//! Synthetic bounded-window workload for the stream- capacity methodology.
//!
//! This is a deterministic local harness, not an end-to-end Flektor provider benchmark. It reports
//! logical payload bytes admitted to the pipeline rather than process RSS, and recovery replays
//! synthetic pending references rather than restarting a durable store or external provider.

use std::env;
use std::error::Error;
use std::fs;
use std::hint::black_box;
use std::path::Path;
use std::process::{Command, exit};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use flektor_contracts::domain::state::{StreamRunState, StreamWindowState, StreamWindowStatus};
use flektor_contracts::ports::{
    STREAM_MAX_CONCURRENCY, STREAM_MAX_IN_FLIGHT_BYTES, STREAM_MAX_IN_FLIGHT_WINDOWS,
    STREAM_MAX_WINDOW_BYTES, StreamWindow,
};
use flektor_runtime::internal::{stream_credits, validate_window_sequence};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

#[cfg(feature = "alloc-profile")]
mod allocation_profile;

#[cfg(feature = "alloc-profile")]
use allocation_profile::AllocationProfiler;

#[derive(Clone, Copy, Debug)]
struct Config {
    input_bytes: u64,
    window_bytes: usize,
    workers: usize,
    concurrency: usize,
    max_in_flight_bytes: u64,
    max_in_flight_windows: usize,
    provider_latency: Duration,
    fail_every: u64,
    recovery_pending: u64,
    records_per_window: u64,
}

#[derive(Default)]
struct Metrics {
    windows: AtomicU64,
    bytes: AtomicU64,
    retries: AtomicU64,
    backpressure_waits: AtomicU64,
    backpressure_nanos: AtomicU64,
    max_lag_micros: AtomicU64,
}

struct Credits {
    max_bytes: u64,
    max_windows: usize,
    current: Mutex<(u64, usize)>,
    available: Condvar,
    peak_bytes: AtomicU64,
    peak_windows: AtomicU64,
    metrics: Arc<Metrics>,
}

struct Window {
    sequence: u64,
    payload: Vec<u8>,
    admitted_at: Instant,
}

#[derive(Default)]
struct PipelineResult {
    elapsed: Duration,
    windows: u64,
    bytes: u64,
    retries: u64,
    backpressure_waits: u64,
    backpressure_wait: Duration,
    peak_in_flight_bytes: u64,
    peak_in_flight_windows: u64,
    max_lag: Duration,
}

fn option(name: &str, default: &str) -> String {
    let args = env::args().skip(1).collect::<Vec<_>>();
    let flag = format!("--{name}");
    args.iter()
        .position(|argument| argument == &flag)
        .and_then(|index| args.get(index + 1))
        .cloned()
        .unwrap_or_else(|| default.into())
}

fn parse_config() -> Result<Config, Box<dyn Error>> {
    if env::args().any(|argument| argument == "--help" || argument == "-h") {
        println!(
            "stream_runtime_benchmark --input-bytes N --window-bytes N --workers N --concurrency N --max-in-flight-bytes N --max-in-flight-windows N --provider-latency-ms N --fail-every N --recovery-pending N --records-per-window N"
        );
        exit(0);
    }
    let input_bytes = option("input-bytes", "8388608").parse::<u64>()?;
    let window_bytes = option("window-bytes", "65536").parse::<usize>()?;
    let workers = option("workers", "4").parse::<usize>()?;
    let concurrency = option("concurrency", "4").parse::<usize>()?;
    let max_in_flight_bytes = option("max-in-flight-bytes", "16777216").parse::<u64>()?;
    let max_in_flight_windows = option("max-in-flight-windows", "64").parse::<usize>()?;
    let provider_latency_ms = option("provider-latency-ms", "1").parse::<u64>()?;
    let fail_every = option("fail-every", "0").parse::<u64>()?;
    let recovery_pending = option("recovery-pending", "8").parse::<u64>()?;
    let records_per_window = option("records-per-window", "1000").parse::<u64>()?;
    let config = Config {
        input_bytes,
        window_bytes,
        workers,
        concurrency,
        max_in_flight_bytes,
        max_in_flight_windows,
        provider_latency: Duration::from_millis(provider_latency_ms),
        fail_every,
        recovery_pending,
        records_per_window,
    };
    if config.input_bytes == 0
        || config.window_bytes == 0
        || config.workers == 0
        || config.concurrency == 0
        || config.records_per_window == 0
        || config.max_in_flight_windows == 0
        || config.max_in_flight_bytes < config.window_bytes as u64
        || config.concurrency > config.max_in_flight_windows
        || config.window_bytes as u64 > STREAM_MAX_WINDOW_BYTES
        || config.max_in_flight_bytes > STREAM_MAX_IN_FLIGHT_BYTES
        || config.max_in_flight_windows > STREAM_MAX_IN_FLIGHT_WINDOWS as usize
        || config.workers > STREAM_MAX_CONCURRENCY as usize
        || config.concurrency > STREAM_MAX_CONCURRENCY as usize
    {
        return Err(
            "window, worker, concurrency and in-flight limits must be positive and consistent"
                .into(),
        );
    }
    Ok(config)
}

impl Credits {
    fn acquire(&self, bytes: u64) {
        let started = Instant::now();
        let mut current = self
            .current
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        while current.1 >= self.max_windows
            || current
                .0
                .checked_add(bytes)
                .is_none_or(|total| total > self.max_bytes)
        {
            self.metrics
                .backpressure_waits
                .fetch_add(1, Ordering::Relaxed);
            current = self
                .available
                .wait(current)
                .unwrap_or_else(|error| error.into_inner());
        }
        let waited = started.elapsed();
        if !waited.is_zero() {
            self.metrics.backpressure_nanos.fetch_add(
                waited.as_nanos().min(u128::from(u64::MAX)) as u64,
                Ordering::Relaxed,
            );
        }
        current.0 += bytes;
        current.1 += 1;
        self.peak_bytes.fetch_max(current.0, Ordering::Relaxed);
        self.peak_windows
            .fetch_max(current.1 as u64, Ordering::Relaxed);
    }

    fn release(&self, bytes: u64) {
        let mut current = self
            .current
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        current.0 = current.0.saturating_sub(bytes);
        current.1 = current.1.saturating_sub(1);
        self.available.notify_one();
    }
}

fn run_pipeline(config: Config, input_bytes: u64) -> PipelineResult {
    let max_windows = config.max_in_flight_windows.min(config.concurrency);
    let metrics = Arc::new(Metrics::default());
    let credits = Arc::new(Credits {
        max_bytes: config.max_in_flight_bytes,
        max_windows,
        current: Mutex::new((0, 0)),
        available: Condvar::new(),
        peak_bytes: AtomicU64::new(0),
        peak_windows: AtomicU64::new(0),
        metrics: Arc::clone(&metrics),
    });
    let (sender, receiver) = mpsc::sync_channel::<Window>(max_windows);
    let receiver = Arc::new(Mutex::new(receiver));
    let started = Instant::now();

    thread::scope(|scope| {
        for _ in 0..config.workers {
            let receiver = Arc::clone(&receiver);
            let credits = Arc::clone(&credits);
            let metrics = Arc::clone(&metrics);
            scope.spawn(move || {
                loop {
                    let window = {
                        let receiver = receiver.lock().unwrap_or_else(|error| error.into_inner());
                        receiver.recv()
                    };
                    let Ok(window) = window else { break };
                    black_box(&window.payload);
                    if !config.provider_latency.is_zero() {
                        thread::sleep(config.provider_latency);
                    }
                    if config.fail_every > 0 && (window.sequence + 1) % config.fail_every == 0 {
                        metrics.retries.fetch_add(1, Ordering::Relaxed);
                        if !config.provider_latency.is_zero() {
                            thread::sleep(config.provider_latency);
                        }
                    }
                    let lag = window
                        .admitted_at
                        .elapsed()
                        .as_micros()
                        .min(u128::from(u64::MAX)) as u64;
                    metrics.max_lag_micros.fetch_max(lag, Ordering::Relaxed);
                    metrics.windows.fetch_add(1, Ordering::Relaxed);
                    metrics
                        .bytes
                        .fetch_add(window.payload.len() as u64, Ordering::Relaxed);
                    credits.release(window.payload.len() as u64);
                }
            });
        }

        let mut remaining = input_bytes;
        let mut sequence = 0u64;
        while remaining > 0 {
            let size = remaining.min(config.window_bytes as u64) as usize;
            credits.acquire(size as u64);
            let payload = vec![(sequence % 251) as u8; size];
            if sender
                .send(Window {
                    sequence,
                    payload,
                    admitted_at: Instant::now(),
                })
                .is_err()
            {
                break;
            }
            remaining -= size as u64;
            sequence += 1;
        }
        drop(sender);
    });

    PipelineResult {
        elapsed: started.elapsed(),
        windows: metrics.windows.load(Ordering::Relaxed),
        bytes: metrics.bytes.load(Ordering::Relaxed),
        retries: metrics.retries.load(Ordering::Relaxed),
        backpressure_waits: metrics.backpressure_waits.load(Ordering::Relaxed),
        backpressure_wait: Duration::from_nanos(metrics.backpressure_nanos.load(Ordering::Relaxed)),
        peak_in_flight_bytes: credits.peak_bytes.load(Ordering::Relaxed),
        peak_in_flight_windows: credits.peak_windows.load(Ordering::Relaxed),
        max_lag: Duration::from_micros(metrics.max_lag_micros.load(Ordering::Relaxed)),
    }
}

struct StreamCreditWorkload {
    run: StreamRunState,
    next_window: StreamWindow,
    size: usize,
    expected: Value,
    digest: String,
}

impl StreamCreditWorkload {
    fn new(size: usize) -> Result<Self, Box<dyn Error>> {
        let mut run = StreamRunState {
            control_id: "benchmark-stream".into(),
            parent_node: "stream-node".into(),
            ..StreamRunState::default()
        };
        for index in 0..size {
            let window = StreamWindow {
                schema_version: 1,
                delivery_id: format!("delivery-{index}"),
                partition_id: "partition-0".into(),
                sequence: index as u64,
                cursor_before: format!("cursor-{index}"),
                cursor_after: format!("cursor-{}", index + 1),
                payload_reference: format!("opaque-reference-{index}"),
                byte_count: 1_024,
                record_count: Some(1),
            };
            run.pending_windows.insert(
                window.delivery_id.clone(),
                StreamWindowState {
                    window: serde_json::to_value(window)?,
                    status: StreamWindowStatus::Pending,
                    ..StreamWindowState::default()
                },
            );
        }
        let next_window = StreamWindow {
            schema_version: 1,
            delivery_id: format!("delivery-{size}"),
            partition_id: "partition-0".into(),
            sequence: size as u64,
            cursor_before: format!("cursor-{size}"),
            cursor_after: format!("cursor-{}", size + 1),
            payload_reference: format!("opaque-reference-{size}"),
            byte_count: 1_024,
            record_count: Some(1),
        };
        let expected = json!({
            "bytesInFlight": (size as u64) * 1_024,
            "pendingWindows": size,
            "nextSequenceValid": true
        });
        let bytes = serde_json::to_vec(&json!({
            "workloadRevision": "stream-runtime-perf00-v1",
            "run": run,
            "nextWindow": next_window
        }))?;
        let digest = format!("sha256:{}", hex::encode(Sha256::digest(bytes)));
        Ok(Self {
            run,
            next_window,
            size,
            expected,
            digest,
        })
    }

    fn execute(&self) -> Result<Value, Box<dyn Error>> {
        let (pending_windows, bytes_in_flight) = stream_credits(&self.run)?;
        validate_window_sequence(&self.run, &self.next_window)?;
        Ok(json!({
            "bytesInFlight": bytes_in_flight,
            "pendingWindows": pending_windows,
            "nextSequenceValid": true
        }))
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

fn stream_credit_benchmark(size: usize) -> Result<Value, Box<dyn Error>> {
    let warmup = env::var("FLEKTOR_BENCH_WARMUP")
        .ok()
        .and_then(|value| value.parse().ok())
        .filter(|value| *value > 0)
        .unwrap_or(3);
    let iterations = env::var("FLEKTOR_BENCH_ITERATIONS")
        .ok()
        .and_then(|value| value.parse().ok())
        .filter(|value| *value > 0)
        .unwrap_or(5);
    let workload = StreamCreditWorkload::new(size)?;
    if workload.execute()? != workload.expected {
        return Err("stream-credit benchmark expected result changed before warmup".into());
    }
    for _ in 0..warmup {
        let actual = workload.execute()?;
        if actual != workload.expected {
            return Err("stream-credit benchmark expected result changed during warmup".into());
        }
        black_box(actual);
    }
    let mut samples = Vec::with_capacity(iterations);
    for _ in 0..iterations {
        let started = Instant::now();
        let actual = workload.execute()?;
        if actual != workload.expected {
            return Err("stream-credit benchmark expected result changed".into());
        }
        black_box(actual);
        samples.push(started.elapsed().as_nanos());
    }
    samples.sort_unstable();
    let elapsed = samples.iter().copied().sum::<u128>();
    Ok(json!({
        "schemaVersion": 3,
        "benchmark": "stream-runtime",
        "workloadRevision": "stream-runtime-perf00-v1",
        "profile": env::var("FLEKTOR_BENCH_PROFILE").unwrap_or_else(|_| if cfg!(debug_assertions) { "debug".into() } else { "release".into() }),
        "featureSet": env::var("FLEKTOR_BENCH_FEATURES").unwrap_or_else(|_| "graph".into()),
        "rustc": command_output("rustc", &["--version"]),
        "targetTriple": command_output("rustc", &["-vV"]).and_then(|value| value.lines().find_map(|line| line.strip_prefix("host: ")).map(str::to_owned)),
        "git": {
            "commit": command_output("git", &["rev-parse", "HEAD"]),
            "dirty": command_output("git", &["status", "--porcelain"]).is_some_and(|status| !status.is_empty())
        },
        "platform": {"os": env::consts::OS, "arch": env::consts::ARCH},
        "digest": workload.digest,
        "measurements": [{
            "lane": "stream_credit",
            "size": workload.size,
            "sizeUnit": "pendingWindows",
            "payloadBytes": workload.size * 1_024,
            "outputBytes": serde_json::to_vec(&workload.expected)?.len(),
            "cacheState": "prepared in-memory stream state; no external provider",
            "expected": workload.expected,
            "warmupIterations": warmup,
            "measuredIterations": iterations,
            "p50Nanos": samples[(samples.len() - 1) * 50 / 100],
            "p95Nanos": samples[((samples.len() - 1) * 95).div_ceil(100)],
            "p99Nanos": samples[((samples.len() - 1) * 99).div_ceil(100)],
            "throughputCallsPerSecond": if elapsed == 0 { Value::Null } else { json!(iterations as f64 / (elapsed as f64 / 1_000_000_000.0)) },
            "providerIncluded": false,
            "startupIncluded": false,
            "boundary": "in-process persisted stream state",
            "counters": {"pendingWindows": size, "bytesInFlight": size * 1_024}
        }]
    }))
}

fn main() -> Result<(), Box<dyn Error>> {
    #[cfg(feature = "alloc-profile")]
    let _allocation_profiler = AllocationProfiler::start()?;

    if env::var("FLEKTOR_BENCH_LANE").as_deref() == Ok("stream_credit") {
        let size = env::var("FLEKTOR_BENCH_SIZE")
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .filter(|value| *value > 0)
            .unwrap_or(8);
        let output = env::args()
            .skip_while(|argument| argument != "--output")
            .nth(1)
            .unwrap_or_else(|| "target/profiling/stream-runtime-results.json".into());
        let result = stream_credit_benchmark(size)?;
        if let Some(parent) = Path::new(&output).parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(&output, serde_json::to_vec_pretty(&result)?)?;
        println!("wrote {output}");
        return Ok(());
    }

    let config = parse_config()?;
    let result = run_pipeline(config, config.input_bytes);
    if result.bytes != config.input_bytes {
        return Err("a benchmark worker exited before completing the workload".into());
    }
    let recovery_bytes = u64::try_from(config.window_bytes)
        .unwrap_or(u64::MAX)
        .saturating_mul(config.recovery_pending);
    let recovery = if config.recovery_pending == 0 {
        PipelineResult::default()
    } else {
        run_pipeline(config, recovery_bytes)
    };
    if recovery.windows != config.recovery_pending {
        return Err("synthetic recovery replay did not complete all pending windows".into());
    }
    let seconds = result.elapsed.as_secs_f64();
    println!(
        "{}",
        json!({
            "schemaVersion": 1,
            "benchmark": "stream-capacity_synthetic_bounded_stream",
            "synthetic": true,
            "inputBytes": config.input_bytes,
            "windowBytes": config.window_bytes,
            "recordsPerWindow": config.records_per_window,
            "workers": config.workers,
            "concurrency": config.concurrency,
            "effectiveInFlightWindows": config.max_in_flight_windows.min(config.concurrency),
            "maxInFlightBytes": config.max_in_flight_bytes,
            "providerLatencyMs": config.provider_latency.as_millis(),
            "failureEveryWindows": config.fail_every,
            "windows": result.windows,
            "bytesProcessed": result.bytes,
            "recordsProcessed": result.windows.saturating_mul(config.records_per_window),
            "throughputBytesPerSecond": if seconds == 0.0 { 0.0 } else { result.bytes as f64 / seconds },
            "throughputWindowsPerSecond": if seconds == 0.0 { 0.0 } else { result.windows as f64 / seconds },
            "elapsedMs": result.elapsed.as_secs_f64() * 1000.0,
            "peakLogicalInFlightBytes": result.peak_in_flight_bytes,
            "peakInFlightWindows": result.peak_in_flight_windows,
            "backpressureWaits": result.backpressure_waits,
            "backpressureWaitMs": result.backpressure_wait.as_secs_f64() * 1000.0,
            "retries": result.retries,
            "maxWindowLagMs": result.max_lag.as_secs_f64() * 1000.0,
            "recoveryPendingWindows": config.recovery_pending,
            "recoveryReplayMs": recovery.elapsed.as_secs_f64() * 1000.0,
            "recoveryReplayCompletedWindows": recovery.windows,
            "memoryMeasure": "logical admitted payload bytes, not process RSS",
            "recoveryMeasure": "synthetic in-memory replay, not a durable-store restart",
        })
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::StreamCreditWorkload;
    use serde_json::json;

    #[test]
    fn stream_credit_lane_counts_pending_windows_and_validates_the_next_sequence() {
        let workload = StreamCreditWorkload::new(8).expect("stream credit workload");
        assert_eq!(
            workload.execute().expect("stream credit lane executes"),
            json!({
                "bytesInFlight": 8_192,
                "pendingWindows": 8,
                "nextSequenceValid": true
            })
        );
    }
}
