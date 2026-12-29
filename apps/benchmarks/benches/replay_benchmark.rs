use std::env;
use std::env::var;
use std::error::Error;
use std::fs;
use std::hint::black_box;
use std::io::Error as IoError;
use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

use flektor_contracts::domain::state::{FeatureDecisionCatalogDigest, FeatureDecisionSnapshot};
use flektor_sdk::adapters::replay::{
    ExecutionReplay, REPLAY_SCHEMA_VERSION, ReplayEvent, ReplayEventInput, ReplayExecutionRef,
    ReplayHeader, ReplayState,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

#[cfg(feature = "alloc-profile")]
mod allocation_profile;

#[cfg(feature = "alloc-profile")]
use allocation_profile::AllocationProfiler;

const WORKLOAD_REVISION: &str = "replay-persistence-perf00-v3";
const REPLAY_APPEND_SIZES: [usize; 3] = [50, 200, 800];
const REPLAY_STATE_SIZES: [usize; 3] = [10, 100, 1_000];
const REPLAY_STATE_EVENT_COUNT: usize = 1_000;

fn env_usize(name: &str, default: usize) -> usize {
    env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .filter(|value| *value > 0)
        .unwrap_or(default)
}

fn selected_lane(lane: &str) -> bool {
    var("FLEKTOR_BENCH_LANE")
        .map(|selected| selected == lane)
        .unwrap_or(true)
}

fn selected_event_count(event_count: usize) -> bool {
    var("FLEKTOR_BENCH_EVENT_COUNT")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .is_none_or(|selected| selected == event_count)
}

fn selected_size(size: usize) -> bool {
    var("FLEKTOR_BENCH_SIZE")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .is_none_or(|selected| selected == size)
}

fn replay_header() -> ReplayHeader {
    ReplayHeader {
        schema_version: REPLAY_SCHEMA_VERSION,
        engine_semantics: "1.0.0".into(),
        execution: ReplayExecutionRef {
            execution_id: "benchmark-execution".into(),
            run_id: "benchmark-run".into(),
        },
        generation: 1,
        feature_decision_catalog_digest: FeatureDecisionCatalogDigest::current(),
        feature_decision_snapshot: FeatureDecisionSnapshot::empty(),
        random_seed: Some(7),
        definition_hash: "sha256:definition".into(),
        runtime_profile: None,
        source: "profiling".into(),
    }
}

fn report_profile_progress(lane: &str, operations: usize, last_report: &mut Option<Instant>) {
    if last_report.is_some_and(|reported| reported.elapsed() < Duration::from_secs(10)) {
        return;
    }
    let progress = format!("PROFILE_PROGRESS lane={lane} operations={operations}\n");
    if let Ok(path) = env::var("FLEKTOR_PROFILE_HEARTBEAT_PATH") {
        let _ = fs::write(path, &progress);
    }
    eprint!("{progress}");
    *last_report = Some(Instant::now());
}

fn percentile(samples: &mut [u128], percentile: usize) -> u128 {
    samples.sort_unstable();
    samples[((samples.len() - 1) * percentile).div_ceil(100)]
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

#[expect(
    clippy::expect_used,
    reason = "This benchmark uses fixed local workload inputs; failure indicates a defect in its benchmark fixture."
)]
fn fixture(event_count: usize) -> ExecutionReplay {
    let header = replay_header();
    let execution = header.execution.clone();
    let mut state = ReplayState {
        status: "running".into(),
        ..Default::default()
    };
    let mut replay = ExecutionReplay::new(header, state.clone()).expect("replay header");
    for sequence in 0..event_count {
        let mut after = state.clone();
        after.state.insert("lastValue".into(), json!(sequence));
        after.metadata.insert("sequence".into(), json!(sequence));
        let event = ReplayEvent::from_states(ReplayEventInput {
            sequence: sequence as u64,
            transition_id: format!("transition-{sequence}"),
            execution: execution.clone(),
            generation: 1,
            node: Some(format!("node-{sequence}")),
            kind: "node.completed".into(),
            at: format!("2026-09-11T00:00:{:02}Z", sequence % 60),
            before: &state,
            after: &after,
        });
        replay.events.push(event);
        state = after;
    }
    replay
}

#[expect(
    clippy::expect_used,
    reason = "This benchmark uses fixed local workload inputs; failure indicates a defect in its benchmark fixture."
)]
fn state_size_fixture(event_count: usize, state_entries: usize) -> ExecutionReplay {
    let header = replay_header();
    let execution = header.execution.clone();
    let mut state = ReplayState {
        status: "running".into(),
        ..Default::default()
    };
    let mut replay = ExecutionReplay::new(header, state.clone()).expect("replay header");
    for sequence in 0..event_count {
        let mut after = state.clone();
        if sequence < state_entries {
            after
                .state
                .insert(format!("value-{sequence}"), json!(sequence));
        } else {
            after.metadata.insert("sequence".into(), json!(sequence));
        }
        replay
            .events
            .push(ReplayEvent::from_states(ReplayEventInput {
                sequence: sequence as u64,
                transition_id: format!("transition-{sequence}"),
                execution: execution.clone(),
                generation: 1,
                node: Some(format!("node-{sequence}")),
                kind: "node.completed".into(),
                at: format!("2026-09-11T00:00:{:02}Z", sequence % 60),
                before: &state,
                after: &after,
            }));
        state = after;
    }
    replay
}

#[expect(
    clippy::expect_used,
    reason = "This benchmark uses fixed local workload inputs; failure indicates a defect in its benchmark fixture."
)]
fn append_fixture(event_count: usize) -> (ExecutionReplay, Vec<ReplayEvent>) {
    let source = fixture(event_count);
    let events = source.events.clone();
    let replay = ExecutionReplay::new(
        source.header,
        source.initial.expect("fixture has initial state"),
    )
    .expect("append replay header");
    (replay, events)
}

#[expect(
    clippy::expect_used,
    reason = "This benchmark uses fixed local workload inputs; failure indicates a defect in its benchmark fixture."
)]
fn append_from_fixture(
    event_count: usize,
) -> (ExecutionReplay, ReplayState, Vec<ReplayEvent>, ReplayState) {
    let source = fixture(event_count);
    let events = source.events.clone();
    let initial = source
        .initial
        .as_ref()
        .expect("append fixture has initial state")
        .clone();
    let expected = source
        .state_at(event_count as u64)
        .expect("append fixture has final state");
    let replay =
        ExecutionReplay::new(source.header, initial.clone()).expect("append replay header");
    (replay, initial, events, expected)
}

fn workload_digest(bytes: &[u8]) -> String {
    format!("sha256:{}", hex::encode(Sha256::digest(bytes)))
}

struct StateGrowthFixture {
    event_count: usize,
    journal_bytes: usize,
    snapshot_bytes: usize,
    replay_bytes: usize,
}

impl StateGrowthFixture {
    fn new(event_count: usize, replay: &ExecutionReplay) -> Result<Self, Box<dyn Error>> {
        replay.validate()?;
        let journal_bytes = serde_json::to_vec(&replay.events)?.len();
        let replay_bytes = serde_json::to_vec(&replay)?.len();
        let mut snapshot = ReplayState {
            status: "running".into(),
            ..ReplayState::default()
        };
        for sequence in 0..event_count {
            snapshot
                .state
                .insert(format!("value-{sequence}"), json!(sequence));
        }
        let snapshot_bytes = serde_json::to_vec(&snapshot)?.len();
        Ok(Self {
            event_count,
            journal_bytes,
            snapshot_bytes,
            replay_bytes,
        })
    }

    fn measurement(
        &self,
        replay: &ExecutionReplay,
        warmup: usize,
        iterations: usize,
    ) -> Result<Value, Box<dyn Error>> {
        let digest = workload_digest(&serde_json::to_vec(replay)?);
        let mut measurement = measure(
            "state_growth",
            &format!("state_growth_{}", self.event_count),
            self.replay_bytes,
            self.event_count,
            warmup,
            iterations,
            self.event_count,
            &digest,
            || {
                let is_valid = black_box(replay.validate()).is_ok();
                black_box(is_valid);
                self.event_count
            },
        );
        replay.validate()?;
        measurement["journalBytes"] = json!(self.journal_bytes);
        measurement["snapshotBytes"] = json!(self.snapshot_bytes);
        measurement["counters"]["journalBytes"] = json!(self.journal_bytes);
        measurement["counters"]["snapshotBytes"] = json!(self.snapshot_bytes);
        measurement["boundary"] = json!("in-process replay journal and reconstructed snapshot");
        Ok(measurement)
    }
}

#[expect(
    clippy::expect_used,
    reason = "This benchmark uses fixed local workload inputs; failure indicates a defect in its benchmark fixture."
)]
fn profile_lane(lane: &str, event_count: usize, duration: Duration) {
    let replay = fixture(event_count);
    let deadline = Instant::now() + duration;
    let mut last_report = None;
    let mut operations = 0usize;
    while Instant::now() < deadline {
        match lane {
            "replay_validate" => replay.validate().expect("replay validates"),
            "replay_cursor_forward" => {
                let mut cursor = replay.cursor().expect("replay cursor");
                while cursor.position() < event_count {
                    cursor.advance().expect("cursor advances");
                }
                black_box(cursor.position());
            }
            "replay_serialize" => {
                black_box(serde_json::to_vec(&replay).expect("replay serializes"));
            }
            _ => panic!("unsupported replay profiling lane: {lane}"),
        }
        operations += 1;
        if operations == 1 || operations.is_multiple_of(1024) {
            report_profile_progress(lane, operations, &mut last_report);
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "Each independent measurement label is emitted in the same benchmark record."
)]
fn measure<F>(
    lane: &str,
    payload: &str,
    payload_bytes: usize,
    event_count: usize,
    warmup: usize,
    iterations: usize,
    expected: usize,
    digest: &str,
    mut operation: F,
) -> Value
where
    F: FnMut() -> usize,
{
    let actual = operation();
    assert_eq!(actual, expected, "{lane} result before warmup");
    for _ in 0..warmup {
        let actual = operation();
        assert_eq!(actual, expected, "{lane} result during warmup");
        black_box(actual);
    }
    let mut samples = Vec::with_capacity(iterations);
    let mut output_bytes = 0usize;
    for _ in 0..iterations {
        let started = Instant::now();
        output_bytes = operation();
        assert_eq!(output_bytes, expected, "{lane} result during measurement");
        black_box(output_bytes);
        samples.push(started.elapsed().as_nanos());
    }
    let elapsed = samples.iter().copied().sum::<u128>();
    json!({
        "lane": lane,
        "payload": payload,
        "size": event_count,
        "payloadBytes": payload_bytes,
        "warmupIterations": warmup,
        "measuredIterations": iterations,
        "repeatedCalls": 1,
        "boundary": "in-process replay and persistence model",
        "cacheState": "prepared replay fixture; no external store or network",
        "p50Nanos": percentile(&mut samples, 50),
        "p95Nanos": percentile(&mut samples, 95),
        "p99Nanos": percentile(&mut samples, 99),
        "throughputCallsPerSecond": if elapsed == 0 {
            Value::Null
        } else {
            json!(iterations as f64 / (elapsed as f64 / 1_000_000_000.0))
        },
        "outputBytes": output_bytes,
        "expected": expected,
        "digest": digest,
        "providerIncluded": false,
        "startupIncluded": false,
        "counters": {"events": event_count, "timelineEntries": event_count},
    })
}

#[expect(
    clippy::expect_used,
    reason = "This benchmark uses fixed local workload inputs; failure indicates a defect in its benchmark fixture."
)]
fn measure_replay_append(
    event_count: usize,
    warmup: usize,
    iterations: usize,
) -> Result<Value, Box<dyn Error>> {
    let (base, events) = append_fixture(event_count);
    let event_bytes = serde_json::to_vec(&events)?;
    let digest = workload_digest(&event_bytes);
    let payload_bytes = event_bytes.len();

    let append_events = |mut replay: ExecutionReplay, events: Vec<ReplayEvent>| {
        for event in events {
            replay.append(event).expect("replay event appends");
        }
        replay
    };
    let initial = append_events(base.clone(), events.clone());
    if initial.events.len() != event_count {
        return Err(IoError::other("replay append fixture changed before warmup").into());
    }
    for _ in 0..warmup {
        let replay = append_events(base.clone(), events.clone());
        if replay.events.len() != event_count {
            return Err(IoError::other("replay append fixture changed during warmup").into());
        }
        black_box(replay.events.len());
    }
    let mut samples = Vec::with_capacity(iterations);
    for _ in 0..iterations {
        let replay = base.clone();
        let event_batch = events.clone();
        let started = Instant::now();
        let replay = append_events(replay, event_batch);
        let elapsed = started.elapsed().as_nanos();
        if replay.events.len() != event_count {
            return Err(IoError::other("replay append fixture changed during measurement").into());
        }
        black_box(replay.events.len());
        samples.push(elapsed);
    }
    let elapsed = samples.iter().copied().sum::<u128>();
    let mut measurement = json!({
        "lane": "replay_append",
        "payload": format!("events_{event_count}"),
        "size": event_count,
        "sizeUnit": "events",
        "payloadBytes": payload_bytes,
        "outputBytes": 0,
        "warmupIterations": warmup,
        "measuredIterations": iterations,
        "repeatedCalls": 1,
        "boundary": "in-process replay append operation",
        "cacheState": "empty replay header and append events prepared before each timed sample",
        "p50Nanos": percentile(&mut samples, 50),
        "p95Nanos": percentile(&mut samples, 95),
        "p99Nanos": percentile(&mut samples, 99),
        "throughputCallsPerSecond": if elapsed == 0 {
            Value::Null
        } else {
            json!(iterations as f64 / (elapsed as f64 / 1_000_000_000.0))
        },
        "expected": event_count,
        "digest": digest,
        "providerIncluded": false,
        "startupIncluded": false,
        "counters": {"events": event_count, "appends": event_count},
    });

    let replay = fixture(event_count);
    let expected = replay.events.len();
    let actual = append_events(base, events);
    actual.validate()?;
    if actual.events.len() != expected {
        return Err(IoError::other("replay append fixture changed").into());
    }
    measurement["expected"] = json!(expected);
    Ok(measurement)
}

#[expect(
    clippy::expect_used,
    reason = "This benchmark uses fixed local workload inputs; failure indicates a defect in its benchmark fixture."
)]
fn measure_replay_append_from(
    event_count: usize,
    warmup: usize,
    iterations: usize,
) -> Result<Value, Box<dyn Error>> {
    let (base, initial_state, events, expected_state) = append_from_fixture(event_count);
    let event_bytes = serde_json::to_vec(&events)?;
    let digest = workload_digest(&event_bytes);
    let payload_bytes = event_bytes.len();
    let append_events =
        |mut replay: ExecutionReplay, mut current: ReplayState, events: Vec<ReplayEvent>| {
            for event in events {
                replay
                    .append_from(&mut current, event)
                    .expect("replay event appends from current state");
            }
            (replay, current)
        };

    let (initial, initial_current) =
        append_events(base.clone(), initial_state.clone(), events.clone());
    if initial.events.len() != event_count || initial_current != expected_state {
        return Err(IoError::other("replay append_from fixture changed before warmup").into());
    }
    for _ in 0..warmup {
        let (replay, current) = append_events(base.clone(), initial_state.clone(), events.clone());
        if replay.events.len() != event_count || current != expected_state {
            return Err(IoError::other("replay append_from fixture changed during warmup").into());
        }
        black_box(replay.events.len());
    }
    let mut samples = Vec::with_capacity(iterations);
    for _ in 0..iterations {
        let replay = base.clone();
        let current = initial_state.clone();
        let event_batch = events.clone();
        let started = Instant::now();
        let (replay, current) = append_events(replay, current, event_batch);
        let elapsed = started.elapsed().as_nanos();
        if replay.events.len() != event_count || current != expected_state {
            return Err(
                IoError::other("replay append_from fixture changed during measurement").into(),
            );
        }
        black_box(replay.events.len());
        samples.push(elapsed);
    }
    let elapsed = samples.iter().copied().sum::<u128>();
    let mut measurement = json!({
        "lane": "replay_append_from",
        "payload": format!("events_{event_count}"),
        "size": event_count,
        "sizeUnit": "events",
        "payloadBytes": payload_bytes,
        "outputBytes": 0,
        "warmupIterations": warmup,
        "measuredIterations": iterations,
        "repeatedCalls": 1,
        "boundary": "in-process replay append_from operation",
        "cacheState": "empty replay header and current state prepared before each timed sample",
        "p50Nanos": percentile(&mut samples, 50),
        "p95Nanos": percentile(&mut samples, 95),
        "p99Nanos": percentile(&mut samples, 99),
        "throughputCallsPerSecond": if elapsed == 0 {
            Value::Null
        } else {
            json!(iterations as f64 / (elapsed as f64 / 1_000_000_000.0))
        },
        "expected": event_count,
        "digest": digest,
        "providerIncluded": false,
        "startupIncluded": false,
        "counters": {"events": event_count, "appends": event_count},
    });

    let mut replay = base;
    let mut current = initial_state;
    for event in events {
        replay.append_from(&mut current, event)?;
    }
    replay.validate()?;
    if replay.events.len() != event_count || current != expected_state {
        return Err(IoError::other("replay append_from fixture changed").into());
    }
    measurement["expected"] = json!(event_count);
    Ok(measurement)
}

#[expect(
    clippy::expect_used,
    reason = "This benchmark uses fixed local workload inputs; failure indicates a defect in its benchmark fixture."
)]
fn measure_replay_state_size(
    state_entries: usize,
    warmup: usize,
    iterations: usize,
) -> Result<Value, Box<dyn Error>> {
    let replay = state_size_fixture(REPLAY_STATE_EVENT_COUNT, state_entries);
    let bytes = serde_json::to_vec(&replay)?;
    let digest = workload_digest(&bytes);
    replay.validate()?;
    let expected =
        json!({"valid": true, "events": REPLAY_STATE_EVENT_COUNT, "stateEntries": state_entries});
    let mut measurement = measure(
        "replay_state_size",
        &format!("state_entries_{state_entries}"),
        bytes.len(),
        state_entries,
        warmup,
        iterations,
        state_entries,
        &digest,
        || {
            replay.validate().expect("state-size replay validates");
            state_entries
        },
    );
    let final_state = replay.state_at(replay.events.len() as u64)?;
    let actual = json!({"valid": true, "events": replay.events.len(), "stateEntries": final_state.state.len()});
    if actual != expected {
        return Err(IoError::other("replay state-size fixture changed").into());
    }
    measurement["expected"] = expected;
    measurement["counters"] =
        json!({"events": REPLAY_STATE_EVENT_COUNT, "stateEntries": state_entries});
    Ok(measurement)
}

#[expect(
    clippy::expect_used,
    reason = "This benchmark uses fixed local workload inputs; failure indicates a defect in its benchmark fixture."
)]
fn main() -> Result<(), Box<dyn Error>> {
    #[cfg(feature = "alloc-profile")]
    let _allocation_profiler = AllocationProfiler::start()?;

    let output = env::args()
        .skip_while(|arg| arg != "--output")
        .nth(1)
        .unwrap_or_else(|| "target/profiling/replay-results.json".into());
    let warmup = env_usize("FLEKTOR_BENCH_WARMUP", 3);
    let iterations = env_usize("FLEKTOR_BENCH_ITERATIONS", 5).min(20);
    if matches!(env::var("FLEKTOR_PROFILE_STEADY_STATE").as_deref(), Ok("1")) {
        let lane = env::var("FLEKTOR_BENCH_LANE").unwrap_or_default();
        let event_count = env_usize("FLEKTOR_BENCH_EVENT_COUNT", 1_000);
        let duration = Duration::from_secs(
            u64::try_from(env_usize("FLEKTOR_PROFILE_WORKLOAD_SECONDS", 90)).unwrap_or(90),
        );
        profile_lane(&lane, event_count, duration);
        return Ok(());
    }
    let mut measurements = Vec::new();
    if selected_lane("replay_append") {
        for size in REPLAY_APPEND_SIZES {
            if selected_size(size) {
                measurements.push(measure_replay_append(size, warmup, iterations)?);
            }
        }
    }
    if selected_lane("replay_append_from") {
        for size in REPLAY_APPEND_SIZES {
            if selected_size(size) {
                measurements.push(measure_replay_append_from(size, warmup, iterations)?);
            }
        }
    }
    if selected_lane("replay_state_size") {
        for size in REPLAY_STATE_SIZES {
            if selected_size(size) {
                measurements.push(measure_replay_state_size(size, warmup, iterations)?);
            }
        }
    }
    for event_count in [0usize, 10, 100, 1_000, 10_000] {
        if !selected_event_count(event_count) {
            continue;
        }
        if event_count == 10_000
            && !selected_lane("state_growth")
            && !selected_lane("replay_validate")
            && !selected_lane("replay_cursor_forward")
        {
            continue;
        }
        let replay = fixture(event_count);
        let replay_bytes = serde_json::to_vec(&replay).expect("replay serializes");
        let payload_bytes = replay_bytes.len();
        let digest = workload_digest(&replay_bytes);
        let sample_iterations = iterations;
        if selected_lane("state_growth") && event_count > 0 {
            let fixture = StateGrowthFixture::new(event_count, &replay)?;
            measurements.push(fixture.measurement(&replay, warmup, sample_iterations)?);
        }
        if selected_lane("replay_validate") {
            measurements.push(measure(
                "replay_validate",
                &format!("timeline_{event_count}"),
                payload_bytes,
                event_count,
                warmup,
                sample_iterations,
                event_count,
                &digest,
                || {
                    replay.validate().expect("replay validates");
                    event_count
                },
            ));
        }
        if selected_lane("replay_cursor_forward") {
            measurements.push(measure(
                "replay_cursor_forward",
                &format!("timeline_{event_count}"),
                payload_bytes,
                event_count,
                warmup,
                sample_iterations,
                event_count,
                &digest,
                || {
                    let mut cursor = replay.cursor().expect("replay cursor");
                    while cursor.position() < event_count {
                        cursor.advance().expect("cursor advances");
                    }
                    cursor.position()
                },
            ));
        }
        if event_count < 10_000 && selected_lane("replay_serialize") {
            measurements.push(measure(
                "replay_serialize",
                &format!("timeline_{event_count}"),
                payload_bytes,
                event_count,
                warmup,
                sample_iterations,
                payload_bytes,
                &digest,
                || {
                    serde_json::to_vec(&replay)
                        .expect("replay serializes")
                        .len()
                },
            ));
        }
    }
    let result = json!({
        "schemaVersion": 3,
        "benchmark": "replay-persistence",
        "workloadRevision": WORKLOAD_REVISION,
        "digest": measurements
            .first()
            .and_then(|measurement| measurement.get("digest"))
            .cloned()
            .unwrap_or_else(|| json!(workload_digest(WORKLOAD_REVISION.as_bytes()))),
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
        "boundary": "in-process replay and persistence model",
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
    use super::{measure, workload_digest};
    use crate::{
        REPLAY_APPEND_SIZES, REPLAY_STATE_EVENT_COUNT, REPLAY_STATE_SIZES, append_fixture,
        append_from_fixture, fixture, state_size_fixture,
    };
    use serde_json::{json, to_vec};

    #[test]
    fn fixture_has_requested_event_count() {
        assert_eq!(fixture(10).events.len(), 10);
        assert_eq!(fixture(100).events.len(), 100);
    }

    #[test]
    fn replay_append_lane_appends_each_prepared_event() {
        let (mut replay, events) = append_fixture(REPLAY_APPEND_SIZES[0]);
        for event in events {
            replay.append(event).expect("append lane event");
        }
        assert_eq!(replay.events.len(), REPLAY_APPEND_SIZES[0]);
        replay.validate().expect("appended replay validates");
    }

    #[test]
    fn replay_append_from_lane_appends_each_prepared_event() {
        let (mut replay, mut current, events, expected) =
            append_from_fixture(REPLAY_APPEND_SIZES[0]);
        for event in events {
            replay
                .append_from(&mut current, event)
                .expect("append from current state");
        }
        assert_eq!(replay.events.len(), REPLAY_APPEND_SIZES[0]);
        assert_eq!(
            replay.state_at(REPLAY_APPEND_SIZES[0] as u64).unwrap(),
            current
        );
        assert_eq!(current, expected);
        replay.validate().expect("appended replay validates");
    }

    #[test]
    fn replay_state_size_lane_validates_the_expected_state_map() {
        let state_entries = REPLAY_STATE_SIZES[0];
        let replay = state_size_fixture(REPLAY_STATE_EVENT_COUNT, state_entries);
        replay.validate().expect("state-size replay validates");
        assert_eq!(replay.events.len(), REPLAY_STATE_EVENT_COUNT);
        assert_eq!(
            replay
                .state_at(replay.events.len() as u64)
                .expect("replayed state")
                .state
                .len(),
            state_entries
        );
    }

    #[test]
    fn replay_validate_and_cursor_lanes_measure_ten_thousand_events() {
        // Arrange
        let event_count = 10_000;
        let replay = fixture(event_count);
        let bytes = to_vec(&replay).expect("replay serializes");
        let digest = workload_digest(&bytes);

        // Act
        let validate = measure(
            "replay_validate",
            "timeline_10000",
            bytes.len(),
            event_count,
            0,
            5,
            event_count,
            &digest,
            || {
                replay.validate().expect("replay validates");
                event_count
            },
        );
        let cursor = measure(
            "replay_cursor_forward",
            "timeline_10000",
            bytes.len(),
            event_count,
            0,
            5,
            event_count,
            &digest,
            || {
                let mut cursor = replay.cursor().expect("replay cursor");
                while cursor.position() < event_count {
                    cursor.advance().expect("cursor advances");
                }
                cursor.position()
            },
        );

        // Assert
        for measurement in [validate, cursor] {
            assert_eq!(measurement["size"], json!(event_count));
            assert_eq!(measurement["measuredIterations"], json!(5));
            assert_eq!(measurement["digest"], json!(digest));
        }
    }
}
