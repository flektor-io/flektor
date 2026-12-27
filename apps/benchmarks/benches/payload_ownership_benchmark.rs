use std::env;
use std::error::Error;
use std::fs;
use std::hint::black_box;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Instant;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use flektor_contracts::domain::state::{
    ExecutionView, FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

#[cfg(feature = "alloc-profile")]
mod allocation_profile;

#[cfg(feature = "alloc-profile")]
use allocation_profile::AllocationProfiler;

#[cfg(feature = "alloc-profile")]
use dhat::HeapStats;

const WORKLOAD_REVISION: &str = "payload-ownership-perf09-v1";
const VIEW_SIZES: [usize; 2] = [1_024, 65_536];
const JOURNAL_SIZES: [usize; 3] = [100, 10_000, 100_000];
const OUTPUT_COUNT: usize = 20;
const JOURNAL_OPAQUE_BYTES: usize = 1_024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Lane {
    ViewClone,
    JournalClone,
}

impl Lane {
    fn parse(value: &str) -> Result<Self, Box<dyn Error>> {
        match value {
            "view_clone" => Ok(Self::ViewClone),
            "journal_clone" => Ok(Self::JournalClone),
            _ => Err("unknown payload ownership lane; expected view_clone or journal_clone".into()),
        }
    }

    const fn name(self) -> &'static str {
        match self {
            Self::ViewClone => "view_clone",
            Self::JournalClone => "journal_clone",
        }
    }

    const fn sizes(self) -> &'static [usize] {
        match self {
            Self::ViewClone => &VIEW_SIZES,
            Self::JournalClone => &JOURNAL_SIZES,
        }
    }

    const fn size_unit(self) -> &'static str {
        match self {
            Self::ViewClone => "output_bytes",
            Self::JournalClone => "commands",
        }
    }
}

struct Workload {
    view: ExecutionView,
    expected_serialized: Vec<u8>,
    digest: String,
    payload_bytes: usize,
    counters: Value,
}

impl Workload {
    fn new(lane: Lane, size: usize) -> Result<Self, Box<dyn Error>> {
        if !lane.sizes().contains(&size) {
            return Err(format!("unsupported {} size {size}", lane.name()).into());
        }
        let mut raw = empty_view()?;
        let typed_journal_is_supported = supports_typed_journal()?;
        let (payload_bytes, digest_material, counters) = match lane {
            Lane::ViewClone => {
                let payload = "x".repeat(size);
                raw["event"] = json!({"request": "small-request"});
                raw["context"] = json!({"context": "small-context"});
                raw["config"] = json!({"config": "small-config"});
                let mut nodes = serde_json::Map::new();
                for index in 0..OUTPUT_COUNT {
                    let name = format!("node-{index}");
                    nodes.insert(
                        name.clone(),
                        json!({
                            "name": name,
                            "status": "succeeded",
                            "output": {"payload": payload},
                            "error": "",
                            "attempts": 1,
                            "started_at": "2026-11-24T12:00:00Z",
                            "finished_at": "2026-11-24T12:00:01Z"
                        }),
                    );
                }
                raw["nodes"] = Value::Object(nodes);
                (
                    OUTPUT_COUNT * size,
                    None,
                    json!({
                        "workflowNodes": OUTPUT_COUNT,
                        "outputs": OUTPUT_COUNT,
                        "outputBytesEach": size,
                        "outputsWithoutFutureConsumersAtCompletion": OUTPUT_COUNT - 1,
                        "responseOutputCount": 1,
                    }),
                )
            }
            Lane::JournalClone => {
                let commands = (0..size)
                    .map(|index| {
                        json!({
                            "index": index,
                            "command": {"command": "end"},
                            "fingerprint": {
                                "commandId": 14,
                                "name": "End",
                                "semanticPayloadSha256": vec![0_u8; 32]
                            }
                        })
                    })
                    .collect::<Vec<_>>();
                let opaque_state = vec![0x5a_u8; JOURNAL_OPAQUE_BYTES];
                let legacy_state = json!({
                    "__flektor_commands": commands,
                    "__flektor_notifications": [],
                    "__flektor_opaque_state": opaque_state,
                    "__flektor_observed_cursor": size
                });
                let typed_state = json!({
                    "commands": commands,
                    "notifications": [],
                    "opaqueState": STANDARD.encode(&opaque_state),
                    "observedCursor": size
                });
                if typed_journal_is_supported {
                    raw["workflowExtensionState"] = json!({"code": typed_state});
                } else {
                    raw["extensions_state"] = json!({"code": legacy_state});
                    raw["state"]["extensions"] = json!({"code": legacy_state});
                }
                let digest_material = json!({
                    "lane": lane.name(),
                    "commands": commands,
                    "notifications": [],
                    "opaqueStateBytes": opaque_state,
                    "observedCursor": size
                });
                let encoded_commands = serde_json::to_vec(&digest_material["commands"])?;
                (
                    encoded_commands.len() + JOURNAL_OPAQUE_BYTES,
                    Some(digest_material),
                    json!({
                        "journalEntries": size,
                        "opaqueStateBytes": JOURNAL_OPAQUE_BYTES,
                    }),
                )
            }
        };

        let view: ExecutionView = serde_json::from_value(raw)?;
        let expected_serialized = serde_json::to_vec(&view)?;
        let digest_material = digest_material
            .map(|value| serde_json::to_vec(&value))
            .transpose()?
            .unwrap_or_else(|| expected_serialized.clone());
        let digest = format!("sha256:{}", hex::encode(Sha256::digest(digest_material)));

        Ok(Self {
            view,
            expected_serialized,
            digest,
            payload_bytes,
            counters,
        })
    }

    fn validate_clone(&self) -> Result<(), Box<dyn Error>> {
        let cloned = black_box(self.view.clone());
        if serde_json::to_vec(&cloned)? != self.expected_serialized {
            return Err("cloned execution view changed serialized bytes".into());
        }
        Ok(())
    }
}

fn empty_view() -> Result<Value, Box<dyn Error>> {
    let snapshot = serde_json::to_value(FeatureDecisionSnapshot::empty())?;
    Ok(json!({
        "schema_version": 1,
        "execution": {"executionId": "perf09", "runId": "run-0"},
        "event": {},
        "context": {},
        "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
        "feature_decision_snapshot": snapshot,
        "state": {},
        "metadata": {
            "now": "2026-11-24T12:00:00Z",
            "featureDecisionCatalogDigest": FEATURE_DECISION_CATALOG_DIGEST,
            "featureDecisionSnapshot": snapshot
        },
        "status": "running",
        "revision": 1,
        "pending_invocations": {},
        "timeline": [],
        "nodes": {}
    }))
}

fn supports_typed_journal() -> Result<bool, Box<dyn Error>> {
    let mut probe = empty_view()?;
    probe["workflowExtensionState"] = json!({"probe": {"observedCursor": 0}});
    let view: ExecutionView = serde_json::from_value(probe)?;
    Ok(serde_json::to_value(view)?
        .get("workflowExtensionState")
        .is_some())
}

fn env_usize(name: &str, default: usize) -> usize {
    env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .filter(|value| *value > 0)
        .unwrap_or(default)
}

fn percentile(samples: &mut [u128], percent: usize) -> u128 {
    samples.sort_unstable();
    samples[((samples.len() - 1) * percent).div_ceil(100)]
}

fn benchmark_repo() -> PathBuf {
    env::var_os("FLEKTOR_BENCH_REPO")
        .map(PathBuf::from)
        .unwrap_or_else(|| env::current_dir().unwrap_or_else(|_| PathBuf::from(".")))
}

fn command_output(program: &str, args: &[&str]) -> Option<String> {
    if env::var("FLEKTOR_PROFILE_STEADY_STATE").as_deref() == Ok("1") {
        return None;
    }
    let output = Command::new(program)
        .args(args)
        .current_dir(benchmark_repo())
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let value = String::from_utf8(output.stdout).ok()?.trim().to_owned();
    (!value.is_empty()).then_some(value)
}

fn output_path() -> String {
    env::args()
        .skip_while(|argument| argument != "--output")
        .nth(1)
        .unwrap_or_else(|| "target/profiling/payload-ownership-results.json".into())
}

fn main() -> Result<(), Box<dyn Error>> {
    #[cfg(feature = "alloc-profile")]
    let _allocation_profiler = AllocationProfiler::start()?;

    let lane = Lane::parse(&env::var("FLEKTOR_BENCH_LANE").unwrap_or_default())?;
    let size = env_usize("FLEKTOR_BENCH_SIZE", lane.sizes()[0]);
    let warmup = env_usize("FLEKTOR_BENCH_WARMUP", 100);
    let iterations = env_usize("FLEKTOR_BENCH_ITERATIONS", 500);
    let workload = Workload::new(lane, size)?;
    #[cfg(feature = "alloc-profile")]
    let retained_heap_bytes = HeapStats::get().curr_bytes;

    for _ in 0..warmup {
        workload.validate_clone()?;
    }
    #[cfg(feature = "alloc-profile")]
    let allocation_before = HeapStats::get();

    let mut samples = Vec::with_capacity(iterations);
    for _ in 0..iterations {
        let started = Instant::now();
        let cloned = black_box(workload.view.clone());
        black_box(&cloned);
        samples.push(started.elapsed().as_nanos());
    }
    #[cfg(feature = "alloc-profile")]
    let allocation_after = HeapStats::get();
    let p50 = percentile(&mut samples, 50);
    let p95 = percentile(&mut samples, 95);
    let p99 = percentile(&mut samples, 99);
    let throughput = if p50 == 0 {
        Value::Null
    } else {
        json!(1_000_000_000.0 / p50 as f64)
    };
    let mut counters = workload.counters.clone();
    counters["serializedViewBytes"] = json!(workload.expected_serialized.len());
    counters["operations"] = json!(iterations);
    #[cfg(feature = "alloc-profile")]
    {
        counters["retainedHeapBytes"] = json!(retained_heap_bytes);
        counters["peakHeapBytes"] = json!(allocation_after.max_bytes);
        counters["dhatTotalBytes"] = json!(allocation_after.total_bytes);
        counters["dhatTotalBlocks"] = json!(allocation_after.total_blocks);
        counters["cloneAllocationBytes"] = json!(
            allocation_after
                .total_bytes
                .saturating_sub(allocation_before.total_bytes)
        );
        counters["cloneAllocationBlocks"] = json!(
            allocation_after
                .total_blocks
                .saturating_sub(allocation_before.total_blocks)
        );
    }
    let result = json!({
        "schemaVersion": 3,
        "benchmark": "payload-ownership",
        "workloadRevision": WORKLOAD_REVISION,
        "digest": workload.digest,
        "profile": env::var("FLEKTOR_BENCH_PROFILE").unwrap_or_else(|_| {
            if cfg!(debug_assertions) { "debug".into() } else { "release".into() }
        }),
        "featureSet": env::var("FLEKTOR_BENCH_FEATURES").unwrap_or_else(|_| "graph".into()),
        "rustc": command_output("rustc", &["--version"]),
        "targetTriple": command_output("rustc", &["-vV"]).and_then(|value| {
            value.lines().find_map(|line| line.strip_prefix("host: ")).map(str::to_owned)
        }),
        "git": {
            "commit": command_output("git", &["rev-parse", "HEAD"]),
            "dirty": command_output("git", &["status", "--porcelain"])
                .is_some_and(|status| !status.is_empty()),
        },
        "platform": {"os": env::consts::OS, "arch": env::consts::ARCH},
        "measurements": [{
            "lane": lane.name(),
            "size": size,
            "sizeUnit": lane.size_unit(),
            "p50Nanos": p50,
            "p95Nanos": p95,
            "p99Nanos": p99,
            "throughputCallsPerSecond": throughput,
            "payloadBytes": workload.payload_bytes,
            "outputBytes": workload.expected_serialized.len(),
            "warmupIterations": warmup,
            "measuredIterations": iterations,
            "cacheState": "warm",
            "counters": counters,
        }]
    });
    let output = output_path();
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
    use super::{Lane, OUTPUT_COUNT, Workload};

    #[test]
    fn view_clone_lane_contains_twenty_output_payloads() {
        let workload = Workload::new(Lane::ViewClone, 1_024).expect("view fixture");

        assert_eq!(workload.view.nodes.len(), OUTPUT_COUNT);
        assert_eq!(workload.payload_bytes, OUTPUT_COUNT * 1_024);
        assert_eq!(
            workload.counters["outputsWithoutFutureConsumersAtCompletion"],
            OUTPUT_COUNT - 1
        );
        workload
            .validate_clone()
            .expect("clone preserves serialized view");
    }

    #[test]
    fn journal_fixture_uses_the_current_typed_persisted_shape() {
        let workload = Workload::new(Lane::JournalClone, 100).expect("journal fixture");
        let encoded = serde_json::to_value(&workload.view).expect("view serializes");

        assert_eq!(
            encoded["workflowExtensionState"]["code"]["commands"]
                .as_array()
                .map(Vec::len),
            Some(100)
        );
        assert!(encoded["extensions_state"].is_null());
        workload
            .validate_clone()
            .expect("clone preserves serialized view");
    }
}
