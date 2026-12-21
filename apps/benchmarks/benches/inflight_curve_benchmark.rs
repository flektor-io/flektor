//! PERF-21 WP3: admission and completion cost with executions held in flight, end to end.
//!
//! Each cell builds a fresh volatile-durable Host with per-organization quotas enabled, starts K
//! executions of a workflow that suspends on `wait_event` (they stay in flight for the one
//! organization), then times sequential admissions and completions of a one-node probe workflow
//! against that background. The seeding phase reports the admission time of each block of 1,000
//! held executions, so the slope of admission cost against in-flight count is visible during the
//! build-up as well.
//!
//! `FLEKTOR_BENCH_MAX_CONCURRENT` lowers the per-organization execution quota, which proves the
//! quota is enforced (starts beyond it fail). `FLEKTOR_BENCH_INFLIGHT` lists the K values (default `0,1000,10000`), `FLEKTOR_BENCH_PROBES` sets
//! the probes per cell (default 200), and `--output <path>` writes the JSON report.

use std::env;
use std::error::Error;
use std::fs;
use std::io::{Error as IoError, ErrorKind};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use flektor_contracts::domain::context::ExecutionRef;
use flektor_contracts::domain::workflow::{EventCatalog, EventSchema};
use flektor_contracts::ports::TenantQuotaLimits;
#[cfg(feature = "postgres-state")]
use flektor_contracts::ports::{FlowControlStorePort, SchedulerAdapter, StateStorePort, TimerPort};
use flektor_host::host::{FlektorRuntime, Host, HostBuilder, WorkflowSource};
#[cfg(feature = "postgres-state")]
use flektor_host::storage_postgres_implementation::{
    PostgresJobQueue, PostgresMembership, PostgresMigrator, PostgresOptions, PostgresScheduler,
    PostgresStateStore, PostgresStorage, PostgresTimer, PostgresTls, TlsMode,
};
#[cfg(feature = "postgres-state")]
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
#[cfg(feature = "postgres-state")]
use flektor_sdk::adapters::flow_control::StateBackedFlowControlStore;
use serde_json::{Value, json};
#[cfg(feature = "postgres-state")]
use std::sync::Arc;
use tokio::task::yield_now;

const WORKLOAD_REVISION: &str = "perf21-wp3-inflight-v1";
const EVENT_TYPE: &str = "benchmark.hold";
const HOLD_WORKFLOW: &str = "inflight-hold";
const PROBE_WORKFLOW: &str = "inflight-probe";
const SEED_BLOCK: usize = 1_000;
const SETTLE_TIMEOUT: Duration = Duration::from_secs(60);
const PROBE_TIMEOUT: Duration = Duration::from_secs(60);

type BenchResult<T> = Result<T, Box<dyn Error>>;

struct Percentiles;

impl Percentiles {
    fn at(sorted: &[f64], fraction: f64) -> f64 {
        if sorted.is_empty() {
            return 0.0;
        }
        let index = ((sorted.len() as f64 - 1.0) * fraction).round() as usize;
        sorted[index]
    }
}

struct Documents;

impl Documents {
    #[cfg(feature = "postgres-state")]
    fn timer_hold() -> Value {
        json!({
            "api_version": "1.0.0",
            "workflow": {"id": HOLD_WORKFLOW, "entry": ["hold"]},
            "nodes": [
                {"id": "hold", "operation": "delay", "input": {"durationMs": 3_600_000}},
                {"id": "finish", "operation": "end", "input": {"answer": 1}}
            ],
            "edges": [{"from": "hold", "to": "finish"}]
        })
    }

    fn hold() -> BenchResult<Value> {
        let mut catalog = EventCatalog::new("1");
        catalog.insert(EVENT_TYPE, EventSchema::new(json!({"type": "object"}))?)?;
        Ok(json!({
            "api_version": "1.0.0",
            "event_catalog": catalog.snapshot()?,
            "workflow": {"id": HOLD_WORKFLOW, "entry": ["hold"]},
            "nodes": [
                {
                    "id": "hold",
                    "operation": "wait_event",
                    "input": {
                        "eventName": EVENT_TYPE,
                        "correlationKey": "@execution.id",
                        "timeoutMs": 3_600_000,
                        "onTimeout": "fail"
                    }
                },
                {"id": "finish", "operation": "end", "input": {"answer": 1}}
            ],
            "edges": [{"from": "hold", "to": "finish"}]
        }))
    }

    fn probe() -> Value {
        json!({
            "api_version": "1.0.0",
            "workflow": {"id": PROBE_WORKFLOW, "entry": ["finish"]},
            "nodes": [{"id": "finish", "operation": "end", "input": {"answer": 1}}]
        })
    }
}

struct CellReport {
    in_flight: usize,
    seed_block_seconds: Vec<f64>,
    admission_micros: Vec<f64>,
    end_to_end_micros: Vec<f64>,
    probe_seconds: f64,
}

impl CellReport {
    fn to_json(&self) -> Value {
        let mut admission = self.admission_micros.clone();
        admission.sort_by(f64::total_cmp);
        let mut end_to_end = self.end_to_end_micros.clone();
        end_to_end.sort_by(f64::total_cmp);
        json!({
            "inFlight": self.in_flight,
            "seedBlockSeconds": self.seed_block_seconds,
            "probes": self.admission_micros.len(),
            "admissionMicrosP50": Percentiles::at(&admission, 0.5),
            "admissionMicrosP99": Percentiles::at(&admission, 0.99),
            "endToEndMicrosP50": Percentiles::at(&end_to_end, 0.5),
            "endToEndMicrosP99": Percentiles::at(&end_to_end, 0.99),
            "probesPerSecond": self.admission_micros.len() as f64 / self.probe_seconds,
        })
    }
}

#[cfg(feature = "postgres-state")]
const POSTGRES_DSN_HANDLE: &str = "perf21/postgres-dsn";

#[cfg(feature = "postgres-state")]
struct EnvironmentDsn(String);

#[cfg(feature = "postgres-state")]
impl SecretHandleResolver for EnvironmentDsn {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        if handle == POSTGRES_DSN_HANDLE {
            Ok(self.0.as_bytes().to_vec())
        } else {
            Err(OperatorError::new(
                "secret.not_found",
                "unknown benchmark handle",
            ))
        }
    }
}

struct Cell {
    runtime: FlektorRuntime,
    nonce: u128,
}

impl Cell {
    fn limits() -> BenchResult<TenantQuotaLimits> {
        Ok(TenantQuotaLimits {
            max_concurrent_executions: Some(Settings::max_concurrent()?),
            max_starts_per_minute: Some(100_000_000),
            max_concurrent_activations: Some(1_000_000),
        })
    }

    fn compose(host: Host, hold: &Value) -> BenchResult<Self> {
        let mut runtime = FlektorRuntime::from_host(host)?;
        runtime.register(WorkflowSource::Json(hold.to_string()))?;
        runtime.register(WorkflowSource::Json(Documents::probe().to_string()))?;
        runtime.serve()?;
        let nonce = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
        Ok(Self { runtime, nonce })
    }

    async fn for_store() -> BenchResult<Self> {
        match env::var("FLEKTOR_BENCH_STORE").as_deref() {
            Err(_) | Ok("volatile") => Self::volatile(),
            #[cfg(feature = "postgres-state")]
            Ok("postgres") => Self::postgres().await,
            Ok(_) => Err(
                "FLEKTOR_BENCH_STORE must be volatile, or postgres with the postgres-state feature"
                    .into(),
            ),
        }
    }

    fn volatile() -> BenchResult<Self> {
        let host = HostBuilder::in_memory()
            .tenant_quota_defaults(Self::limits()?)
            .builtins_all()
            .build()?;
        Self::compose(host, &Documents::hold()?)
    }

    #[cfg(feature = "postgres-state")]
    async fn postgres() -> BenchResult<Self> {
        let dsn = env::var("FLEKTOR_BENCH_POSTGRES_URL")
            .map_err(|_| "FLEKTOR_BENCH_POSTGRES_URL is required for the postgres store")?;
        let options = PostgresOptions::new(POSTGRES_DSN_HANDLE).with_tls(PostgresTls {
            mode: TlsMode::Disable,
            root_certificate: None,
            client_certificate: None,
            client_key: None,
        })?;
        let storage = PostgresStorage::connect(options, &EnvironmentDsn(dsn)).await?;
        PostgresMigrator::new(storage.pool().clone())
            .migrate()
            .await?;
        let queue = Arc::new(PostgresJobQueue::new(storage.clone()));
        let state: Arc<dyn StateStorePort> = Arc::new(PostgresStateStore::new(storage.clone()));
        let flow = Arc::new(StateBackedFlowControlStore::new(state));
        let membership = Arc::new(PostgresMembership::new(
            storage.clone(),
            Default::default(),
        )?);
        let scheduler = Arc::new(PostgresScheduler::new(storage.clone()));
        let host = HostBuilder::new()
            .builtins_all()
            .tenant_quota_defaults(Self::limits()?)
            .store(Arc::new(storage.clone()))
            .queue(queue.clone(), queue)
            .engine_membership_port(membership)
            .resource(Arc::new(storage.readiness_resource()))
            .port("flow_control", flow as Arc<dyn FlowControlStorePort>)?
            .port(
                "timer",
                Arc::new(PostgresTimer::new(storage.clone())) as Arc<dyn TimerPort>,
            )?
            .port("scheduler", scheduler as Arc<dyn SchedulerAdapter>)?
            .build()?;
        Self::compose(host, &Documents::timer_hold())
    }

    async fn start(&self, workflow: &str, sequence: usize) -> BenchResult<ExecutionRef> {
        let handle = self
            .runtime
            .start_durable(
                workflow,
                json!({"benchmarkRun": sequence, "cell": self.nonce.to_string()}),
                json!({}),
            )
            .await?;
        handle
            .execution
            .ok_or_else(|| IoError::other("durable start returned no execution").into())
    }

    async fn seed(&self, in_flight: usize) -> BenchResult<Vec<f64>> {
        let mut blocks = Vec::new();
        let mut started = Instant::now();
        let mut last = None;
        for index in 0..in_flight {
            last = Some(self.start(HOLD_WORKFLOW, index).await?);
            if (index + 1) % SEED_BLOCK == 0 {
                blocks.push(started.elapsed().as_secs_f64());
                started = Instant::now();
            }
        }
        if let Some(execution) = last {
            self.await_open_wait(&execution).await?;
        }
        Ok(blocks)
    }

    async fn await_open_wait(&self, execution: &ExecutionRef) -> BenchResult<()> {
        let deadline = Instant::now() + SETTLE_TIMEOUT;
        let reader = self.runtime.read_handle();
        loop {
            if !self.runtime.list_open_waits(execution).await?.is_empty() {
                return Ok(());
            }
            if let Some(view) = reader.load_execution(execution).await?
                && !view.status.is_terminal()
                && view
                    .nodes
                    .values()
                    .any(|node| node.status.as_str() == "waiting")
            {
                return Ok(());
            }
            if Instant::now() >= deadline {
                let summary = match reader.load_execution(execution).await? {
                    Some(view) => format!(
                        "{} {:?}",
                        view.status,
                        view.nodes
                            .iter()
                            .map(|(id, node)| format!("{id}:{}", node.status))
                            .collect::<Vec<_>>()
                    ),
                    None => "missing".to_owned(),
                };
                return Err(IoError::new(
                    ErrorKind::TimedOut,
                    format!("held execution never waited: {summary}"),
                )
                .into());
            }
            yield_now().await;
        }
    }

    async fn await_terminal(&self, execution: &ExecutionRef) -> BenchResult<()> {
        let deadline = Instant::now() + PROBE_TIMEOUT;
        let reader = self.runtime.read_handle();
        loop {
            if let Some(view) = reader.load_execution(execution).await?
                && view.status.is_terminal()
            {
                return if view.status.as_str() == "succeeded" {
                    Ok(())
                } else {
                    Err(IoError::other("probe execution did not succeed").into())
                };
            }
            if Instant::now() >= deadline {
                return Err(IoError::new(ErrorKind::TimedOut, "probe did not finish").into());
            }
            yield_now().await;
        }
    }

    async fn measure(&self, in_flight: usize, probes: usize) -> BenchResult<CellReport> {
        let seed_block_seconds = self.seed(in_flight).await?;
        let mut admission_micros = Vec::with_capacity(probes);
        let mut end_to_end_micros = Vec::with_capacity(probes);
        let window = Instant::now();
        for index in 0..probes {
            let started = Instant::now();
            let execution = self.start(PROBE_WORKFLOW, index).await?;
            admission_micros.push(started.elapsed().as_secs_f64() * 1e6);
            self.await_terminal(&execution).await?;
            end_to_end_micros.push(started.elapsed().as_secs_f64() * 1e6);
        }
        Ok(CellReport {
            in_flight,
            seed_block_seconds,
            admission_micros,
            end_to_end_micros,
            probe_seconds: window.elapsed().as_secs_f64(),
        })
    }
}

struct Settings;

impl Settings {
    fn in_flight() -> BenchResult<Vec<usize>> {
        match env::var("FLEKTOR_BENCH_INFLIGHT") {
            Ok(value) => value
                .split(',')
                .map(|part| part.trim().parse::<usize>().map_err(Into::into))
                .collect(),
            Err(_) => Ok(vec![0, 1_000, 10_000]),
        }
    }

    fn max_concurrent() -> BenchResult<u32> {
        match env::var("FLEKTOR_BENCH_MAX_CONCURRENT") {
            Ok(value) => Ok(value.parse()?),
            Err(_) => Ok(1_000_000),
        }
    }

    fn probes() -> BenchResult<usize> {
        match env::var("FLEKTOR_BENCH_PROBES") {
            Ok(value) => Ok(value.parse()?),
            Err(_) => Ok(200),
        }
    }

    fn output() -> Option<String> {
        env::args()
            .skip_while(|argument| argument != "--output")
            .nth(1)
    }
}

#[tokio::main]
async fn main() -> BenchResult<()> {
    let probes = Settings::probes()?;
    let mut cells = Vec::new();
    for in_flight in Settings::in_flight()? {
        let cell = Cell::for_store().await?;
        cells.push(cell.measure(in_flight, probes).await?.to_json());
    }
    let report = json!({
        "benchmark": "inflight_curve",
        "workloadRevision": WORKLOAD_REVISION,
        "store": env::var("FLEKTOR_BENCH_STORE").unwrap_or_else(|_| "volatile".into()),
        "tenantFlowControl": "enabled",
        "sourceCommit": env::var("FLEKTOR_BENCH_SOURCE_COMMIT").unwrap_or_default(),
        "cells": cells,
    });
    let text = serde_json::to_string_pretty(&report)?;
    match Settings::output() {
        Some(path) => fs::write(path, text)?,
        None => println!("{text}"),
    }
    Ok(())
}
