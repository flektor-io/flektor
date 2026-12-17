//! PERF-20: contention and write size of per-organization tenant flow-control state.
//!
//! N concurrent workers admit and release executions of one organization through
//! `StateBackedFlowControlStore`, with K executions already in flight. A counting `StateStorePort`
//! decorator reports attempts and conflicts per update without changing the store under test, and
//! samples the encoded size of one in every 32 mutations.
//!
//! Each cell seeds the K executions as a tenant record in the single-entry layout that preceded
//! PERF-20 WP2, then runs one admission and release before the timed window. Code with the split
//! layout migrates the record during that warm-up, so both layouts start each cell from the same
//! state.
//!
//! The volatile state store is the default. With the `postgres-state` feature,
//! `FLEKTOR_BENCH_STATE=postgres` runs the same matrix against `PostgresStateStore`, connecting
//! through the DSN in `FLEKTOR_BENCH_POSTGRES_URL`. Each cell uses its own organization, so cells
//! never share a tenant record.

use std::collections::BTreeMap;
use std::env;
use std::error::Error;
use std::fs;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::{DateTime, TimeZone, Utc};
use flektor_contracts::domain::context::{ExecutionRef, NodeContext};
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::state::{
    HydratedState, NamespaceStateScope, StateCommit, StateEntry, StateHydration, StateKey,
    StateKeyPage, StateLookup, StateMutation, StateOperation, StateScope, StateTouched,
};
use flektor_contracts::ports::{FlowControlStorePort, TenantQuotaLimits};
#[cfg(feature = "postgres-state")]
use flektor_host::storage_postgres_implementation::{
    PostgresMigrator, PostgresOptions, PostgresStateStore, PostgresStorage, PostgresTls, TlsMode,
};
#[cfg(feature = "postgres-state")]
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use flektor_runtime::internal::VolatileStateStore;
use flektor_sdk::adapters::StateStorePort;
use flektor_sdk::adapters::flow_control::StateBackedFlowControlStore;
use hex::encode;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use tokio::runtime::Builder;
use tokio::spawn;

const WORKLOAD_REVISION: &str = "perf20-tenant-record-v2";
const TENANT_NAMESPACE: &str = "flektor.flow_control";
const TENANT_ENVIRONMENT: &str = "__tenant_quotas";
const SIZE_SAMPLE_EVERY: u64 = 32;
const ORGANIZATION_PREFIX: &str = "perf20-org";
#[cfg(feature = "postgres-state")]
const POSTGRES_DSN_HANDLE: &str = "perf20/postgres-dsn";
const DEFAULT_WORKERS: [usize; 4] = [1, 4, 16, 64];
const DEFAULT_IN_FLIGHT: [usize; 3] = [0, 1_000, 10_000];
const FIXED_TIME_SECONDS: i64 = 1_700_000_000;

fn fixed_now() -> DateTime<Utc> {
    Utc.timestamp_opt(FIXED_TIME_SECONDS, 0)
        .single()
        .unwrap_or_default()
}

struct CountingState {
    inner: Arc<dyn StateStorePort>,
    applies: AtomicU64,
    conflicts: AtomicU64,
    sampled_mutations: AtomicU64,
    sampled_bytes: AtomicU64,
}

/// Counters read before and after a timed cell.
#[derive(Clone, Copy)]
struct Counts {
    applies: u64,
    conflicts: u64,
    sampled_mutations: u64,
    sampled_bytes: u64,
}

impl CountingState {
    fn new(inner: Arc<dyn StateStorePort>) -> Self {
        Self {
            inner,
            applies: AtomicU64::new(0),
            conflicts: AtomicU64::new(0),
            sampled_mutations: AtomicU64::new(0),
            sampled_bytes: AtomicU64::new(0),
        }
    }

    fn counts(&self) -> Counts {
        Counts {
            applies: self.applies.load(Ordering::Relaxed),
            conflicts: self.conflicts.load(Ordering::Relaxed),
            sampled_mutations: self.sampled_mutations.load(Ordering::Relaxed),
            sampled_bytes: self.sampled_bytes.load(Ordering::Relaxed),
        }
    }

    fn sample(&self, mutation: &StateMutation) {
        let apply = self.applies.fetch_add(1, Ordering::Relaxed);
        if apply.is_multiple_of(SIZE_SAMPLE_EVERY) {
            self.sampled_mutations.fetch_add(1, Ordering::Relaxed);
            self.sampled_bytes
                .fetch_add(Self::encoded_bytes(mutation), Ordering::Relaxed);
        }
    }

    fn observe<T>(&self, result: &Result<T, CoreError>) {
        if matches!(
            result,
            Err(CoreError::ExecutionConflict | CoreError::StateConflict { .. })
        ) {
            self.conflicts.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn encoded_bytes(mutation: &StateMutation) -> u64 {
        mutation
            .operations
            .iter()
            .map(|operation| match operation {
                StateOperation::Set { value, .. } => {
                    serde_json::to_vec(value).map_or(0, |bytes| bytes.len())
                }
                _ => 0,
            })
            .sum::<usize>() as u64
    }
}

#[async_trait]
impl StateStorePort for CountingState {
    async fn load_state(
        &self,
        ctx: &NodeContext,
        scope: &StateScope,
        hydration: StateHydration,
    ) -> Result<HydratedState, CoreError> {
        self.inner.load_state(ctx, scope, hydration).await
    }

    async fn fetch(
        &self,
        ctx: &NodeContext,
        scope: &StateScope,
        key: &StateKey,
        revision: i64,
    ) -> Result<StateLookup, CoreError> {
        self.inner.fetch(ctx, scope, key, revision).await
    }

    async fn get(
        &self,
        ctx: &NodeContext,
        scope: &StateScope,
        key: &StateKey,
    ) -> Result<StateLookup, CoreError> {
        self.inner.get(ctx, scope, key).await
    }

    async fn get_many(
        &self,
        ctx: &NodeContext,
        scope: &StateScope,
        keys: &[StateKey],
    ) -> Result<BTreeMap<StateKey, StateEntry>, CoreError> {
        self.inner.get_many(ctx, scope, keys).await
    }

    async fn list_keys(
        &self,
        ctx: &NodeContext,
        scope: &StateScope,
        after: Option<&StateKey>,
        limit: usize,
    ) -> Result<StateKeyPage, CoreError> {
        self.inner.list_keys(ctx, scope, after, limit).await
    }

    async fn apply(
        &self,
        ctx: &NodeContext,
        mutation: StateMutation,
    ) -> Result<StateCommit, CoreError> {
        self.sample(&mutation);
        let result = self.inner.apply(ctx, mutation).await;
        self.observe(&result);
        result
    }

    async fn apply_touched(
        &self,
        ctx: &NodeContext,
        mutation: StateMutation,
    ) -> Result<StateTouched, CoreError> {
        self.sample(&mutation);
        let result = self.inner.apply_touched(ctx, mutation).await;
        self.observe(&result);
        result
    }
}

/// Resolves the benchmark's single PostgreSQL DSN handle from the environment.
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

/// The state store behind every cell: a fresh volatile store, or one shared PostgreSQL store.
enum Backend {
    Volatile,
    #[cfg(feature = "postgres-state")]
    Postgres(Arc<dyn StateStorePort>),
}

impl Backend {
    async fn from_environment() -> Result<Self, Box<dyn Error>> {
        match env::var("FLEKTOR_BENCH_STATE").as_deref() {
            Err(_) | Ok("volatile") => Ok(Self::Volatile),
            #[cfg(feature = "postgres-state")]
            Ok("postgres") => Self::postgres().await,
            Ok(_) => Err(
                "FLEKTOR_BENCH_STATE must be volatile, or postgres with the postgres-state feature"
                    .into(),
            ),
        }
    }

    #[cfg(feature = "postgres-state")]
    async fn postgres() -> Result<Self, Box<dyn Error>> {
        let dsn = env::var("FLEKTOR_BENCH_POSTGRES_URL")
            .map_err(|_| "FLEKTOR_BENCH_POSTGRES_URL is required for the postgres backend")?;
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
        Ok(Self::Postgres(Arc::new(PostgresStateStore::new(storage))))
    }

    fn name(&self) -> &'static str {
        match self {
            Self::Volatile => "volatile",
            #[cfg(feature = "postgres-state")]
            Self::Postgres(_) => "postgres",
        }
    }

    fn store(&self) -> Arc<dyn StateStorePort> {
        match self {
            Self::Volatile => VolatileStateStore::new(),
            #[cfg(feature = "postgres-state")]
            Self::Postgres(store) => Arc::clone(store),
        }
    }
}

struct Cell {
    state: Arc<CountingState>,
    store: Arc<StateBackedFlowControlStore>,
    context: NodeContext,
    organization: String,
}

impl Cell {
    async fn seeded(
        backend: &Backend,
        organization: String,
        in_flight: usize,
    ) -> Result<Self, Box<dyn Error>> {
        let state = Arc::new(CountingState::new(backend.store()));
        let port: Arc<dyn StateStorePort> = state.clone();
        let store = Arc::new(StateBackedFlowControlStore::new(port));
        let context = NodeContext::new();
        let cell = Self {
            state,
            store,
            context,
            organization,
        };
        if in_flight > 0 {
            cell.seed(in_flight).await?;
        }
        cell.warm_up().await?;
        Ok(cell)
    }

    /// Writes K in-flight executions as one tenant record in the single-entry layout.
    async fn seed(&self, in_flight: usize) -> Result<(), Box<dyn Error>> {
        let mut executions = Map::new();
        for index in 0..in_flight {
            let execution = ExecutionRef::new(format!("seed-{index}"), "run-0")?;
            executions.insert(
                execution.canonical(),
                json!({"execution": execution, "started_at": fixed_now()}),
            );
        }
        let scope = StateScope::Namespace(NamespaceStateScope {
            namespace: self.organization.clone(),
            environment: TENANT_ENVIRONMENT.into(),
            name: TENANT_NAMESPACE.into(),
        });
        let key = StateKey::extension(
            TENANT_NAMESPACE,
            encode(Sha256::digest(self.organization.as_bytes())),
        )?;
        self.state
            .apply(
                &self.context,
                StateMutation {
                    scope,
                    operations: vec![StateOperation::Set {
                        key,
                        value: json!({"executions": executions}),
                        expected_revision: Some(0),
                    }],
                    fencing_token: None,
                },
            )
            .await?;
        Ok(())
    }

    /// Admits and releases one execution so that a split layout migrates the seeded record.
    async fn warm_up(&self) -> Result<(), Box<dyn Error>> {
        let execution = ExecutionRef::new("warm-up", "run-0")?;
        self.store
            .admit_tenant_execution(
                &self.context,
                &self.organization,
                &execution,
                &TenantQuotaLimits::default(),
                fixed_now(),
            )
            .await?;
        self.store
            .release_tenant_execution(
                &self.context,
                &self.organization,
                &execution,
                true,
                fixed_now(),
            )
            .await?;
        Ok(())
    }

    async fn run(&self, workers: usize, duration: Duration) -> Result<Value, Box<dyn Error>> {
        let before = self.state.counts();
        let stop = Arc::new(AtomicBool::new(false));
        let updates = Arc::new(AtomicU64::new(0));
        let exhausted = Arc::new(AtomicU64::new(0));
        let started = Instant::now();
        let mut tasks = Vec::with_capacity(workers);
        for worker in 0..workers {
            let store = Arc::clone(&self.store);
            let context = self.context.clone();
            let organization = self.organization.clone();
            let stop = Arc::clone(&stop);
            let updates = Arc::clone(&updates);
            let exhausted = Arc::clone(&exhausted);
            tasks.push(spawn(async move {
                let mut sequence = 0_u64;
                while !stop.load(Ordering::Relaxed) {
                    let execution =
                        ExecutionRef::new(format!("worker-{worker}-{sequence}"), "run-0")?;
                    sequence += 1;
                    match store
                        .admit_tenant_execution(
                            &context,
                            &organization,
                            &execution,
                            &TenantQuotaLimits::default(),
                            fixed_now(),
                        )
                        .await
                    {
                        Ok(_) => updates.fetch_add(1, Ordering::Relaxed),
                        Err(CoreError::ExecutionConflict) => {
                            exhausted.fetch_add(1, Ordering::Relaxed);
                            continue;
                        }
                        Err(error) => return Err(Box::new(error) as Box<dyn Error + Send + Sync>),
                    };
                    loop {
                        match store
                            .release_tenant_execution(
                                &context,
                                &organization,
                                &execution,
                                true,
                                fixed_now(),
                            )
                            .await
                        {
                            Ok(()) => {
                                updates.fetch_add(1, Ordering::Relaxed);
                                break;
                            }
                            Err(CoreError::ExecutionConflict) => {
                                exhausted.fetch_add(1, Ordering::Relaxed);
                            }
                            Err(error) => {
                                return Err(Box::new(error) as Box<dyn Error + Send + Sync>);
                            }
                        }
                    }
                }
                Ok(())
            }));
        }
        // An OS thread ends the cell: workers whose updates never wait on the store or a backoff
        // never yield, so the Tokio timer driver would not fire a runtime sleep.
        let timer = {
            let stop = Arc::clone(&stop);
            thread::spawn(move || {
                thread::sleep(duration);
                stop.store(true, Ordering::Relaxed);
            })
        };
        for task in tasks {
            task.await?.map_err(|error| -> Box<dyn Error> { error })?;
        }
        timer.join().map_err(|_| "cell timer thread panicked")?;
        let elapsed = started.elapsed().as_secs_f64();
        let after = self.state.counts();
        let updates = updates.load(Ordering::Relaxed);
        let attempts = after.applies - before.applies;
        let conflicts = after.conflicts - before.conflicts;
        let sampled_mutations = after.sampled_mutations - before.sampled_mutations;
        let sampled_bytes = after.sampled_bytes - before.sampled_bytes;
        let bytes_per_attempt = if sampled_mutations == 0 {
            0.0
        } else {
            sampled_bytes as f64 / sampled_mutations as f64
        };
        let per_update = |value: u64| {
            if updates == 0 {
                0.0
            } else {
                value as f64 / updates as f64
            }
        };
        Ok(json!({
            "workers": workers,
            "updates": updates,
            "seconds": elapsed,
            "updatesPerSecond": updates as f64 / elapsed,
            "attempts": attempts,
            "attemptsPerUpdate": per_update(attempts),
            "conflicts": conflicts,
            "conflictsPerUpdate": per_update(conflicts),
            "exhaustedRetries": exhausted.load(Ordering::Relaxed),
            "encodedBytesPerAttempt": bytes_per_attempt,
            "encodedBytesPerUpdate": bytes_per_attempt * per_update(attempts),
        }))
    }
}

fn parse_list(name: &str, default: &[usize]) -> Result<Vec<usize>, Box<dyn Error>> {
    match env::var(name) {
        Ok(value) => value
            .split(',')
            .map(|item| item.trim().parse::<usize>().map_err(Into::into))
            .collect(),
        Err(_) => Ok(default.to_vec()),
    }
}

fn main() -> Result<(), Box<dyn Error>> {
    let workers = parse_list("FLEKTOR_BENCH_WORKERS", &DEFAULT_WORKERS)?;
    let in_flight = parse_list("FLEKTOR_BENCH_IN_FLIGHT", &DEFAULT_IN_FLIGHT)?;
    let seconds = env::var("FLEKTOR_BENCH_SECONDS")
        .ok()
        .map(|value| value.parse::<u64>())
        .transpose()?
        .unwrap_or(5);
    let threads = env::var("FLEKTOR_BENCH_THREADS")
        .ok()
        .map(|value| value.parse::<usize>())
        .transpose()?
        .unwrap_or(4);
    let output = env::var("FLEKTOR_BENCH_OUTPUT").ok();
    let runtime = Builder::new_multi_thread()
        .worker_threads(threads)
        .enable_all()
        .build()?;
    let backend = runtime.block_on(Backend::from_environment())?;
    let run_id = Utc::now().timestamp_millis();
    let mut cells = Vec::new();
    for &size in &in_flight {
        for &count in &workers {
            let organization = format!("{ORGANIZATION_PREFIX}-{run_id}-{size}-{count}");
            let result = runtime.block_on(async {
                let cell = Cell::seeded(&backend, organization, size).await?;
                cell.run(count, Duration::from_secs(seconds)).await
            })?;
            let mut result = result;
            result["inFlight"] = json!(size);
            eprintln!("{result}");
            cells.push(result);
        }
    }
    let report = json!({
        "benchmark": "tenant_flow_control",
        "workloadRevision": WORKLOAD_REVISION,
        "stateBackend": backend.name(),
        "runtimeThreads": threads,
        "secondsPerCell": seconds,
        "cells": cells,
    });
    let text = serde_json::to_string_pretty(&report)?;
    match output {
        Some(path) => fs::write(path, text)?,
        None => println!("{text}"),
    }
    Ok(())
}
