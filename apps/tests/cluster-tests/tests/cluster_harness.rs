#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]
#![recursion_limit = "256"]

use flektor_hosting_testkit::FixturePort;
use sqlx::postgres::PgPoolOptions as PostgresPgPoolOptions;
use std::borrow::Cow as BorrowCow;
use std::collections::BTreeSet;
use std::env::consts::ARCH as EnvConstsARCH;
use std::env::consts::OS as EnvConstsOS;
use std::env::var as EnvVar;
use std::fs;
use std::io::ErrorKind as IoErrorKind;
use std::io::Result as IoResult;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Command as ProcessCommand, Stdio};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
use std::thread::available_parallelism as ThreadAvailableParallelism;
use std::time::{Duration, Instant};
use testcontainers_modules::testcontainers::TestcontainersError as TestcontainersTestcontainersError;
use tokio::io::AsyncReadExt as IoAsyncReadExt;
use tokio::io::copy_bidirectional as IoCopyBidirectional;
use tokio::task::JoinSet as TaskJoinSet;
use tokio::task::yield_now as TaskYieldNow;
use tokio::time::Instant as TimeInstant;
use tokio::time::sleep as TimeSleep;
use tokio::time::sleep_until as TimeSleepUntil;

use chrono::Utc;
use flektor_contracts::domain::context::{ExecutionRef, NodeContext};
use flektor_contracts::ports::{
    FlowControlAdmission, FlowControlAdmissionRequest, FlowControlDirective, FlowControlStorePort,
};
use flektor_host::coordination_redis::{RedisControlPlane, RedisFlowControlStore, RedisOptions};
use flektor_host::storage_postgres_implementation::{
    PostgresOptions, PostgresStorage, PostgresTls, TlsMode,
};
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use serde_json::{Value, json};
use testcontainers_modules::{
    postgres::Postgres,
    redis::Redis,
    testcontainers::{
        ContainerAsync, ContainerRequest, Image, ImageExt,
        core::{ContainerPort, ContainerState, ExecCommand, WaitFor},
        runners::AsyncRunner,
    },
};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream, lookup_host};
use tokio::process::{Child, Command};
use tokio::sync::{Notify, watch};
use tokio::task::JoinHandle;
use tokio::time::timeout;

static NEXT_CLUSTER_ID: AtomicU64 = AtomicU64::new(1);

struct FixtureSecrets(String);

impl SecretHandleResolver for FixtureSecrets {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        if handle == "postgres/test-dsn" {
            Ok(self.0.as_bytes().to_vec())
        } else {
            Err(OperatorError::new(
                "secret.not_found",
                "unknown fixture handle",
            ))
        }
    }
}

#[derive(Default)]
struct FixtureEffectLedger {
    attempts: AtomicU64,
    effects: AtomicU64,
    keys: Mutex<BTreeSet<String>>,
    attempts_changed: Notify,
    hold_first_acknowledgement: AtomicBool,
    release_first_acknowledgement: Notify,
}

impl FixtureEffectLedger {
    fn apply(&self, effect_key: String, deduplicates: bool) -> bool {
        let attempt = self.attempts.fetch_add(1, Ordering::AcqRel);
        let applied = !deduplicates
            || self
                .keys
                .lock()
                .expect("effect ledger lock")
                .insert(effect_key);
        if applied {
            self.effects.fetch_add(1, Ordering::AcqRel);
        }
        self.attempts_changed.notify_one();
        attempt == 0
    }

    fn counts(&self) -> (u64, u64) {
        (
            self.attempts.load(Ordering::Acquire),
            self.effects.load(Ordering::Acquire),
        )
    }

    async fn wait_for_attempts(&self, minimum: u64) {
        timeout(KAFKA_FAILOVER_TIMEOUT, async {
            loop {
                let changed = self.attempts_changed.notified();
                if self.counts().0 >= minimum {
                    return;
                }
                changed.await;
            }
        })
        .await
        .expect("destination receives the retried effect");
    }
}

struct FixtureEffectDestination {
    address: SocketAddr,
    deduplicating: Arc<FixtureEffectLedger>,
    non_deduplicating: Arc<FixtureEffectLedger>,
    task: JoinHandle<()>,
}

impl FixtureEffectDestination {
    async fn start() -> Result<Self, String> {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .map_err(|error| format!("effect destination fixture could not start: {error}"))?;
        let address = listener
            .local_addr()
            .map_err(|_| "effect destination address is unavailable".to_owned())?;
        let deduplicating = Arc::new(FixtureEffectLedger::default());
        let non_deduplicating = Arc::new(FixtureEffectLedger::default());
        let deduplicating_ledger = Arc::clone(&deduplicating);
        let non_deduplicating_ledger = Arc::clone(&non_deduplicating);
        let task = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let deduplicating_ledger = Arc::clone(&deduplicating_ledger);
                let non_deduplicating_ledger = Arc::clone(&non_deduplicating_ledger);
                tokio::spawn(async move {
                    let mut line = String::new();
                    if BufReader::new(&mut stream)
                        .read_line(&mut line)
                        .await
                        .is_err()
                    {
                        return;
                    }
                    let Ok(request) = serde_json::from_str::<Value>(&line) else {
                        return;
                    };
                    let Some(destination) = request["destination"].as_str() else {
                        return;
                    };
                    let Some(effect_key) = request["effectKey"].as_str() else {
                        return;
                    };
                    let (ledger, deduplicates) = match destination {
                        "fixture/deduplicating" => (deduplicating_ledger, true),
                        "fixture/non-deduplicating" => (non_deduplicating_ledger, false),
                        _ => return,
                    };
                    let hold_first = ledger.hold_first_acknowledgement.load(Ordering::Acquire);
                    let first_attempt = ledger.apply(effect_key.to_owned(), deduplicates);
                    if first_attempt && hold_first {
                        ledger.release_first_acknowledgement.notified().await;
                    }
                    if !first_attempt || hold_first {
                        let _ = stream.write_all(b"ACK\n").await;
                    }
                });
            }
        });
        Ok(Self {
            address,
            deduplicating,
            non_deduplicating,
            task,
        })
    }

    fn counts(&self, deduplicates: bool) -> (u64, u64) {
        if deduplicates {
            self.deduplicating.counts()
        } else {
            self.non_deduplicating.counts()
        }
    }

    /// Applies the first effect and keeps its acknowledgement until the test releases it.
    fn hold_first_acknowledgement(&self) {
        self.deduplicating
            .hold_first_acknowledgement
            .store(true, Ordering::Release);
    }

    fn release_first_acknowledgement(&self) {
        self.deduplicating
            .release_first_acknowledgement
            .notify_one();
    }

    async fn wait_for_attempts(&self, deduplicates: bool, minimum: u64) {
        if deduplicates {
            self.deduplicating.wait_for_attempts(minimum).await;
        } else {
            self.non_deduplicating.wait_for_attempts(minimum).await;
        }
    }
}

impl Drop for FixtureEffectDestination {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Kafka reassigns the partition of an unreachable consumer only after its 45-second session timeout.
const KAFKA_FAILOVER_TIMEOUT: Duration = Duration::from_secs(70);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ProxyMode {
    Pass,
    Drop,
    Delay,
    Reset,
}

#[derive(Clone, Copy)]
enum Dependency {
    Postgres,
    Kafka,
    Redis,
}

struct FaultProxy {
    address: SocketAddr,
    mode: watch::Sender<ProxyMode>,
    target: watch::Sender<Option<SocketAddr>>,
    delay_observed: Arc<Notify>,
    task: JoinHandle<()>,
}

impl FaultProxy {
    async fn start(target: SocketAddr) -> IoResult<Self> {
        let proxy = Self::start_pending().await?;
        proxy.set_target(target);
        Ok(proxy)
    }

    async fn start_pending() -> IoResult<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let (mode, mut incoming_mode) = watch::channel(ProxyMode::Pass);
        let (target, _) = watch::channel(None);
        let incoming_target = target.subscribe();
        let delay_observed = Arc::new(Notify::new());
        let incoming_delay_observed = Arc::clone(&delay_observed);
        let task = tokio::spawn(async move {
            loop {
                let accepted = tokio::select! {
                    changed = incoming_mode.changed() => {
                        if changed.is_err() {
                            break;
                        }
                        continue;
                    }
                    accepted = listener.accept() => accepted,
                };
                let Ok((downstream, _)) = accepted else {
                    break;
                };
                let mut connection_mode = incoming_mode.clone();
                let mut connection_target = incoming_target.clone();
                let delay_observed = Arc::clone(&incoming_delay_observed);
                tokio::spawn(async move {
                    let selected_mode = *connection_mode.borrow_and_update();
                    if selected_mode == ProxyMode::Drop {
                        return;
                    }
                    if selected_mode == ProxyMode::Reset {
                        if let Ok(stream) = downstream.into_std() {
                            let socket = socket2::Socket::from(stream);
                            let _ = socket.set_linger(Some(Duration::ZERO));
                        }
                        return;
                    }
                    if selected_mode == ProxyMode::Delay {
                        delay_observed.notify_one();
                        loop {
                            if connection_mode.changed().await.is_err() {
                                return;
                            }
                            match *connection_mode.borrow_and_update() {
                                ProxyMode::Pass => break,
                                ProxyMode::Drop => return,
                                ProxyMode::Delay => {}
                                ProxyMode::Reset => {
                                    if let Ok(stream) = downstream.into_std() {
                                        let socket = socket2::Socket::from(stream);
                                        let _ = socket.set_linger(Some(Duration::ZERO));
                                    }
                                    return;
                                }
                            }
                        }
                    }
                    let target = loop {
                        if let Some(target) = *connection_target.borrow_and_update() {
                            break target;
                        }
                        tokio::select! {
                            changed = connection_mode.changed() => {
                                if changed.is_err() {
                                    return;
                                }
                            }
                            changed = connection_target.changed() => {
                                if changed.is_err() {
                                    return;
                                }
                            }
                        }
                    };
                    let Ok(mut upstream) = TcpStream::connect(target).await else {
                        return;
                    };
                    let mut downstream = downstream;
                    tokio::select! {
                        _ = connection_mode.changed() => {}
                        _ = IoCopyBidirectional(&mut downstream, &mut upstream) => {}
                    }
                });
            }
        });
        Ok(Self {
            address,
            mode,
            target,
            delay_observed,
            task,
        })
    }

    fn address(&self) -> SocketAddr {
        self.address
    }

    fn set_mode(&self, mode: ProxyMode) {
        self.mode.send_replace(mode);
    }

    fn set_target(&self, target: SocketAddr) {
        self.target.send_replace(Some(target));
    }
}

struct ClusterKafka {
    host_listener_addresses: Vec<SocketAddr>,
    exposed_ports: Vec<ContainerPort>,
}

impl ClusterKafka {
    fn new(host_listener_addresses: Vec<SocketAddr>) -> Self {
        let exposed_ports = (0..host_listener_addresses.len())
            .map(|index| ContainerPort::Tcp(9092 + u16::try_from(index).unwrap_or(0)))
            .collect();
        Self {
            host_listener_addresses,
            exposed_ports,
        }
    }

    fn request(self) -> Result<ContainerRequest<Self>, String> {
        let ports = self.exposed_ports.clone();
        ports
            .into_iter()
            .try_fold(ContainerRequest::from(self), |request, port| {
                Ok(request.with_mapped_port(ClusterHarness::free_port()?, port))
            })
    }
}

impl Image for ClusterKafka {
    fn name(&self) -> &str {
        "apache/kafka-native"
    }

    fn tag(&self) -> &str {
        "3.8.0"
    }

    fn ready_conditions(&self) -> Vec<WaitFor> {
        Vec::new()
    }

    fn env_vars(
        &self,
    ) -> impl IntoIterator<Item = (impl Into<BorrowCow<'_, str>>, impl Into<BorrowCow<'_, str>>)>
    {
        let listeners = self
            .host_listener_addresses
            .iter()
            .enumerate()
            .map(|(index, _)| format!("FLEKTOR{index}://0.0.0.0:{}", 9092 + index))
            .chain([
                "BROKER://0.0.0.0:10000".to_owned(),
                "CONTROLLER://0.0.0.0:10001".to_owned(),
            ])
            .collect::<Vec<_>>()
            .join(",");
        vec![
            ("CLUSTER_ID".to_owned(), "5L6g3nShT-eMCtK--X86sw".to_owned()),
            (
                "KAFKA_PROCESS_ROLES".to_owned(),
                "broker,controller".to_owned(),
            ),
            ("KAFKA_NODE_ID".to_owned(), "1".to_owned()),
            ("KAFKA_BROKER_ID".to_owned(), "1".to_owned()),
            (
                "KAFKA_CONTROLLER_LISTENER_NAMES".to_owned(),
                "CONTROLLER".to_owned(),
            ),
            (
                "KAFKA_INTER_BROKER_LISTENER_NAME".to_owned(),
                "BROKER".to_owned(),
            ),
            ("KAFKA_LISTENERS".to_owned(), listeners),
            (
                "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP".to_owned(),
                self.host_listener_addresses
                    .iter()
                    .enumerate()
                    .map(|(index, _)| format!("FLEKTOR{index}:PLAINTEXT"))
                    .chain([
                        "BROKER:PLAINTEXT".to_owned(),
                        "CONTROLLER:PLAINTEXT".to_owned(),
                    ])
                    .collect::<Vec<_>>()
                    .join(","),
            ),
            (
                "KAFKA_ADVERTISED_LISTENERS".to_owned(),
                self.host_listener_addresses
                    .iter()
                    .enumerate()
                    .map(|(index, address)| format!("FLEKTOR{index}://{address}"))
                    .chain(["BROKER://localhost:10000".to_owned()])
                    .collect::<Vec<_>>()
                    .join(","),
            ),
            (
                "KAFKA_CONTROLLER_QUORUM_VOTERS".to_owned(),
                "1@localhost:10001".to_owned(),
            ),
            (
                "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR".to_owned(),
                "1".to_owned(),
            ),
        ]
    }

    fn entrypoint(&self) -> Option<&str> {
        Some("bash")
    }

    fn cmd(&self) -> impl IntoIterator<Item = impl Into<BorrowCow<'_, str>>> {
        [
            "-c".to_owned(),
            "while [ ! -f /opt/kafka/testcontainers_start.sh ]; do sleep 0.1; done; chmod 755 /opt/kafka/testcontainers_start.sh && /opt/kafka/testcontainers_start.sh".to_owned(),
        ]
    }

    fn expose_ports(&self) -> &[ContainerPort] {
        &self.exposed_ports
    }

    fn exec_after_start(
        &self,
        _state: ContainerState,
    ) -> Result<Vec<ExecCommand>, TestcontainersTestcontainersError> {
        let advertised = self
            .host_listener_addresses
            .iter()
            .enumerate()
            .map(|(index, address)| format!("FLEKTOR{index}://{address}"))
            .chain(["BROKER://localhost:10000".to_owned()])
            .collect::<Vec<_>>()
            .join(",");
        let command = format!(
            "printf '%s\\n' '#!/usr/bin/env bash' 'export KAFKA_ADVERTISED_LISTENERS={advertised}' '/etc/kafka/docker/run' > /opt/kafka/testcontainers_start.sh"
        );
        Ok(vec![
            ExecCommand::new(["sh", "-c", &command]).with_container_ready_conditions(vec![
                WaitFor::message_on_stdout("Kafka Server started"),
            ]),
        ])
    }
}

impl Drop for FaultProxy {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[derive(Clone)]
struct HostEnvironment {
    owner_id: String,
    postgres_dsn: String,
    kafka_bootstrap: String,
    kafka_topic: String,
    kafka_group: String,
    redis_url: String,
    redis_scope: String,
    effect_destination: SocketAddr,
}

struct HostProcess {
    child: Child,
    address: SocketAddr,
    environment: HostEnvironment,
}

impl HostProcess {
    async fn spawn(environment: HostEnvironment) -> Result<Self, String> {
        let mut child = Command::new(env!("CARGO_BIN_EXE_cluster_host_fixture"))
            .env("FLEKTOR_CLUSTER_OWNER_ID", &environment.owner_id)
            .env("FLEKTOR_CLUSTER_POSTGRES_DSN", &environment.postgres_dsn)
            .env(
                "FLEKTOR_CLUSTER_KAFKA_BOOTSTRAP",
                &environment.kafka_bootstrap,
            )
            .env("FLEKTOR_CLUSTER_KAFKA_TOPIC", &environment.kafka_topic)
            .env("FLEKTOR_CLUSTER_KAFKA_GROUP", &environment.kafka_group)
            .env("FLEKTOR_CLUSTER_REDIS_URL", &environment.redis_url)
            .env("FLEKTOR_CLUSTER_REDIS_SCOPE", &environment.redis_scope)
            .env(
                "FLEKTOR_CLUSTER_EFFECT_DESTINATION",
                environment.effect_destination.to_string(),
            )
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .map_err(|_| "could not start the Host fixture process".to_owned())?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| "Host fixture stdout is unavailable".to_owned())?;
        let mut lines = BufReader::new(stdout).lines();
        let ready = timeout(Duration::from_secs(60), lines.next_line())
            .await
            .map_err(|_| "Host fixture startup timed out".to_owned())?
            .map_err(|_| "Host fixture startup output could not be read".to_owned())?
            .ok_or_else(|| "Host fixture exited before becoming ready".to_owned())?;
        let address = ready
            .strip_prefix("READY ")
            .ok_or_else(|| "Host fixture did not announce its control endpoint".to_owned())?
            .parse()
            .map_err(|_| "Host fixture control endpoint is invalid".to_owned())?;
        Ok(Self {
            child,
            address,
            environment,
        })
    }

    async fn request(&self, command: &str) -> Result<Value, String> {
        Self::request_to(self.address, command.to_owned()).await
    }

    async fn request_to(address: SocketAddr, command: String) -> Result<Value, String> {
        Self::request_to_with_timeout(address, command, Duration::from_secs(15)).await
    }

    async fn request_to_with_timeout(
        address: SocketAddr,
        command: String,
        request_timeout: Duration,
    ) -> Result<Value, String> {
        let mut stream = timeout(request_timeout, TcpStream::connect(address))
            .await
            .map_err(|_| "Host fixture request timed out".to_owned())?
            .map_err(|_| "Host fixture is unavailable".to_owned())?;
        stream
            .write_all(format!("{command}\n").as_bytes())
            .await
            .map_err(|_| "Host fixture request could not be sent".to_owned())?;
        let mut line = String::new();
        timeout(request_timeout, BufReader::new(stream).read_line(&mut line))
            .await
            .map_err(|_| "Host fixture response timed out".to_owned())?
            .map_err(|_| "Host fixture response could not be read".to_owned())?;
        serde_json::from_str(&line).map_err(|_| "Host fixture response is invalid".to_owned())
    }

    async fn stop(&mut self) {
        let _ = self.child.start_kill();
        let _ = self.child.wait().await;
    }
}

struct ClusterHost {
    process: HostProcess,
    postgres: FaultProxy,
    kafka: FaultProxy,
    redis: FaultProxy,
}

pub struct ClusterHarness {
    _postgres: ContainerAsync<Postgres>,
    _kafka: ContainerAsync<ClusterKafka>,
    _redis: ContainerAsync<Redis>,
    postgres_dsn: String,
    test_pool: sqlx::PgPool,
    hosts: Vec<ClusterHost>,
    effect_destination: FixtureEffectDestination,
}

impl ClusterHarness {
    fn free_port() -> Result<u16, String> {
        FixturePort::free()
            .map(FixturePort::number)
            .map_err(|_| "fixture host port could not be reserved".to_owned())
    }

    pub async fn start(host_count: usize) -> Result<Self, String> {
        if host_count == 0 {
            return Err("cluster harness requires at least one Host".into());
        }
        let effect_destination = FixtureEffectDestination::start().await?;
        let postgres = Postgres::default()
            .with_mapped_port(Self::free_port()?, ContainerPort::Tcp(5432))
            .start()
            .await
            .map_err(|_| "PostgreSQL fixture could not start".to_owned())?;
        let redis = Redis::default()
            .with_tag("7.4")
            .with_mapped_port(Self::free_port()?, ContainerPort::Tcp(6379))
            .start()
            .await
            .map_err(|_| "Redis fixture could not start".to_owned())?;
        let postgres_host = postgres
            .get_host()
            .await
            .map_err(|_| "PostgreSQL fixture address is unavailable".to_owned())?;
        let postgres_port = postgres
            .get_host_port_ipv4(5432)
            .await
            .map_err(|_| "PostgreSQL fixture port is unavailable".to_owned())?;
        let postgres_dsn = format!(
            "postgres://postgres:postgres@{postgres_host}:{postgres_port}/postgres?sslmode=disable"
        );
        let test_pool = Self::migrate_postgres(&postgres_dsn).await?;
        let redis_host = redis
            .get_host()
            .await
            .map_err(|_| "Redis fixture address is unavailable".to_owned())?;
        let redis_port = redis
            .get_host_port_ipv4(6379)
            .await
            .map_err(|_| "Redis fixture port is unavailable".to_owned())?;
        let postgres_target = Self::resolve(&format!("{postgres_host}:{postgres_port}")).await?;
        let redis_target = Self::resolve(&format!("{redis_host}:{redis_port}")).await?;
        let run_id = NEXT_CLUSTER_ID.fetch_add(1, Ordering::Relaxed);
        let topic = format!("flektor-cluster-{run_id}");
        let redis_scope = format!("cluster-{run_id}");
        let mut kafka_proxies = Vec::with_capacity(host_count);
        for _ in 0..host_count {
            kafka_proxies.push(
                FaultProxy::start_pending()
                    .await
                    .map_err(|_| "Kafka fault proxy could not start".to_owned())?,
            );
        }
        let kafka = ClusterKafka::new(kafka_proxies.iter().map(FaultProxy::address).collect())
            .request()?
            .start()
            .await
            .map_err(|_| "Kafka fixture could not start".to_owned())?;
        let kafka_host = kafka
            .get_host()
            .await
            .map_err(|_| "Kafka fixture address is unavailable".to_owned())?;
        for (index, proxy) in kafka_proxies.iter().enumerate() {
            let listener_port = 9092
                + u16::try_from(index).map_err(|_| "Kafka listener index is invalid".to_owned())?;
            let host_port = kafka
                .get_host_port_ipv4(listener_port)
                .await
                .map_err(|_| "Kafka fixture listener port is unavailable".to_owned())?;
            let target = Self::resolve(&format!("{kafka_host}:{host_port}")).await?;
            proxy.set_target(target);
        }
        let mut hosts = Vec::with_capacity(host_count);
        for index in 0..host_count {
            let postgres_proxy = FaultProxy::start(postgres_target)
                .await
                .map_err(|_| "PostgreSQL fault proxy could not start".to_owned())?;
            let kafka_proxy = kafka_proxies.remove(0);
            let redis_proxy = FaultProxy::start(redis_target)
                .await
                .map_err(|_| "Redis fault proxy could not start".to_owned())?;
            let environment = HostEnvironment {
                owner_id: format!("cluster-{run_id}-host-{index}"),
                postgres_dsn: format!(
                    "postgres://postgres:postgres@127.0.0.1:{}/postgres?sslmode=disable",
                    postgres_proxy.address().port()
                ),
                kafka_bootstrap: kafka_proxy.address().to_string(),
                kafka_topic: topic.clone(),
                kafka_group: format!("{topic}-workers"),
                redis_url: format!("redis://127.0.0.1:{}/0", redis_proxy.address().port()),
                redis_scope: redis_scope.clone(),
                effect_destination: effect_destination.address,
            };
            let process = HostProcess::spawn(environment).await?;
            hosts.push(ClusterHost {
                process,
                postgres: postgres_proxy,
                kafka: kafka_proxy,
                redis: redis_proxy,
            });
        }
        Ok(Self {
            _postgres: postgres,
            _kafka: kafka,
            _redis: redis,
            postgres_dsn,
            test_pool,
            hosts,
            effect_destination,
        })
    }

    async fn resolve(endpoint: &str) -> Result<SocketAddr, String> {
        lookup_host(endpoint)
            .await
            .map_err(|_| "fixture endpoint could not be resolved".to_owned())?
            .find(SocketAddr::is_ipv4)
            .ok_or_else(|| "fixture endpoint did not resolve to an address".to_owned())
    }

    async fn migrate_postgres(dsn: &str) -> Result<sqlx::PgPool, String> {
        let secrets = FixtureSecrets(dsn.to_owned());
        let options = PostgresOptions::new("postgres/test-dsn")
            .with_tls(PostgresTls {
                mode: TlsMode::Disable,
                root_certificate: None,
                client_certificate: None,
                client_key: None,
            })
            .map_err(|_| "PostgreSQL test options are invalid".to_owned())?;
        let storage = PostgresStorage::connect(options, &secrets)
            .await
            .map_err(|_| "PostgreSQL fixture connection failed".to_owned())?;
        storage
            .migrate_schema()
            .await
            .map_err(|_| "PostgreSQL fixture migrations failed".to_owned())?;
        Ok(storage.pool().clone())
    }

    pub async fn status(&self, host: usize) -> Result<Value, String> {
        self.hosts
            .get(host)
            .ok_or_else(|| "Host index is outside the cluster".to_owned())?
            .process
            .request("status")
            .await
    }

    pub async fn start_work(&self, host: usize) -> Result<Value, String> {
        self.hosts
            .get(host)
            .ok_or_else(|| "Host index is outside the cluster".to_owned())?
            .process
            .request("start")
            .await
    }

    async fn start_work_with_suffix(
        &self,
        host: usize,
        execution_suffix: &str,
    ) -> Result<Value, String> {
        self.hosts
            .get(host)
            .ok_or_else(|| "Host index is outside the cluster".to_owned())?
            .process
            .request(&format!("start {execution_suffix}"))
            .await
    }

    async fn start_capacity_timer_work_with_suffix(
        &self,
        host: usize,
        duration_ms: u64,
        execution_suffix: &str,
    ) -> Result<Value, String> {
        self.hosts
            .get(host)
            .ok_or_else(|| "Host index is outside the cluster".to_owned())?
            .process
            .request(&format!(
                "start-capacity-timer {duration_ms} {execution_suffix}"
            ))
            .await
    }

    async fn start_effect_work_with_suffix(
        &self,
        host: usize,
        deduplicates: bool,
        execution_suffix: &str,
    ) -> Result<Value, String> {
        let command = if deduplicates {
            "start-effect-deduplicating"
        } else {
            "start-effect-non-deduplicating"
        };
        self.hosts
            .get(host)
            .ok_or_else(|| "Host index is outside the cluster".to_owned())?
            .process
            .request(&format!("{command} {execution_suffix}"))
            .await
    }

    async fn start_drain_work(&self, host: usize) -> Result<Value, String> {
        self.hosts
            .get(host)
            .ok_or_else(|| "Host index is outside the cluster".to_owned())?
            .process
            .request("start-drain-work")
            .await
    }

    async fn start_soak_work_with_suffix(
        &self,
        host: usize,
        execution_suffix: &str,
    ) -> Result<Value, String> {
        self.hosts
            .get(host)
            .ok_or_else(|| "Host index is outside the cluster".to_owned())?
            .process
            .request(&format!("start-soak {execution_suffix}"))
            .await
    }

    async fn start_effect_work(&self, host: usize, deduplicates: bool) -> Result<Value, String> {
        let command = if deduplicates {
            "start-effect-deduplicating"
        } else {
            "start-effect-non-deduplicating"
        };
        self.hosts
            .get(host)
            .ok_or_else(|| "Host index is outside the cluster".to_owned())?
            .process
            .request(command)
            .await
    }

    async fn drain_host(&self, host: usize) -> Result<Value, String> {
        self.hosts
            .get(host)
            .ok_or_else(|| "Host index is outside the cluster".to_owned())?
            .process
            .request("drain")
            .await
    }

    pub async fn execution_status(&self, host: usize) -> Result<Value, String> {
        self.hosts
            .get(host)
            .ok_or_else(|| "Host index is outside the cluster".to_owned())?
            .process
            .request("execution")
            .await
    }

    async fn execution_status_for(
        &self,
        reader: usize,
        execution_owner: usize,
    ) -> Result<Value, String> {
        let reader_process = self
            .hosts
            .get(reader)
            .ok_or_else(|| "Host index is outside the cluster".to_owned())?;
        let execution_process = self
            .hosts
            .get(execution_owner)
            .ok_or_else(|| "Host index is outside the cluster".to_owned())?;
        reader_process
            .process
            .request(&format!(
                "execution {}-execution",
                execution_process.process.environment.owner_id
            ))
            .await
    }

    async fn execution_status_by_id(
        &self,
        reader: usize,
        execution_id: &str,
    ) -> Result<Value, String> {
        self.hosts
            .get(reader)
            .ok_or_else(|| "Host index is outside the cluster".to_owned())?
            .process
            .request(&format!("execution {execution_id}"))
            .await
    }

    pub async fn skew_clock(&self, host: usize, offset_millis: i64) -> Result<Value, String> {
        self.hosts
            .get(host)
            .ok_or_else(|| "Host index is outside the cluster".to_owned())?
            .process
            .request(&format!("skew {offset_millis}"))
            .await
    }

    fn partition(&self, host: usize, dependency: Dependency, mode: ProxyMode) {
        let target = &self.hosts[host];
        match dependency {
            Dependency::Postgres => target.postgres.set_mode(mode),
            Dependency::Kafka => target.kafka.set_mode(mode),
            Dependency::Redis => target.redis.set_mode(mode),
        }
    }

    pub async fn kill(&mut self, host: usize) {
        self.hosts[host].process.stop().await;
    }

    pub async fn restart(&mut self, host: usize) -> Result<(), String> {
        let target = &mut self.hosts[host];
        target.process.stop().await;
        target.process = HostProcess::spawn(target.process.environment.clone()).await?;
        Ok(())
    }

    pub async fn shutdown(mut self) {
        for host in &mut self.hosts {
            host.process.stop().await;
        }
    }

    async fn restart_postgres(&mut self) -> Result<(), String> {
        self._postgres
            .stop_with_timeout(Some(0))
            .await
            .map_err(|_| "PostgreSQL fixture could not stop".to_owned())?;
        self._postgres
            .start()
            .await
            .map_err(|_| "PostgreSQL fixture could not restart".to_owned())?;
        let postgres_host = self
            ._postgres
            .get_host()
            .await
            .map_err(|_| "PostgreSQL fixture address is unavailable".to_owned())?;
        let postgres_port = self
            ._postgres
            .get_host_port_ipv4(5432)
            .await
            .map_err(|_| "PostgreSQL fixture port is unavailable".to_owned())?;
        let postgres_dsn = format!(
            "postgres://postgres:postgres@{postgres_host}:{postgres_port}/postgres?sslmode=disable"
        );
        let postgres_target = Self::resolve(&format!("{postgres_host}:{postgres_port}")).await?;
        for host in &self.hosts {
            host.postgres.set_target(postgres_target);
        }
        let test_pool = timeout(Duration::from_secs(30), async {
            loop {
                if let Ok(pool) = PostgresPgPoolOptions::new()
                    .max_connections(1)
                    .acquire_timeout(Duration::from_secs(1))
                    .connect(&postgres_dsn)
                    .await
                {
                    return pool;
                }
                TaskYieldNow().await;
            }
        })
        .await
        .map_err(|_| "PostgreSQL fixture did not become reachable after restart".to_owned())?;
        self.test_pool.close().await;
        self.test_pool = test_pool;
        self.postgres_dsn = postgres_dsn;
        Ok(())
    }

    async fn stop_kafka(&self) -> Result<(), String> {
        self._kafka
            .stop_with_timeout(Some(0))
            .await
            .map_err(|_| "Kafka fixture could not stop".to_owned())
    }

    async fn start_kafka(&self) -> Result<(), String> {
        self._kafka
            .start()
            .await
            .map_err(|_| "Kafka fixture could not restart".to_owned())?;
        let kafka_host = self
            ._kafka
            .get_host()
            .await
            .map_err(|_| "Kafka fixture address is unavailable".to_owned())?;
        for (index, host) in self.hosts.iter().enumerate() {
            let listener_port = 9092
                + u16::try_from(index).map_err(|_| "Kafka listener index is invalid".to_owned())?;
            let host_port = self
                ._kafka
                .get_host_port_ipv4(listener_port)
                .await
                .map_err(|_| "Kafka fixture listener port is unavailable".to_owned())?;
            let target = Self::resolve(&format!("{kafka_host}:{host_port}")).await?;
            host.kafka.set_target(target);
        }
        Ok(())
    }

    async fn stop_redis(&self) -> Result<(), String> {
        self._redis
            .stop_with_timeout(Some(0))
            .await
            .map_err(|_| "Redis fixture could not stop".to_owned())
    }

    async fn start_redis(&self) -> Result<(), String> {
        self._redis
            .start()
            .await
            .map_err(|_| "Redis fixture could not restart".to_owned())?;
        let redis_host = self
            ._redis
            .get_host()
            .await
            .map_err(|_| "Redis fixture address is unavailable".to_owned())?;
        let redis_port = self
            ._redis
            .get_host_port_ipv4(6379)
            .await
            .map_err(|_| "Redis fixture port is unavailable".to_owned())?;
        let redis_target = Self::resolve(&format!("{redis_host}:{redis_port}")).await?;
        for host in &self.hosts {
            host.redis.set_target(redis_target);
        }
        timeout(Duration::from_secs(30), async {
            loop {
                let mut proxies_reachable = true;
                for host in &self.hosts {
                    proxies_reachable &= Self::redis_probe(host.redis.address()).await;
                }
                if Self::redis_probe(redis_target).await && proxies_reachable {
                    return;
                }
                TaskYieldNow().await;
            }
        })
        .await
        .map_err(|_| "Redis fixture did not become reachable after restart".to_owned())?;
        Ok(())
    }

    async fn redis_probe(target: SocketAddr) -> bool {
        let Ok(Ok(mut stream)) = timeout(Duration::from_secs(1), TcpStream::connect(target)).await
        else {
            return false;
        };
        if stream.write_all(b"*1\r\n$4\r\nPING\r\n").await.is_err() {
            return false;
        }
        let mut response = [0; 7];
        matches!(
            timeout(Duration::from_secs(1), stream.read_exact(&mut response)).await,
            Ok(Ok(_))
        ) && &response == b"+PONG\r\n"
    }

    async fn wait_for_execution(&self, reader: usize, execution_owner: usize) -> Value {
        let owner_id = &self.hosts[execution_owner].process.environment.owner_id;
        let execution_id = format!("{owner_id}-execution");
        self.wait_for_execution_id(reader, &execution_id).await
    }

    async fn wait_for_execution_id(&self, reader: usize, execution_id: &str) -> Value {
        let mut last_status = Value::Null;
        let completed = timeout(KAFKA_FAILOVER_TIMEOUT, async {
            loop {
                let status = self
                    .execution_status_by_id(reader, execution_id)
                    .await
                    .expect("read execution through cluster Host");
                if status["terminal"] == true {
                    return status;
                }
                last_status = status;
                TaskYieldNow().await;
            }
        })
        .await;
        match completed {
            Ok(status) => status,
            Err(_) => panic!("cluster Host did not complete durable execution: {last_status}"),
        }
    }

    async fn wait_for_ready(&self, host: usize) -> Value {
        let mut last_status = Value::Null;
        let result = timeout(Duration::from_secs(30), async {
            loop {
                let status = self.status(host).await.expect("read Host readiness");
                if status["ready"] == true {
                    return status;
                }
                last_status = status;
                TaskYieldNow().await;
            }
        })
        .await;
        result.unwrap_or_else(|_| panic!("Host did not recover readiness: {last_status}"))
    }

    async fn wait_for_not_ready(&self, host: usize) -> Value {
        timeout(Duration::from_secs(10), async {
            loop {
                let status = self.status(host).await.expect("read Host readiness");
                if status["ready"] == false {
                    return status;
                }
                TaskYieldNow().await;
            }
        })
        .await
        .expect("Host becomes unready while its dependency is stopped")
    }

    async fn wait_for_unpublished_job(&self) {
        timeout(Duration::from_secs(10), async {
            loop {
                if self.unpublished_job_count().await > 0 {
                    return;
                }
                TaskYieldNow().await;
            }
        })
        .await
        .expect("confirmed outbox job remains available while Kafka is partitioned");
    }

    async fn wait_for_published_jobs(&self) {
        timeout(Duration::from_secs(20), async {
            loop {
                if self.unpublished_job_count().await == 0 {
                    return;
                }
                TaskYieldNow().await;
            }
        })
        .await
        .expect("capacity campaign outbox jobs are published");
    }

    async fn wait_for_pending_schedule(&self, execution_id: &str) {
        let result = timeout(Duration::from_secs(30), async {
            loop {
                let pending = sqlx::query_scalar::<_, i64>(
                    "SELECT COUNT(*) FROM flektor_durable_schedules
                     WHERE execution_id = $1 AND status IN ('pending', 'leased')",
                )
                .bind(execution_id)
                .fetch_one(&self.test_pool)
                .await
                .expect("count pending durable timers");
                if pending > 0 {
                    return;
                }
                TaskYieldNow().await;
            }
        })
        .await;
        if result.is_err() {
            let execution_status = sqlx::query_scalar::<_, String>(
                "SELECT status FROM flektor_executions WHERE execution_id = $1 AND run_id = 'run-0'",
            )
            .bind(execution_id)
            .fetch_optional(&self.test_pool)
            .await
            .expect("read delayed execution status after wakeup timeout");
            let schedules = sqlx::query_as::<_, (String, bool)>(
                "SELECT status, next_fire_at > clock_timestamp() FROM flektor_durable_schedules WHERE execution_id = $1",
            )
            .bind(execution_id)
            .fetch_all(&self.test_pool)
            .await
            .expect("read delayed schedule status after wakeup timeout");
            panic!(
                "delayed workflow did not persist a pending wakeup within 30 seconds; execution status={execution_status:?}, schedules={schedules:?}"
            );
        }
    }

    /// Starts one publication that only Host A can run, and returns when its effect is applied and its
    /// acknowledgement is still pending. Host B can take work again afterwards.
    async fn hold_effect_on_host_a(&self) -> String {
        self.effect_destination.hold_first_acknowledgement();
        self.partition(1, Dependency::Kafka, ProxyMode::Drop);
        let started = self
            .start_effect_work(0, true)
            .await
            .expect("start the publication");
        assert_eq!(started["started"], true);
        self.effect_destination.wait_for_attempts(true, 1).await;
        self.partition(1, Dependency::Kafka, ProxyMode::Pass);
        assert_eq!(self.effect_counts(true), (1, 1));
        format!(
            "{}-effect-deduplicating",
            self.hosts[0].process.environment.owner_id
        )
    }

    async fn wait_for_effect_reclaim(&self, execution_id: &str) -> Instant {
        timeout(Duration::from_secs(180), async {
            while self.effect_counts(true).0 < 2 {
                TimeSleep(Duration::from_millis(10)).await;
            }
            Instant::now()
        })
        .await
        .unwrap_or_else(|_| panic!("Host B did not repeat the effect: {execution_id}"))
    }

    async fn wait_for_execution_terminal_on_host_b(&self, execution_id: &str) -> Value {
        timeout(Duration::from_secs(60), async {
            loop {
                if let Ok(status) = self.execution_status_by_id(1, execution_id).await
                    && status["terminal"] == true
                {
                    return status;
                }
                TimeSleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("Host B did not finish the execution: {execution_id}"))
    }

    async fn wait_for_execution_terminal_on_any_host(&self, execution_id: &str) -> Value {
        timeout(Duration::from_secs(180), async {
            loop {
                for host in 0..self.hosts.len() {
                    if let Ok(status) = self.execution_status_by_id(host, execution_id).await
                        && status["terminal"] == true
                    {
                        return status;
                    }
                }
                TaskYieldNow().await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("durable soak execution did not finish: {execution_id}"))
    }

    async fn soak_sample(&self, elapsed: Duration, queue_latencies_ms: &[f64]) -> Value {
        let executions: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM flektor_executions")
            .fetch_one(&self.test_pool)
            .await
            .expect("count durable soak projections");
        let terminal_executions: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM flektor_executions WHERE status IN ('succeeded', 'failed', 'cancelled')",
        )
        .fetch_one(&self.test_pool)
        .await
        .expect("count terminal durable soak projections");
        let journal_events: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM flektor_execution_events")
                .fetch_one(&self.test_pool)
                .await
                .expect("count durable soak journal events");
        let stale_claims: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM flektor_node_claims WHERE expires_at <= NOW()",
        )
        .fetch_one(&self.test_pool)
        .await
        .expect("count expired durable soak claims");
        let orphan_claims: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM flektor_node_claims AS claims
             JOIN flektor_executions AS executions USING (execution_id, run_id)
             WHERE claims.expires_at <= NOW()
                OR executions.status IN ('succeeded', 'failed', 'cancelled')",
        )
        .fetch_one(&self.test_pool)
        .await
        .expect("count expired or terminal-execution soak claims");
        let journal_bytes: i64 = sqlx::query_scalar(
            "SELECT pg_total_relation_size('flektor_execution_events'::regclass)::BIGINT",
        )
        .fetch_one(&self.test_pool)
        .await
        .expect("measure durable soak journal bytes");
        let projection_bytes: i64 = sqlx::query_scalar(
            "SELECT pg_total_relation_size('flektor_executions'::regclass)::BIGINT",
        )
        .fetch_one(&self.test_pool)
        .await
        .expect("measure durable soak projection bytes");
        let mut ordered_latencies = queue_latencies_ms.to_vec();
        ordered_latencies.sort_by(f64::total_cmp);
        let percentile = |p: f64| {
            if ordered_latencies.is_empty() {
                return 0.0;
            }
            let index = ((p * ordered_latencies.len() as f64).ceil() as usize)
                .saturating_sub(1)
                .min(ordered_latencies.len() - 1);
            ordered_latencies[index]
        };
        json!({
            "elapsedSeconds": elapsed.as_secs(),
            "executions": executions,
            "terminalExecutions": terminal_executions,
            "journalEvents": journal_events,
            "journalBytes": journal_bytes,
            "projectionBytes": projection_bytes,
            "expiredClaims": stale_claims,
            "orphanClaims": orphan_claims,
            "journalEventsPerExecution": if executions > 0 { journal_events as f64 / executions as f64 } else { 0.0 },
            "queueLatencyMs": {
                "p50": percentile(0.50),
                "p95": percentile(0.95),
                "max": ordered_latencies.last().copied().unwrap_or(0.0)
            }
        })
    }

    async fn event_count(&self, host: usize) -> i64 {
        let execution_id = format!(
            "{}-execution",
            self.hosts[host].process.environment.owner_id
        );
        self.event_count_for(&execution_id).await
    }

    async fn event_count_for(&self, execution_id: &str) -> i64 {
        sqlx::query_scalar("SELECT COUNT(*) FROM flektor_execution_events WHERE execution_id = $1")
            .bind(execution_id)
            .fetch_one(&self.test_pool)
            .await
            .expect("count committed execution events")
    }

    fn effect_counts(&self, deduplicates: bool) -> (u64, u64) {
        self.effect_destination.counts(deduplicates)
    }

    async fn reclaimed_node_claims(
        &self,
        execution_ids: &[String],
        next_fence_after_claims: i64,
    ) -> i64 {
        sqlx::query_scalar(
            "SELECT COALESCE(SUM(next_fence - $2), 0)::BIGINT
             FROM flektor_execution_fence_counters
             WHERE execution_id = ANY($1) AND run_id = 'run-0' AND next_fence > $2",
        )
        .bind(execution_ids)
        .bind(next_fence_after_claims)
        .fetch_one(&self.test_pool)
        .await
        .expect("count reclaimed execution claims")
    }

    async fn unpublished_job_count(&self) -> i64 {
        sqlx::query_scalar(
            "SELECT COUNT(*) FROM flektor_internal_job_outbox WHERE published_at IS NULL",
        )
        .fetch_one(&self.test_pool)
        .await
        .expect("count unpublished outbox jobs")
    }
}

#[tokio::test]
async fn harness_starts_real_hosts_without_external_services() {
    // Arrange
    let harness = ClusterHarness::start(2)
        .await
        .expect("start fixture services and Host processes");

    // Act
    let first_start = harness.start_work(0).await.expect("start work on Host A");
    let second_start = harness.start_work(1).await.expect("start work on Host B");
    let first_status = harness.status(0).await.expect("read Host A readiness");
    let second_status = harness.status(1).await.expect("read Host B readiness");

    // Assert
    assert_eq!(first_start["started"], true, "{first_start}");
    assert_eq!(second_start["started"], true);
    assert_eq!(first_status["alive"], true);
    assert_eq!(second_status["alive"], true);
    assert_eq!(first_status["ready"], true);
    assert_eq!(second_status["ready"], true);
    harness.shutdown().await;
}

#[tokio::test]
async fn cluster_test_output_contains_no_user_data() {
    // Arrange
    let harness = ClusterHarness::start(2)
        .await
        .expect("start fixture services and Host processes");
    let postgres_dsn = &harness.hosts[0].process.environment.postgres_dsn;
    let other_scope = &harness.hosts[1].process.environment.redis_scope;

    // Act
    let host_a = harness.status(0).await.expect("read Host A readiness");
    let host_b = harness.status(1).await.expect("read Host B readiness");
    let output = serde_json::to_string(&[host_a, host_b]).expect("serialize readiness results");

    // Assert
    assert!(!output.contains(postgres_dsn));
    assert!(!output.contains("postgres:postgres"));
    assert!(!output.contains(other_scope));
    assert!(!output.contains("effectKey"));
    assert!(!output.contains("payload"));
    harness.shutdown().await;
}

#[tokio::test]
async fn isolated_host_is_alive_not_ready_and_reconciles_after_postgres_recovers() {
    // Arrange
    let harness = ClusterHarness::start(2)
        .await
        .expect("start fixture services and Host processes");
    assert_eq!(
        harness.start_work(0).await.expect("start Host A work")["started"],
        true
    );
    assert_eq!(
        harness.start_work(1).await.expect("start Host B work")["started"],
        true
    );
    let events_before_partition = harness.event_count(0).await;

    // Act
    harness.partition(0, Dependency::Postgres, ProxyMode::Drop);
    let isolated = timeout(Duration::from_secs(10), async {
        loop {
            let status = harness.status(0).await.expect("read isolated Host status");
            let authority_is_unreachable =
                status["diagnostics"].as_array().is_some_and(|diagnostics| {
                    diagnostics
                        .iter()
                        .any(|diagnostic| diagnostic == "authority_unreachable")
                });
            if status["alive"] == true && status["ready"] == false && authority_is_unreachable {
                break status;
            }
            TaskYieldNow().await;
        }
    })
    .await
    .expect("partitioned Host becomes unready while remaining alive");
    let isolated_start = harness.start_work(0).await.expect("request isolated start");
    let healthy_start = harness.start_work(1).await.expect("request healthy start");
    let healthy_status = harness.status(1).await.expect("read healthy Host status");
    harness.partition(0, Dependency::Postgres, ProxyMode::Pass);
    let recovered = timeout(Duration::from_secs(10), async {
        loop {
            let retried = harness
                .start_work(0)
                .await
                .expect("retry after healing partition");
            let status = harness.status(0).await.expect("read recovered Host status");
            if retried["started"] == true && status["ready"] == true {
                break status;
            }
            TaskYieldNow().await;
        }
    })
    .await
    .expect("Host reconciles after PostgreSQL recovers");
    let events_after_recovery = harness.event_count(0).await;

    // Assert
    assert_eq!(isolated["alive"], true);
    assert_eq!(isolated["ready"], false);
    assert!(
        isolated["diagnostics"]
            .as_array()
            .is_some_and(|diagnostics| {
                diagnostics
                    .iter()
                    .any(|diagnostic| diagnostic == "authority_unreachable")
            })
    );
    assert_eq!(isolated_start["started"], false);
    assert_eq!(healthy_start["started"], true);
    assert_eq!(healthy_status["ready"], true);
    assert_eq!(recovered["ready"], true);
    assert_eq!(events_after_recovery, events_before_partition);
    harness.shutdown().await;
}

#[tokio::test]
async fn clock_skew_cannot_extend_a_postgres_membership_lease() {
    // Arrange
    let harness = ClusterHarness::start(2)
        .await
        .expect("start fixture services and Host processes");
    assert_eq!(
        harness.start_work(0).await.expect("activate Host A")["started"],
        true
    );

    // Act
    harness
        .skew_clock(0, 1_000)
        .await
        .expect("skew the Host clock forward within the lease margin");
    let forward_within_margin = harness
        .start_work(0)
        .await
        .expect("start with a small forward skew");
    harness
        .skew_clock(0, 86_400_000)
        .await
        .expect("skew the Host clock forward");
    let forward = harness
        .start_work(0)
        .await
        .expect("start with forward clock");
    harness
        .skew_clock(0, -1_000)
        .await
        .expect("skew the Host clock backward within the lease margin");
    let backward_within_margin = harness
        .start_work(0)
        .await
        .expect("start with a small backward skew");
    harness
        .skew_clock(0, -172_800_000)
        .await
        .expect("skew the Host clock backward");
    let backward = harness
        .start_work(0)
        .await
        .expect("start with backward clock");

    // Assert
    assert_eq!(forward_within_margin["started"], true);
    assert_eq!(forward["started"], true);
    assert_eq!(backward_within_margin["started"], true);
    assert_eq!(backward["started"], true);
    harness.shutdown().await;
}

#[tokio::test]
async fn competing_hosts_process_durable_work_and_reconnect_after_a_crash() {
    // Arrange
    let mut harness = ClusterHarness::start(2)
        .await
        .expect("start fixture services and Host processes");

    // Act
    let (first_start, second_start) = tokio::join!(harness.start_work(0), harness.start_work(1));
    let first_start = first_start.expect("start Host A work");
    let second_start = second_start.expect("start Host B work");
    let terminal = timeout(Duration::from_secs(15), async {
        loop {
            let first = harness
                .execution_status(0)
                .await
                .expect("read Host A execution");
            let second = harness
                .execution_status(1)
                .await
                .expect("read Host B execution");
            if first["terminal"] == true && second["terminal"] == true {
                break;
            }
            TaskYieldNow().await;
        }
    })
    .await
    .is_ok();
    let first_events = harness.event_count(0).await;
    let second_events = harness.event_count(1).await;
    harness.kill(0).await;
    harness
        .restart(0)
        .await
        .expect("restart Host A with a new boot");
    let reconnect = harness.start_work(0).await.expect("reconnect Host A");
    let first_events_after_restart = harness.event_count(0).await;

    // Assert
    assert_eq!(first_start["started"], true);
    assert_eq!(second_start["started"], true);
    assert!(terminal, "both executions reach a terminal state");
    assert_eq!(reconnect["started"], true);
    assert_eq!(first_events_after_restart, first_events);
    assert!(first_events > 0);
    assert!(second_events > 0);
    harness.shutdown().await;
}

#[tokio::test]
async fn kafka_partition_recovers_confirmed_outbox_work_on_the_other_host() {
    // Arrange
    let harness = ClusterHarness::start(2)
        .await
        .expect("start fixture services and Host processes");
    harness.partition(0, Dependency::Kafka, ProxyMode::Drop);

    // Act
    let started = harness
        .start_work(0)
        .await
        .expect("commit work to the PostgreSQL outbox");
    let completed_result = timeout(KAFKA_FAILOVER_TIMEOUT, async {
        loop {
            let status = harness
                .execution_status_for(1, 0)
                .await
                .expect("read execution through Host B");
            if status["terminal"] == true {
                break status;
            }
            TaskYieldNow().await;
        }
    })
    .await;
    let completed =
        completed_result.expect("Host B publishes and consumes the confirmed outbox job");
    harness.partition(0, Dependency::Kafka, ProxyMode::Pass);
    let events = harness.event_count(0).await;

    // Assert
    assert_eq!(started["started"], true);
    assert_eq!(completed["present"], true);
    assert_eq!(completed["terminal"], true);
    assert!(events > 0);
    harness.shutdown().await;
}

#[tokio::test]
async fn restarting_postgres_preserves_committed_execution_without_duplicate_commit() {
    // Arrange
    let mut harness = ClusterHarness::start(2)
        .await
        .expect("start fixture services and Host processes");
    assert_eq!(
        harness.start_work(0).await.expect("start work")["started"],
        true
    );
    let completed = harness.wait_for_execution(1, 0).await;
    let events_before_restart = harness.event_count(0).await;

    // Act
    harness
        .restart_postgres()
        .await
        .expect("restart the PostgreSQL authority");
    let recovered = harness.wait_for_ready(0).await;
    let retry = harness
        .start_work(0)
        .await
        .expect("retry the same execution");
    let events_after_retry = harness.event_count(0).await;

    // Assert
    assert_eq!(completed["terminal"], true);
    assert_eq!(recovered["ready"], true);
    assert_eq!(retry["started"], true);
    assert_eq!(events_after_retry, events_before_restart);
    harness.shutdown().await;
}

#[tokio::test]
async fn restarting_kafka_recovers_committed_outbox_work_without_duplicate_commit() {
    // Arrange
    let harness = ClusterHarness::start(2)
        .await
        .expect("start fixture services and Host processes");
    harness.stop_kafka().await.expect("stop Kafka broker");
    let started = harness
        .start_work(0)
        .await
        .expect("commit work to PostgreSQL");
    assert_eq!(started["started"], true);
    assert!(harness.unpublished_job_count().await > 0);

    // Act
    harness.start_kafka().await.expect("restart Kafka broker");
    let completed = harness.wait_for_execution(1, 0).await;
    let events_before_retry = harness.event_count(0).await;
    let retry = harness
        .start_work(0)
        .await
        .expect("retry the same execution");
    let events_after_retry = harness.event_count(0).await;
    let unpublished_jobs = harness.unpublished_job_count().await;

    // Assert
    assert_eq!(completed["terminal"], true);
    assert_eq!(retry["started"], true);
    assert_eq!(events_after_retry, events_before_retry);
    assert_eq!(unpublished_jobs, 0);
    harness.shutdown().await;
}

#[tokio::test]
async fn restarting_redis_restores_readiness_without_duplicate_commit() {
    // Arrange
    let harness = ClusterHarness::start(2)
        .await
        .expect("start fixture services and Host processes");
    assert_eq!(
        harness.start_work(0).await.expect("start work")["started"],
        true
    );
    let completed = harness.wait_for_execution(1, 0).await;
    let events_before_restart = harness.event_count(0).await;

    // Act
    harness.stop_redis().await.expect("stop Redis service");
    let unavailable = harness.wait_for_not_ready(0).await;
    harness.start_redis().await.expect("restart Redis service");
    let recovered = harness.wait_for_ready(0).await;
    let retry = harness
        .start_work(0)
        .await
        .expect("retry the same execution");
    let events_after_retry = harness.event_count(0).await;

    // Assert
    assert_eq!(completed["terminal"], true);
    assert_eq!(unavailable["alive"], true);
    assert_eq!(unavailable["ready"], false);
    assert_eq!(recovered["ready"], true);
    assert_eq!(retry["started"], true);
    assert_eq!(events_after_retry, events_before_restart);
    harness.shutdown().await;
}

#[tokio::test]
async fn draining_host_a_leaves_confirmed_work_for_host_b() {
    // Arrange
    let harness = ClusterHarness::start(2)
        .await
        .expect("start fixture services and Host processes");
    harness.partition(0, Dependency::Kafka, ProxyMode::Drop);
    harness.partition(1, Dependency::Kafka, ProxyMode::Drop);
    let started = harness.start_work(0).await.expect("start Host A work");
    let execution_id = format!(
        "{}-execution",
        harness.hosts[0].process.environment.owner_id
    );
    harness.wait_for_unpublished_job().await;

    // Act
    let drained = harness.drain_host(0).await.expect("drain Host A");
    let drained_status = harness.status(0).await.expect("read drained Host status");
    harness.partition(1, Dependency::Kafka, ProxyMode::Pass);
    let completed = harness.wait_for_execution(1, 0).await;
    let unpublished_jobs = harness.unpublished_job_count().await;
    let events = harness.event_count(0).await;
    let remaining_claims = timeout(Duration::from_secs(5), async {
        loop {
            let remaining: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM flektor_node_claims WHERE execution_id = $1",
            )
            .bind(&execution_id)
            .fetch_one(&harness.test_pool)
            .await
            .expect("count claims after Host B completes drained work");
            if remaining == 0 {
                return remaining;
            }
            TimeSleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("drained Host NodeClaim release within the bounded cleanup window");

    // Assert
    assert_eq!(started["started"], true);
    assert_eq!(drained["drained"], true);
    assert_eq!(drained_status["alive"], true);
    assert_eq!(drained_status["ready"], false);
    assert_eq!(drained_status["lifecycle"], "Shutdown");
    assert_eq!(completed["terminal"], true);
    assert_eq!(unpublished_jobs, 0);
    assert_eq!(remaining_claims, 0);
    assert!(events > 0);
    harness.shutdown().await;
}

#[tokio::test]
async fn draining_host_a_transfers_its_durable_timer_to_host_b() {
    // Arrange
    let mut harness = ClusterHarness::start(2)
        .await
        .expect("start fixture services and Host processes");
    let execution_id = format!(
        "{}-drain-execution",
        harness.hosts[0].process.environment.owner_id
    );
    let started = harness
        .start_drain_work(0)
        .await
        .expect("start the delayed execution on Host A");
    harness.wait_for_pending_schedule(&execution_id).await;
    let schedule_is_future: bool = sqlx::query_scalar(
        "SELECT next_fire_at > clock_timestamp()
         FROM flektor_durable_schedules WHERE execution_id = $1",
    )
    .bind(&execution_id)
    .fetch_one(&harness.test_pool)
    .await
    .expect("read durable timer deadline");
    let events_before_drain = harness.event_count_for(&execution_id).await;
    assert!(
        schedule_is_future,
        "Host A must drain before the durable timer is due"
    );

    // Act
    let drained = harness.drain_host(0).await.expect("drain Host A");
    let drained_status = harness.status(0).await.expect("read drained Host status");
    harness.hosts[0].process.stop().await;
    let due_timer = sqlx::query(
        "UPDATE flektor_durable_schedules
         SET next_fire_at = clock_timestamp()
         WHERE execution_id = $1 AND status = 'pending' AND next_fire_at > clock_timestamp()",
    )
    .bind(&execution_id)
    .execute(&harness.test_pool)
    .await
    .expect("advance the durable timer after Host A has stopped");
    assert_eq!(due_timer.rows_affected(), 1);
    let completed = timeout(KAFKA_FAILOVER_TIMEOUT, async {
        loop {
            let status = harness
                .execution_status_by_id(1, &execution_id)
                .await
                .expect("read execution through Host B");
            if status["terminal"] == true {
                return status;
            }
            TaskYieldNow().await;
        }
    })
    .await;
    let completed = match completed {
        Ok(status) => status,
        Err(_) => {
            let schedule = sqlx::query_as::<_, (String, bool, bool)>(
                "SELECT status, claim_owner IS NOT NULL, next_fire_at <= clock_timestamp()
                 FROM flektor_durable_schedules WHERE execution_id = $1",
            )
            .bind(&execution_id)
            .fetch_one(&harness.test_pool)
            .await
            .expect("read timer dispatch state");
            let outbox = sqlx::query_as::<_, (i64, i64)>(
                "SELECT COUNT(*), COUNT(*) FILTER (WHERE published_at IS NOT NULL)
                 FROM flektor_internal_job_outbox WHERE execution_id = $1",
            )
            .bind(&execution_id)
            .fetch_one(&harness.test_pool)
            .await
            .expect("count timer dispatch jobs");
            let host_b = harness.status(1).await.expect("read Host B status");
            panic!(
                "timer handoff stalled: schedule={schedule:?}, outbox={outbox:?}, Host B ready={}",
                host_b["ready"]
            );
        }
    };
    let events_after_drain = harness.event_count_for(&execution_id).await;
    let schedule_status: String =
        sqlx::query_scalar("SELECT status FROM flektor_durable_schedules WHERE execution_id = $1")
            .bind(&execution_id)
            .fetch_one(&harness.test_pool)
            .await
            .expect("read completed durable timer");
    let duplicate_transitions: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) - COUNT(DISTINCT transition_id)
         FROM flektor_execution_events WHERE execution_id = $1",
    )
    .bind(&execution_id)
    .fetch_one(&harness.test_pool)
    .await
    .expect("count duplicate semantic transitions");
    let unpublished_jobs = harness.unpublished_job_count().await;
    let remaining_claims = timeout(Duration::from_secs(5), async {
        loop {
            let remaining: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM flektor_node_claims WHERE execution_id = $1",
            )
            .bind(&execution_id)
            .fetch_one(&harness.test_pool)
            .await
            .expect("count claims after durable timer completion");
            if remaining == 0 {
                return remaining;
            }
            TaskYieldNow().await;
        }
    })
    .await
    .expect("timer NodeClaim release within the bounded cleanup window");

    // Assert
    assert_eq!(started["started"], true);
    assert_eq!(drained["drained"], true);
    assert_eq!(drained_status["lifecycle"], "Shutdown");
    assert_eq!(completed["terminal"], true);
    assert_eq!(schedule_status, "fired");
    assert_eq!(unpublished_jobs, 0);
    assert_eq!(duplicate_transitions, 0);
    assert_eq!(remaining_claims, 0);
    assert!(events_after_drain > events_before_drain);
    harness.shutdown().await;
}

#[tokio::test]
async fn lost_start_response_retries_one_semantic_transition() {
    // Arrange
    let harness = ClusterHarness::start(2)
        .await
        .expect("start fixture services and Host processes");

    // Act
    let events_before = harness.event_count(0).await;
    let lost_response = harness.hosts[0]
        .process
        .request("start-lost-response")
        .await;
    let retry = harness.start_work(0).await.expect("retry idempotent start");
    let events_after = harness.event_count(0).await;

    // Assert
    assert!(lost_response.is_err());
    assert_eq!(retry["started"], true);
    assert!(events_after > events_before);
    assert!(events_after - events_before <= 1);
    harness.shutdown().await;
}

#[tokio::test]
async fn external_redelivery_reuses_effect_identity_but_needs_destination_deduplication() {
    // Arrange
    let harness = ClusterHarness::start(2)
        .await
        .expect("start fixture services and Host processes");
    let deduplicating_execution = format!(
        "{}-effect-deduplicating",
        harness.hosts[0].process.environment.owner_id
    );
    let non_deduplicating_execution = format!(
        "{}-effect-non-deduplicating",
        harness.hosts[1].process.environment.owner_id
    );

    // Act
    let deduplicating_started = harness
        .start_effect_work(0, true)
        .await
        .expect("start workflow for deduplicating destination");
    let deduplicating_completed = harness
        .wait_for_execution_id(1, &deduplicating_execution)
        .await;
    harness.effect_destination.wait_for_attempts(true, 2).await;
    let deduplicating_counts = harness.effect_destination.counts(true);

    let non_deduplicating_started = harness
        .start_effect_work(1, false)
        .await
        .expect("start workflow for non-deduplicating destination");
    let non_deduplicating_completed = harness
        .wait_for_execution_id(0, &non_deduplicating_execution)
        .await;
    harness.effect_destination.wait_for_attempts(false, 2).await;
    let non_deduplicating_counts = harness.effect_destination.counts(false);

    // Assert
    assert_eq!(deduplicating_started["started"], true);
    assert_eq!(deduplicating_completed["terminal"], true);
    assert!(deduplicating_counts.0 >= 2);
    assert_eq!(deduplicating_counts.1, 1);
    assert_eq!(non_deduplicating_started["started"], true);
    assert_eq!(non_deduplicating_completed["terminal"], true);
    assert!(non_deduplicating_counts.0 >= 2);
    assert_eq!(non_deduplicating_counts.1, non_deduplicating_counts.0);
    harness.shutdown().await;
}

#[tokio::test]
async fn host_b_finishes_an_effect_that_host_a_applied_before_it_died() {
    // Arrange
    let mut harness = ClusterHarness::start(2)
        .await
        .expect("start fixture services and Host processes");
    let execution_id = harness.hold_effect_on_host_a().await;

    // Act
    let died_at = Instant::now();
    harness.kill(0).await;
    let reclaim = harness.wait_for_effect_reclaim(&execution_id).await;
    let completed = harness
        .wait_for_execution_terminal_on_host_b(&execution_id)
        .await;
    let recovered_after = died_at.elapsed();
    let (attempts, applied) = harness.effect_counts(true);

    // Assert
    eprintln!(
        "Host death after the effect: second attempt after {} ms, terminal after {} ms",
        reclaim.duration_since(died_at).as_millis(),
        recovered_after.as_millis()
    );
    assert_eq!(completed["status"], "Succeeded", "{completed}");
    assert_eq!((attempts, applied), (2, 1));
    harness.shutdown().await;
}

#[tokio::test]
async fn a_late_acknowledgement_cannot_advance_work_that_host_b_took_over() {
    // Arrange
    let harness = ClusterHarness::start(2)
        .await
        .expect("start fixture services and Host processes");
    let execution_id = harness.hold_effect_on_host_a().await;

    // Act
    // Without PostgreSQL alone, Host A stays in the consumer group and can keep the job's partition.
    let isolated_at = Instant::now();
    harness.partition(0, Dependency::Postgres, ProxyMode::Drop);
    harness.partition(0, Dependency::Kafka, ProxyMode::Drop);
    let reclaim = harness.wait_for_effect_reclaim(&execution_id).await;
    let completed = harness
        .wait_for_execution_terminal_on_host_b(&execution_id)
        .await;
    let recovered_after = isolated_at.elapsed();
    let events_after_takeover = harness.event_count_for(&execution_id).await;
    harness.partition(0, Dependency::Postgres, ProxyMode::Pass);
    harness.partition(0, Dependency::Kafka, ProxyMode::Pass);
    harness.effect_destination.release_first_acknowledgement();
    let rejoined = harness.wait_for_ready(0).await;
    TimeSleep(Duration::from_secs(2)).await;
    let events_after_late_acknowledgement = harness.event_count_for(&execution_id).await;
    let (attempts, applied) = harness.effect_counts(true);

    // Assert
    eprintln!(
        "isolated Host: second attempt after {} ms, terminal after {} ms",
        reclaim.duration_since(isolated_at).as_millis(),
        recovered_after.as_millis()
    );
    assert_eq!(completed["status"], "Succeeded", "{completed}");
    assert_eq!(rejoined["ready"], true);
    assert_eq!(events_after_late_acknowledgement, events_after_takeover);
    assert_eq!((attempts, applied), (2, 1));
    harness.shutdown().await;
}

#[tokio::test]
async fn kafka_and_redis_fault_proxies_are_scoped_to_each_host() {
    // Arrange
    let harness = ClusterHarness::start(2)
        .await
        .expect("start fixture services and Host processes");
    assert_eq!(
        harness.start_work(1).await.expect("start Host B work")["started"],
        true
    );

    // Act
    harness.partition(0, Dependency::Kafka, ProxyMode::Drop);
    let served_during_kafka_partition = harness
        .start_work(1)
        .await
        .expect("Host B serves while Host A is isolated from Kafka");
    harness.partition(0, Dependency::Kafka, ProxyMode::Pass);
    harness.partition(0, Dependency::Redis, ProxyMode::Reset);
    let served_during_redis_partition = harness
        .start_work(1)
        .await
        .expect("Host B serves while Host A is isolated from Redis");
    let healthy_host = harness.status(1).await.expect("read Host B status");

    // Assert
    assert_eq!(served_during_kafka_partition["started"], true);
    assert_eq!(served_during_redis_partition["started"], true);
    assert_eq!(healthy_host["alive"], true);
    assert_eq!(healthy_host["ready"], true);
    harness.shutdown().await;
}

#[tokio::test]
async fn partition_from_redis_fails_flow_control_closed_without_widening_quota() {
    // Arrange
    let harness = ClusterHarness::start(2)
        .await
        .expect("start fixture services and Host processes");
    let host_a_store = flow_control_store(&harness.hosts[0].process.environment)
        .await
        .expect("connect Host A flow-control store");
    let host_b_store = flow_control_store(&harness.hosts[1].process.environment)
        .await
        .expect("connect Host B flow-control store");
    let context = NodeContext::new();
    let first = host_b_store
        .admit(&context, flow_control_request("redis-quota-first"))
        .await
        .expect("first admission consumes the shared quota");
    let full_quota = host_b_store
        .admit(&context, flow_control_request("redis-quota-second"))
        .await
        .expect("second admission observes the shared quota");

    // Act
    harness.partition(0, Dependency::Redis, ProxyMode::Reset);
    let isolated_admission = timeout(
        Duration::from_secs(5),
        host_a_store.admit(&context, flow_control_request("redis-quota-isolated")),
    )
    .await;
    let fails_closed = match isolated_admission {
        Ok(Err(_)) | Err(_) => true,
        Ok(Ok(_)) => false,
    };
    let quota_after_partition = host_b_store
        .admit(&context, flow_control_request("redis-quota-third"))
        .await
        .expect("healthy Host B still observes the shared quota");

    // Assert
    assert!(matches!(first, FlowControlAdmission::Granted { .. }));
    assert!(matches!(full_quota, FlowControlAdmission::Rejected { .. }));
    assert!(fails_closed);
    assert!(matches!(
        quota_after_partition,
        FlowControlAdmission::Rejected { .. }
    ));
    harness.shutdown().await;
}

async fn flow_control_store(
    environment: &HostEnvironment,
) -> Result<RedisFlowControlStore, String> {
    let options = RedisOptions::new(environment.redis_url.clone())
        .map_err(|_| "invalid Redis fixture URL".to_owned())?
        .with_scope("cluster-test", environment.redis_scope.clone())
        .with_timeouts(Duration::from_secs(2), Duration::from_secs(1))
        .map_err(|_| "invalid Redis fixture timeouts".to_owned())?;
    let redis = RedisControlPlane::connect(options, &FixtureSecrets(String::new()))
        .await
        .map_err(|_| "Redis flow-control connection failed".to_owned())?;
    Ok(RedisFlowControlStore::new(redis))
}

fn flow_control_request(execution_id: &str) -> FlowControlAdmissionRequest {
    FlowControlAdmissionRequest {
        namespace: "cluster-test".into(),
        environment: "integration".into(),
        workflow_id: "redis-flow-control-fixture".into(),
        directive: FlowControlDirective::RateLimit {
            limit: 1,
            period_ms: 60_000,
        },
        key: Some("shared-quota".into()),
        execution: ExecutionRef::new(execution_id, "run-0").expect("valid execution ref"),
        now: Utc::now(),
        payload: None,
        idempotency_key: None,
    }
}

#[tokio::test]
async fn fault_proxy_supports_pass_delay_drop_and_reset_modes() {
    // Arrange
    let target = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("target listener");
    let target_address = target.local_addr().expect("target address");
    let target_task = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = target.accept().await else {
                break;
            };
            tokio::spawn(async move {
                let _ = stream.write_all(b"ok\n").await;
            });
        }
    });
    let proxy = FaultProxy::start(target_address)
        .await
        .expect("start TCP fault proxy");

    // Act
    let pass = proxy_probe(proxy.address()).await;
    let delay_observed = proxy.delay_observed.notified();
    proxy.set_mode(ProxyMode::Delay);
    let delay_probe = tokio::spawn(proxy_probe(proxy.address()));
    timeout(Duration::from_secs(2), delay_observed)
        .await
        .expect("proxy accepts the delayed connection");
    let delay_is_blocked = !delay_probe.is_finished();
    proxy.set_mode(ProxyMode::Pass);
    let delay = delay_probe.await.expect("delayed probe task");
    proxy.set_mode(ProxyMode::Drop);
    let dropped = proxy_probe(proxy.address()).await;
    proxy.set_mode(ProxyMode::Reset);
    let reset = proxy_probe(proxy.address()).await;

    // Assert
    assert_eq!(pass, b"ok\n");
    assert!(delay_is_blocked);
    assert_eq!(delay, b"ok\n");
    assert!(dropped.is_empty());
    assert!(reset.is_empty());
    target_task.abort();
}

async fn proxy_probe(address: SocketAddr) -> Vec<u8> {
    let mut stream = TcpStream::connect(address).await.expect("connect to proxy");
    let mut bytes = Vec::new();
    let result = timeout(
        Duration::from_secs(2),
        IoAsyncReadExt::read_to_end(&mut stream, &mut bytes),
    )
    .await
    .expect("proxy response timeout");
    if let Err(error) = result {
        assert_eq!(error.kind(), IoErrorKind::ConnectionReset);
    }
    bytes
}

struct CapacityCampaign {
    operations: usize,
    run_id: String,
    timer_durations_ms: Vec<u64>,
    duration_table_checksum: String,
    duration_table_moments: Value,
}

impl CapacityCampaign {
    async fn measure_topology(&self, host_count: usize) -> CapacityTopology {
        let harness = ClusterHarness::start(host_count)
            .await
            .expect("start durable capacity topology");
        let campaign_started = Instant::now();
        let mut executions = Vec::with_capacity(self.operations);
        let mut latencies_ms = Vec::with_capacity(self.operations);

        for operation in 0..self.operations {
            let host = operation % host_count;
            let suffix = format!("cap-{}-{operation}", self.run_id);
            let submitted_at = Instant::now();
            let started = harness
                .start_work_with_suffix(host, &suffix)
                .await
                .expect("submit durable capacity operation");
            assert_eq!(started["started"], true, "{started}");
            let execution_id = format!(
                "{}-{suffix}",
                harness.hosts[host].process.environment.owner_id
            );
            executions.push((execution_id, submitted_at));
        }

        for (execution_id, submitted_at) in &executions {
            harness.wait_for_execution_id(0, execution_id).await;
            latencies_ms.push(submitted_at.elapsed().as_secs_f64() * 1_000.0);
        }

        let before_redelivery_probe = harness.effect_counts(true);
        let redelivery_suffix = format!("cap-{}-redelivery", self.run_id);
        let effect_started = harness
            .start_effect_work_with_suffix(0, true, &redelivery_suffix)
            .await
            .expect("submit idempotent redelivery probe");
        assert_eq!(effect_started["started"], true, "{effect_started}");
        let effect_execution_id = format!(
            "{}-{redelivery_suffix}",
            harness.hosts[0].process.environment.owner_id
        );
        harness.wait_for_execution_id(0, &effect_execution_id).await;
        harness
            .effect_destination
            .wait_for_attempts(true, before_redelivery_probe.0 + 2)
            .await;
        let after_redelivery_probe = harness.effect_counts(true);
        let redelivery_attempts = after_redelivery_probe
            .0
            .saturating_sub(before_redelivery_probe.0)
            .saturating_sub(1);
        let applied_effects = after_redelivery_probe
            .1
            .saturating_sub(before_redelivery_probe.1);
        let execution_ids = executions
            .iter()
            .map(|(execution_id, _)| execution_id.clone())
            .collect::<Vec<_>>();
        let reclaimed_node_claims = harness.reclaimed_node_claims(&execution_ids, 2).await;
        harness.wait_for_published_jobs().await;
        let pending_outbox = harness.unpublished_job_count().await;
        let elapsed_seconds = campaign_started.elapsed().as_secs_f64();
        harness.shutdown().await;

        CapacityTopology {
            hosts: host_count,
            profile: "end-immediate".into(),
            operations: self.operations,
            elapsed_seconds,
            latencies_ms,
            redelivery_attempts,
            applied_effects,
            reclaimed_node_claims,
            pending_outbox,
        }
    }

    async fn measure_timer_topology(&self, host_count: usize) -> CapacityTopology {
        let harness = ClusterHarness::start(host_count)
            .await
            .expect("start durable timer capacity topology");
        let campaign_started = Instant::now();
        let mut executions = Vec::with_capacity(self.operations);
        let mut latencies_ms = Vec::with_capacity(self.operations);

        for operation in 0..self.operations {
            let host = operation % host_count;
            let duration_ms = self.timer_durations_ms[operation];
            let suffix = format!("cap-{}-timer-{operation}", self.run_id);
            let submitted_at = Instant::now();
            let started = harness
                .start_capacity_timer_work_with_suffix(host, duration_ms, &suffix)
                .await
                .expect("submit durable timer capacity operation");
            assert_eq!(started["started"], true, "{started}");
            let execution_id = format!(
                "{}-{suffix}",
                harness.hosts[host].process.environment.owner_id
            );
            executions.push((execution_id, submitted_at));
        }

        for (execution_id, submitted_at) in &executions {
            harness.wait_for_execution_id(0, execution_id).await;
            latencies_ms.push(submitted_at.elapsed().as_secs_f64() * 1_000.0);
        }

        let execution_ids = executions
            .iter()
            .map(|(execution_id, _)| execution_id.clone())
            .collect::<Vec<_>>();
        let reclaimed_node_claims = harness.reclaimed_node_claims(&execution_ids, 3).await;
        harness.wait_for_published_jobs().await;
        let pending_outbox = harness.unpublished_job_count().await;
        let elapsed_seconds = campaign_started.elapsed().as_secs_f64();
        harness.shutdown().await;

        CapacityTopology {
            hosts: host_count,
            profile: "timer-x1-y02".into(),
            operations: self.operations,
            elapsed_seconds,
            latencies_ms,
            redelivery_attempts: 0,
            applied_effects: 0,
            reclaimed_node_claims,
            pending_outbox,
        }
    }

    fn report(
        &self,
        end_topologies: &[CapacityTopology],
        timer_topologies: &[CapacityTopology],
    ) -> Value {
        json!({
            "schemaVersion": 1,
            "campaign": "durable single-region Host comparison",
            "runId": self.run_id,
            "observedAt": Utc::now(),
            "headRevision": CampaignMetadata::git_revision(),
            "workingTreeDirty": CampaignMetadata::working_tree_dirty(),
            "hardware": CampaignMetadata::hardware(),
            "toolchain": CampaignMetadata::toolchain(),
            "profile": "durable-production",
            "operationsPerTopology": self.operations,
            "durationTable": {
                "profile": "timer-x1-y02",
                "count": self.timer_durations_ms.len(),
                "checksumSha256": self.duration_table_checksum,
                "effectiveMoments": self.duration_table_moments
            },
            "workloadMatrix": {
                "endImmediate": {
                    "status": "measured",
                    "results": end_topologies.iter().map(CapacityTopology::report).collect::<Vec<_>>()
                },
                "timer": {
                    "status": "measured",
                    "results": timer_topologies.iter().map(CapacityTopology::report).collect::<Vec<_>>()
                },
                "blocking-x5-y1": {
                    "status": "not_supported",
                    "reason": "The durable Host fixture does not compose the HTTP connector and latency fixture for this timer profile."
                },
                "mixed-service-x5-y1": {
                    "status": "not_supported",
                    "reason": "The durable Host fixture does not compose the HTTP connector and latency fixture for this timer profile."
                }
            },
            "measurementNotes": [
                "Every topology runs the same immediate end-workflow and seeded timer duration table against local PostgreSQL/Kafka/Redis Testcontainers.",
                "Blocking and mixed-service workloads are reported unsupported rather than replaced because the durable Host fixture does not compose their HTTP connector fixture.",
                "Redelivery is measured by one fixture destination probe with an intentionally lost first acknowledgement; its stable effect key is deduplicated by the fixture destination.",
                "Node-claim reclaims are measured from execution fence counters using each workload's known number of node claims.",
                "These local fixture measurements are comparative observations, not production SLOs or scale guarantees."
            ]
        })
    }
}

struct CapacityTopology {
    hosts: usize,
    profile: String,
    operations: usize,
    elapsed_seconds: f64,
    latencies_ms: Vec<f64>,
    redelivery_attempts: u64,
    applied_effects: u64,
    reclaimed_node_claims: i64,
    pending_outbox: i64,
}

#[derive(Clone, Copy)]
struct CapacityMatrixProfile {
    name: &'static str,
    mean_seconds: f64,
    std_seconds: f64,
    maximum_seconds: f64,
}

const TIMER_MATRIX: [CapacityMatrixProfile; 5] = [
    CapacityMatrixProfile {
        name: "timer-x0-2-y0-05",
        mean_seconds: 0.2,
        std_seconds: 0.05,
        maximum_seconds: 0.5,
    },
    CapacityMatrixProfile {
        name: "timer-x1-y0-2",
        mean_seconds: 1.0,
        std_seconds: 0.2,
        maximum_seconds: 2.2,
    },
    CapacityMatrixProfile {
        name: "timer-x5-y1",
        mean_seconds: 5.0,
        std_seconds: 1.0,
        maximum_seconds: 11.0,
    },
    CapacityMatrixProfile {
        name: "timer-x20-y4",
        mean_seconds: 20.0,
        std_seconds: 4.0,
        maximum_seconds: 44.0,
    },
    CapacityMatrixProfile {
        name: "timer-x60-y12",
        mean_seconds: 60.0,
        std_seconds: 12.0,
        maximum_seconds: 132.0,
    },
];

const MIN_REPRESENTATIVE_QUEUE_LATENCY_SAMPLES: u64 = 100;

#[derive(Clone, Copy)]
enum CapacityArrivalPhase {
    RampUp,
    Warmup,
    Measurement,
}

struct CapacityArrival {
    offset: Duration,
    phase: CapacityArrivalPhase,
}

struct CapacityMatrixTopologyInput<'a> {
    run_id: &'a str,
    profile_index: usize,
    profile: CapacityMatrixProfile,
    duration_table: &'a [u64],
    duration_checksum: &'a str,
    duration_moments: &'a Value,
    host_count: usize,
    rate_per_second: f64,
    window_seconds: usize,
    smoke: bool,
}

fn capacity_arrivals(
    profile: CapacityMatrixProfile,
    rate_per_second: f64,
    window_seconds: usize,
    smoke: bool,
) -> Vec<CapacityArrival> {
    let ramp_seconds = if smoke { 1.0 } else { 60.0 };
    let warmup_seconds = if smoke {
        0.0
    } else {
        profile.mean_seconds + 3.0 * profile.std_seconds
    };
    let measurement_seconds = window_seconds as f64;
    let initial_rate = rate_per_second.min(1.0);
    let rate_slope = (rate_per_second - initial_rate) / ramp_seconds;
    let ramp_arrivals = (((initial_rate + rate_per_second) / 2.0) * ramp_seconds).floor() as usize;
    let constant_seconds = warmup_seconds + measurement_seconds;
    let constant_arrivals = (rate_per_second * constant_seconds).ceil() as usize;
    let mut arrivals = Vec::with_capacity(ramp_arrivals.saturating_add(constant_arrivals));

    for arrival in 1..=ramp_arrivals {
        let target = arrival as f64;
        let elapsed = if rate_slope == 0.0 {
            target / rate_per_second
        } else {
            ((initial_rate * initial_rate + 2.0 * rate_slope * target).sqrt() - initial_rate)
                / rate_slope
        };
        if elapsed < ramp_seconds {
            arrivals.push(CapacityArrival {
                offset: Duration::from_secs_f64(elapsed),
                phase: CapacityArrivalPhase::RampUp,
            });
        }
    }

    for arrival in 0..constant_arrivals {
        let elapsed = arrival as f64 / rate_per_second;
        if elapsed >= constant_seconds {
            break;
        }
        arrivals.push(CapacityArrival {
            offset: Duration::from_secs_f64(ramp_seconds + elapsed),
            phase: if elapsed < warmup_seconds {
                CapacityArrivalPhase::Warmup
            } else {
                CapacityArrivalPhase::Measurement
            },
        });
    }

    arrivals
}

#[test]
fn capacity_matrix_uses_seeded_timer_pairs_and_ordered_load_phases() {
    // Arrange
    let profile = TIMER_MATRIX[1];

    // Act
    let arrivals = capacity_arrivals(profile, 10.0, 30, false);

    // Assert
    assert!(!arrivals.is_empty());
    assert!(matches!(arrivals[0].phase, CapacityArrivalPhase::RampUp));
    assert!(
        arrivals
            .iter()
            .any(|arrival| matches!(arrival.phase, CapacityArrivalPhase::Warmup))
    );
    assert!(
        arrivals
            .iter()
            .any(|arrival| matches!(arrival.phase, CapacityArrivalPhase::Measurement))
    );
    assert!(
        arrivals
            .windows(2)
            .all(|window| window[0].offset < window[1].offset)
    );
    assert!(
        arrivals
            .iter()
            .all(|arrival| { arrival.offset <= Duration::from_secs(60 + 30 + 2) })
    );
    assert_eq!(
        TIMER_MATRIX.map(|matrix_profile| (
            matrix_profile.mean_seconds,
            matrix_profile.std_seconds,
            matrix_profile.maximum_seconds,
        )),
        [
            (0.2, 0.05, 0.5),
            (1.0, 0.2, 2.2),
            (5.0, 1.0, 11.0),
            (20.0, 4.0, 44.0),
            (60.0, 12.0, 132.0),
        ]
    );
}

#[test]
fn capacity_matrix_smoke_schedules_the_requested_measurement_window() {
    // Arrange
    let profile = TIMER_MATRIX[0];

    // Act
    let arrivals = capacity_arrivals(profile, 1.0, 5, true);

    // Assert
    assert_eq!(arrivals.len(), 5);
    assert!(
        arrivals
            .iter()
            .all(|arrival| matches!(arrival.phase, CapacityArrivalPhase::Measurement))
    );
    assert!(
        arrivals
            .windows(2)
            .all(|window| window[0].offset < window[1].offset)
    );
}

#[derive(Default)]
struct CapacityAdmissionStats {
    admitted: usize,
    rejected: usize,
    transport_failures: usize,
    task_failures: usize,
    dropped_iterations: usize,
    measurement_admitted: usize,
    measurement_rejected: usize,
    measurement_transport_failures: usize,
    measurement_dropped_iterations: usize,
    max_in_flight: usize,
}

fn percentile_ms(values: &[f64], percentile: f64) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    let mut ordered = values.to_vec();
    ordered.sort_by(f64::total_cmp);
    let index = ((percentile * ordered.len() as f64).ceil() as usize)
        .saturating_sub(1)
        .min(ordered.len() - 1);
    ordered[index]
}

fn percentile_ms_or_null(values: &[f64], percentile: f64) -> Value {
    if values.is_empty() {
        Value::Null
    } else {
        json!(percentile_ms(values, percentile))
    }
}

fn record_capacity_result(
    operation: usize,
    result: Result<Value, String>,
    arrivals: &[CapacityArrival],
    stats: &mut CapacityAdmissionStats,
) {
    let measurement_operation = arrivals
        .get(operation)
        .is_some_and(|arrival| matches!(arrival.phase, CapacityArrivalPhase::Measurement));
    match result {
        Ok(response) if response["started"] == true => {
            stats.admitted += 1;
            if measurement_operation {
                stats.measurement_admitted += 1;
            }
        }
        Ok(_) => {
            stats.rejected += 1;
            if measurement_operation {
                stats.measurement_rejected += 1;
            }
        }
        Err(_) => {
            stats.transport_failures += 1;
            if measurement_operation {
                stats.measurement_transport_failures += 1;
            }
        }
    }
}

async fn record_capacity_admission(
    tasks: &mut TaskJoinSet<(usize, Result<Value, String>)>,
    arrivals: &[CapacityArrival],
    stats: &mut CapacityAdmissionStats,
) {
    if let Some(result) = tasks.join_next().await {
        match result {
            Ok((operation, result)) => record_capacity_result(operation, result, arrivals, stats),
            Err(_) => stats.task_failures += 1,
        }
    }
}

async fn reclaimed_node_claims_for_pattern(
    harness: &ClusterHarness,
    execution_pattern: &str,
    next_fence_after_claims: i64,
) -> i64 {
    sqlx::query_scalar(
        "SELECT COALESCE(SUM(next_fence - $1), 0)::BIGINT
         FROM flektor_execution_fence_counters
         WHERE execution_id LIKE $2 AND run_id = 'run-0' AND next_fence > $1",
    )
    .bind(next_fence_after_claims)
    .bind(execution_pattern)
    .fetch_one(&harness.test_pool)
    .await
    .expect("count reclaimed execution claims for capacity matrix")
}

async fn measure_capacity_matrix_topology(input: CapacityMatrixTopologyInput<'_>) -> Value {
    let CapacityMatrixTopologyInput {
        run_id,
        profile_index,
        profile,
        duration_table,
        duration_checksum,
        duration_moments,
        host_count,
        rate_per_second,
        window_seconds,
        smoke,
    } = input;
    let harness = ClusterHarness::start(host_count)
        .await
        .expect("start durable open-load capacity topology");
    for host in 0..host_count {
        harness.wait_for_ready(host).await;
    }
    let before_redelivery_probe = harness.effect_counts(true);
    let redelivery_suffix = format!("cap-{run_id}-p{profile_index}-h{host_count}-redelivery");
    let effect_started = harness
        .start_effect_work_with_suffix(0, true, &redelivery_suffix)
        .await
        .expect("submit idempotent open-load redelivery probe");
    assert_eq!(effect_started["started"], true, "{effect_started}");
    let effect_execution_id = format!(
        "{}-{redelivery_suffix}",
        harness.hosts[0].process.environment.owner_id
    );
    harness.wait_for_execution_id(0, &effect_execution_id).await;
    harness
        .effect_destination
        .wait_for_attempts(true, before_redelivery_probe.0 + 2)
        .await;
    let after_redelivery_probe = harness.effect_counts(true);
    let redelivery_attempts = after_redelivery_probe
        .0
        .saturating_sub(before_redelivery_probe.0)
        .saturating_sub(1);
    let applied_effects = after_redelivery_probe
        .1
        .saturating_sub(before_redelivery_probe.1);
    let arrivals = capacity_arrivals(profile, rate_per_second, window_seconds, smoke);
    assert!(duration_table.len() >= arrivals.len());
    let wall_started_at = Utc::now();
    let monotonic_started_at = TimeInstant::now();
    let measurement_seconds = window_seconds as f64;
    let warmup_seconds = if smoke {
        0.0
    } else {
        profile.mean_seconds + 3.0 * profile.std_seconds
    };
    let mut scheduled_at = Vec::with_capacity(arrivals.len());
    let mut schedule_lateness_ms = Vec::with_capacity(arrivals.len());
    let mut stats = CapacityAdmissionStats::default();
    let mut tasks = TaskJoinSet::new();
    const MAX_IN_FLIGHT: usize = 259;

    for (operation, arrival) in arrivals.iter().enumerate() {
        let due = monotonic_started_at + arrival.offset;
        TimeSleepUntil(due).await;
        let now = TimeInstant::now();
        let lateness = now.saturating_duration_since(due);
        schedule_lateness_ms.push(lateness.as_secs_f64() * 1_000.0);
        scheduled_at.push(
            wall_started_at
                + chrono::Duration::from_std(arrival.offset)
                    .expect("capacity schedule offset fits UTC duration"),
        );
        while tasks.len() >= MAX_IN_FLIGHT {
            if let Some(result) = tasks.try_join_next() {
                match result {
                    Ok((operation, result)) => {
                        record_capacity_result(operation, result, &arrivals, &mut stats)
                    }
                    Err(_) => stats.task_failures += 1,
                }
            } else {
                break;
            }
        }
        if lateness > Duration::from_secs(1) || tasks.len() >= MAX_IN_FLIGHT {
            stats.dropped_iterations += 1;
            if matches!(arrival.phase, CapacityArrivalPhase::Measurement) {
                stats.measurement_dropped_iterations += 1;
            }
            continue;
        }

        let host = operation % host_count;
        let duration_ms = duration_table[operation];
        let suffix = format!("cap-{run_id}-p{profile_index}-h{host_count}-{operation}");
        let command = format!("start-capacity-timer {duration_ms} {suffix}");
        let address = harness.hosts[host].process.address;
        tasks.spawn(async move {
            (
                operation,
                HostProcess::request_to_with_timeout(address, command, Duration::from_secs(30))
                    .await,
            )
        });
        stats.max_in_flight = stats.max_in_flight.max(tasks.len());
    }
    while !tasks.is_empty() {
        record_capacity_admission(&mut tasks, &arrivals, &mut stats).await;
    }

    let execution_pattern = format!("%-cap-{run_id}-p{profile_index}-h{host_count}-%");
    let drain_started_at = Instant::now();
    let mut drain_timed_out = false;
    let rows = loop {
        let rows = sqlx::query_as::<
            _,
            (
                String,
                String,
                Option<chrono::DateTime<Utc>>,
                Option<chrono::DateTime<Utc>>,
            ),
        >(
            "SELECT execution_id, status, started_at, finished_at
             FROM flektor_executions
             WHERE workflow_id = 'cluster-capacity-timer' AND execution_id LIKE $1",
        )
        .bind(&execution_pattern)
        .fetch_all(&harness.test_pool)
        .await
        .expect("read capacity matrix execution outcomes");
        let terminal = rows
            .iter()
            .filter(|(_, status, _, _)| {
                matches!(status.as_str(), "succeeded" | "failed" | "cancelled")
            })
            .count();
        if terminal >= stats.admitted {
            break rows;
        }
        if drain_started_at.elapsed() >= Duration::from_secs(300) {
            drain_timed_out = true;
            break rows;
        }
        TimeSleep(Duration::from_secs(1)).await;
    };

    let mut succeeded = 0usize;
    let mut failed = 0usize;
    let mut incomplete = 0usize;
    let mut measurement_completed = 0usize;
    let mut measurement_succeeded = 0usize;
    let mut measurement_failed = 0usize;
    let mut measurement_started = 0usize;
    let mut end_to_end_latency_ms = Vec::new();
    let mut queue_latency_ms = Vec::new();
    for (execution_id, status, started_at, finished_at) in &rows {
        let operation = execution_id
            .rsplit('-')
            .next()
            .and_then(|value| value.parse::<usize>().ok());
        let measurement_operation = operation
            .and_then(|index| arrivals.get(index))
            .is_some_and(|arrival| matches!(arrival.phase, CapacityArrivalPhase::Measurement));
        if measurement_operation
            && let (Some(index), Some(started_at)) = (operation, started_at)
            && let Some(requested_at) = scheduled_at.get(index)
        {
            measurement_started += 1;
            queue_latency_ms.push(
                started_at
                    .timestamp_micros()
                    .saturating_sub(requested_at.timestamp_micros()) as f64
                    / 1_000.0,
            );
        }
        let terminal = matches!(status.as_str(), "succeeded" | "failed" | "cancelled");
        if !terminal {
            incomplete += 1;
            continue;
        }
        if status == "succeeded" {
            succeeded += 1;
        } else {
            failed += 1;
        }
        if measurement_operation {
            measurement_completed += 1;
            if status == "succeeded" {
                measurement_succeeded += 1;
            } else {
                measurement_failed += 1;
            }
        }
        if measurement_operation
            && let (Some(index), Some(finished_at)) = (operation, finished_at)
            && let Some(requested_at) = scheduled_at.get(index)
        {
            end_to_end_latency_ms.push(
                finished_at
                    .timestamp_micros()
                    .saturating_sub(requested_at.timestamp_micros()) as f64
                    / 1_000.0,
            );
        }
    }

    let reclaimed_node_claims =
        reclaimed_node_claims_for_pattern(&harness, &execution_pattern, 3).await;
    let pending_outbox = harness.unpublished_job_count().await;
    harness.shutdown().await;

    let measurement_terminal_throughput_per_second =
        measurement_completed as f64 / measurement_seconds;
    let measurement_success_throughput_per_second =
        measurement_succeeded as f64 / measurement_seconds;
    let schedule_lateness_p99_ms = percentile_ms(&schedule_lateness_ms, 0.99);
    let schedule_lateness_max_ms = schedule_lateness_ms
        .iter()
        .copied()
        .max_by(f64::total_cmp)
        .unwrap_or_default();
    const MAX_SCHEDULE_LATENESS_P99_MS: f64 = 100.0;
    const MAX_SCHEDULE_LATENESS_MS: f64 = 1_000.0;
    let load_generator_valid = stats.dropped_iterations == 0
        && stats.transport_failures == 0
        && stats.task_failures == 0
        && schedule_lateness_p99_ms <= MAX_SCHEDULE_LATENESS_P99_MS
        && schedule_lateness_max_ms <= MAX_SCHEDULE_LATENESS_MS;
    let all_starts_admitted = stats.rejected == 0
        && stats.transport_failures == 0
        && stats.task_failures == 0
        && stats.dropped_iterations == 0;
    let executions_complete = rows.len() == stats.admitted && incomplete == 0 && !drain_timed_out;
    let capacity_outcome = if stats.rejected > 0 {
        "saturated"
    } else if failed > 0 {
        "workflow_failures"
    } else if drain_timed_out || incomplete > 0 {
        "backlog_observed"
    } else {
        "no_rejections_observed"
    };
    let topology_status = capacity_matrix_topology_status(
        load_generator_valid,
        drain_timed_out,
        incomplete,
        failed,
        stats.rejected,
    );
    json!({
        "profile": profile.name,
        "hosts": host_count,
        "ratePerSecond": rate_per_second,
        "rampUpSeconds": if smoke { 1.0 } else { 60.0 },
        "warmupSeconds": warmup_seconds,
        "measurementSeconds": measurement_seconds,
        "scheduled": arrivals.len(),
        "scheduledByPhase": {
            "rampUp": arrivals.iter().filter(|arrival| matches!(arrival.phase, CapacityArrivalPhase::RampUp)).count(),
            "warmup": arrivals.iter().filter(|arrival| matches!(arrival.phase, CapacityArrivalPhase::Warmup)).count(),
            "measurement": arrivals.iter().filter(|arrival| matches!(arrival.phase, CapacityArrivalPhase::Measurement)).count()
        },
        "measurementScheduled": arrivals.iter().filter(|arrival| matches!(arrival.phase, CapacityArrivalPhase::Measurement)).count(),
        "measurementAdmissions": {
            "scheduled": arrivals.iter().filter(|arrival| matches!(arrival.phase, CapacityArrivalPhase::Measurement)).count(),
            "admitted": stats.measurement_admitted,
            "rejected": stats.measurement_rejected,
            "transportFailures": stats.measurement_transport_failures,
            "droppedIterations": stats.measurement_dropped_iterations
        },
        "admitted": stats.admitted,
        "allStartsAdmitted": all_starts_admitted,
        "capacityOutcome": capacity_outcome,
        "topologyStatus": topology_status,
        "rejected": stats.rejected,
        "transportFailures": stats.transport_failures,
        "taskFailures": stats.task_failures,
        "droppedIterations": stats.dropped_iterations,
        "maxInFlightAdmissions": stats.max_in_flight,
        "loadGeneratorValid": load_generator_valid,
        "loadGeneratorValidity": {
            "noDroppedIterations": stats.dropped_iterations == 0,
            "noTransportFailures": stats.transport_failures == 0,
            "noTaskFailures": stats.task_failures == 0,
            "scheduleLatenessP99WithinLimit": schedule_lateness_p99_ms <= MAX_SCHEDULE_LATENESS_P99_MS,
            "scheduleLatenessMaximumWithinLimit": schedule_lateness_max_ms <= MAX_SCHEDULE_LATENESS_MS
        },
        "foundExecutions": rows.len(),
        "succeeded": succeeded,
        "failed": failed,
        "incomplete": incomplete,
        "drainTimedOut": drain_timed_out,
        "measurementTerminal": measurement_completed,
        "measurementStarted": measurement_started,
        "measurementSucceeded": measurement_succeeded,
        "measurementFailed": measurement_failed,
        "measurementLatencySamples": {
            "endToEnd": end_to_end_latency_ms.len(),
            "queue": queue_latency_ms.len()
        },
        "latencyEvidenceStatus": if queue_latency_ms.len() < MIN_REPRESENTATIVE_QUEUE_LATENCY_SAMPLES as usize {
            "insufficient_started_measurement_samples"
        } else if end_to_end_latency_ms.is_empty() {
            "observed_queue_latency_without_terminal_samples"
        } else {
            "observed_queue_and_terminal_measurement_samples"
        },
        "minimumRepresentativeQueueLatencySamples": MIN_REPRESENTATIVE_QUEUE_LATENCY_SAMPLES,
        "measurementCohortTerminalThroughputPerSecond": measurement_terminal_throughput_per_second,
        "measurementCohortSuccessThroughputPerSecond": measurement_success_throughput_per_second,
        "latencyMs": {
            "endToEnd": {
                "p50": percentile_ms_or_null(&end_to_end_latency_ms, 0.50),
                "p95": percentile_ms_or_null(&end_to_end_latency_ms, 0.95),
                "p99": percentile_ms_or_null(&end_to_end_latency_ms, 0.99)
            },
            "queue": {
                "p50": percentile_ms_or_null(&queue_latency_ms, 0.50),
                "p95": percentile_ms_or_null(&queue_latency_ms, 0.95),
                "p99": percentile_ms_or_null(&queue_latency_ms, 0.99)
            },
            "scheduleLateness": {
                "p50": percentile_ms(&schedule_lateness_ms, 0.50),
                "p95": percentile_ms(&schedule_lateness_ms, 0.95),
                "p99": schedule_lateness_p99_ms,
                "max": schedule_lateness_max_ms,
                "validityThresholds": {
                    "p99AtMostMs": MAX_SCHEDULE_LATENESS_P99_MS,
                    "maxAtMostMs": MAX_SCHEDULE_LATENESS_MS
                }
            }
        },
        "redeliveryAttemptsObserved": redelivery_attempts,
        "idempotentEffectsApplied": applied_effects,
        "nodeClaimReclaimsObserved": reclaimed_node_claims,
        "unpublishedOutboxJobsAtEnd": pending_outbox,
        "durationTable": {
            "count": duration_table.len(),
            "checksumSha256": duration_checksum,
            "effectiveMoments": duration_moments
        },
        "executionDrainComplete": executions_complete,
        "acceptanceEvidence": false,
        "campaignElapsedSeconds": monotonic_started_at.elapsed().as_secs_f64()
    })
}

fn write_capacity_matrix_report(report_path: &Path, report: &Value) {
    fs::create_dir_all(
        report_path
            .parent()
            .expect("matrix report parent directory"),
    )
    .expect("create matrix report directory");
    let temporary_path = report_path.with_extension("json.tmp");
    fs::write(
        &temporary_path,
        format!(
            "{}\n",
            serde_json::to_string_pretty(report).expect("capacity matrix JSON")
        ),
    )
    .expect("write capacity matrix report snapshot");
    fs::rename(&temporary_path, report_path).expect("publish capacity matrix report snapshot");
}

fn capacity_matrix_topology_has_valid_generator(topology: &Value) -> bool {
    topology["loadGeneratorValid"] == true
}

fn capacity_matrix_topology_status(
    load_generator_valid: bool,
    drain_timed_out: bool,
    incomplete: usize,
    failed: usize,
    rejected: usize,
) -> &'static str {
    if !load_generator_valid {
        "invalid_generator"
    } else if drain_timed_out || incomplete > 0 {
        "backlog_observed"
    } else if failed > 0 {
        "workflow_failures"
    } else if rejected > 0 {
        "saturated"
    } else {
        "complete"
    }
}

fn capacity_matrix_topology_is_complete(topology: &Value) -> bool {
    capacity_matrix_topology_has_valid_generator(topology)
        && topology["foundExecutions"].as_u64().is_some()
        && topology["foundExecutions"].as_u64() == topology["admitted"].as_u64()
        && topology["measurementScheduled"]
            .as_u64()
            .unwrap_or_default()
            > 0
        && topology["measurementAdmissions"]["scheduled"].as_u64()
            == topology["measurementScheduled"].as_u64()
        && topology["measurementAdmissions"]["admitted"]
            .as_u64()
            .unwrap_or_default()
            + topology["measurementAdmissions"]["rejected"]
                .as_u64()
                .unwrap_or_default()
            == topology["measurementScheduled"]
                .as_u64()
                .unwrap_or_default()
        && topology["measurementAdmissions"]["transportFailures"] == 0
        && topology["measurementAdmissions"]["droppedIterations"] == 0
        && topology["measurementSeconds"].as_f64().unwrap_or_default() > 0.0
        && topology["measurementLatencySamples"]["endToEnd"].as_u64()
            == topology["measurementTerminal"].as_u64()
        && topology["measurementLatencySamples"]["queue"].as_u64()
            == topology["measurementStarted"].as_u64()
        && topology["measurementLatencySamples"]["queue"]
            .as_u64()
            .unwrap_or_default()
            >= MIN_REPRESENTATIVE_QUEUE_LATENCY_SAMPLES
        && topology["measurementTerminal"].as_u64().unwrap_or_default()
            <= topology["measurementAdmissions"]["admitted"]
                .as_u64()
                .unwrap_or_default()
        && topology["redeliveryAttemptsObserved"]
            .as_u64()
            .unwrap_or_default()
            > 0
        && topology["idempotentEffectsApplied"] == 1
}

#[test]
fn capacity_matrix_requires_valid_generation_drain_and_redelivery_evidence() {
    // Arrange
    let mut topology = json!({
        "loadGeneratorValid": true,
        "executionDrainComplete": false,
        "foundExecutions": 120,
        "admitted": 120,
        "measurementScheduled": 100,
        "measurementAdmissions": {
            "scheduled": 100,
            "admitted": 100,
            "rejected": 0,
            "transportFailures": 0,
            "droppedIterations": 0
        },
        "measurementSeconds": 900,
        "measurementTerminal": 0,
        "measurementStarted": 100,
        "measurementLatencySamples": {"endToEnd": 0, "queue": 100},
        "redeliveryAttemptsObserved": 1,
        "idempotentEffectsApplied": 1
    });

    // Act
    let valid_topology = capacity_matrix_topology_is_complete(&topology);
    topology["loadGeneratorValid"] = Value::Bool(false);
    let invalid_generator = capacity_matrix_topology_is_complete(&topology);
    topology["loadGeneratorValid"] = Value::Bool(true);
    topology["foundExecutions"] = json!(119);
    let missing_execution = capacity_matrix_topology_is_complete(&topology);
    topology["foundExecutions"] = json!(120);
    topology["measurementScheduled"] = json!(0);
    let no_measurement_arrivals = capacity_matrix_topology_is_complete(&topology);
    topology["measurementScheduled"] = json!(100);
    topology["measurementAdmissions"]["admitted"] = json!(99);
    let unclassified_admission = capacity_matrix_topology_is_complete(&topology);
    topology["measurementAdmissions"]["admitted"] = json!(100);
    topology["measurementLatencySamples"]["queue"] = json!(99);
    let insufficient_queue_latency_samples = capacity_matrix_topology_is_complete(&topology);
    topology["measurementLatencySamples"]["queue"] = json!(100);
    topology["measurementStarted"] = json!(99);
    let queue_latency_count_mismatch = capacity_matrix_topology_is_complete(&topology);
    topology["measurementStarted"] = json!(100);
    topology["measurementTerminal"] = json!(1);
    topology["measurementLatencySamples"]["endToEnd"] = json!(0);
    let missing_terminal_latency = capacity_matrix_topology_is_complete(&topology);
    topology["measurementLatencySamples"]["endToEnd"] = json!(1);
    topology["redeliveryAttemptsObserved"] = json!(0);
    let missing_redelivery = capacity_matrix_topology_is_complete(&topology);

    // Assert
    assert!(valid_topology);
    assert!(!invalid_generator);
    assert!(!missing_execution);
    assert!(!no_measurement_arrivals);
    assert!(!unclassified_admission);
    assert!(!insufficient_queue_latency_samples);
    assert!(!queue_latency_count_mismatch);
    assert!(!missing_terminal_latency);
    assert!(!missing_redelivery);
    assert_eq!(
        capacity_matrix_topology_status(true, true, 152_173, 1, 0),
        "backlog_observed"
    );
    assert_eq!(
        capacity_matrix_topology_status(true, false, 0, 0, 2),
        "saturated"
    );
    assert_eq!(
        capacity_matrix_topology_status(false, true, 12, 0, 0),
        "invalid_generator"
    );
}

#[test]
fn capacity_matrix_reports_missing_latency_samples_as_null() {
    // Arrange
    let samples = [];

    // Act
    let percentile = percentile_ms_or_null(&samples, 0.95);

    // Assert
    assert!(percentile.is_null());
}

impl CapacityTopology {
    fn percentile(&self, percentile: f64) -> f64 {
        let mut ordered = self.latencies_ms.clone();
        ordered.sort_by(f64::total_cmp);
        let index = ((percentile * ordered.len() as f64).ceil() as usize)
            .saturating_sub(1)
            .min(ordered.len() - 1);
        ordered[index]
    }

    fn report(&self) -> Value {
        json!({
            "profile": self.profile,
            "hosts": self.hosts,
            "completed": self.operations,
            "elapsedSeconds": self.elapsed_seconds,
            "throughputPerSecond": self.operations as f64 / self.elapsed_seconds,
            "latencyMs": {
                "p50": self.percentile(0.50),
                "p95": self.percentile(0.95),
                "p99": self.percentile(0.99)
            },
            "redeliveryAttemptsObserved": self.redelivery_attempts,
            "idempotentEffectsApplied": self.applied_effects,
            "nodeClaimReclaimsObserved": self.reclaimed_node_claims,
            "unpublishedOutboxJobsAtEnd": self.pending_outbox
        })
    }
}

struct CampaignMetadata;

impl CampaignMetadata {
    fn command_output(command: &str, args: &[&str]) -> Option<String> {
        let output = ProcessCommand::new(command).args(args).output().ok()?;
        output
            .status
            .success()
            .then(|| String::from_utf8_lossy(&output.stdout).trim().to_owned())
            .filter(|value| !value.is_empty())
    }

    fn git_revision() -> Option<String> {
        Self::command_output("git", &["rev-parse", "HEAD"])
    }

    fn working_tree_dirty() -> bool {
        Self::command_output("git", &["status", "--porcelain"])
            .is_some_and(|status| !status.is_empty())
    }

    fn hardware() -> Value {
        let cpu_model = Self::command_output("sysctl", &["-n", "machdep.cpu.brand_string"])
            .or_else(|| {
                fs::read_to_string("/proc/cpuinfo")
                    .ok()
                    .and_then(|contents| {
                        contents
                            .lines()
                            .find_map(|line| line.strip_prefix("model name\t: ").map(str::to_owned))
                    })
            });
        let memory_bytes = Self::command_output("sysctl", &["-n", "hw.memsize"])
            .and_then(|value| value.parse::<u64>().ok())
            .or_else(|| {
                fs::read_to_string("/proc/meminfo")
                    .ok()
                    .and_then(|contents| {
                        contents.lines().find_map(|line| {
                            line.strip_prefix("MemTotal:")
                                .and_then(|value| value.split_whitespace().next())
                                .and_then(|value| value.parse::<u64>().ok())
                                .map(|kibibytes| kibibytes.saturating_mul(1024))
                        })
                    })
            });
        json!({
            "os": EnvConstsOS,
            "architecture": EnvConstsARCH,
            "kernel": Self::command_output("uname", &["-sr"]),
            "cpuModel": cpu_model,
            "logicalCpuCount": ThreadAvailableParallelism().map(|count| count.get()).ok(),
            "memoryBytes": memory_bytes,
            "dockerServerVersion": Self::command_output(
                "docker",
                &["version", "--format", "{{.Server.Version}}"],
            )
        })
    }

    fn toolchain() -> Option<String> {
        Self::command_output("rustc", &["--version", "--verbose"])
    }
}

#[tokio::test]
#[ignore = "durable capacity campaign requires manual configuration"]
async fn capacity_campaign_compares_single_and_multi_host_curves() {
    // Arrange
    let host_counts = EnvVar("FLEKTOR_CAPACITY_HOSTS")
        .expect("campaign host counts")
        .split(',')
        .map(|host_count| host_count.parse::<usize>().expect("valid host count"))
        .collect::<Vec<_>>();
    assert_eq!(host_counts, [1, 2, 3]);
    let operations = EnvVar("FLEKTOR_CAPACITY_OPERATIONS")
        .expect("campaign operation count")
        .parse::<usize>()
        .expect("valid operation count");
    assert!((1..=10_000).contains(&operations));
    let run_id = EnvVar("FLEKTOR_CAPACITY_RUN_ID").expect("campaign run ID");
    let report_path =
        PathBuf::from(EnvVar("FLEKTOR_CAPACITY_REPORT").expect("campaign report path"));
    let duration_table_path =
        PathBuf::from(EnvVar("FLEKTOR_CAPACITY_DURATION_TABLE").expect("duration table"));
    let duration_table: Value = serde_json::from_slice(
        &fs::read(duration_table_path).expect("read seeded timer duration table"),
    )
    .expect("parse seeded timer duration table");
    let timer_durations_ms = duration_table["durationsMs"]
        .as_array()
        .expect("duration table values")
        .iter()
        .take(operations)
        .map(|duration| duration.as_u64().expect("unsigned timer duration"))
        .collect::<Vec<_>>();
    assert_eq!(timer_durations_ms.len(), operations);
    assert!(
        timer_durations_ms
            .iter()
            .all(|duration| (0..=2_200).contains(duration))
    );
    let duration_table_checksum = duration_table["checksumSha256"]
        .as_str()
        .expect("duration table checksum")
        .to_owned();
    let duration_table_moments = duration_table["effectiveMoments"].clone();
    let campaign = CapacityCampaign {
        operations,
        run_id,
        timer_durations_ms,
        duration_table_checksum,
        duration_table_moments,
    };

    // Act
    let mut end_topologies = Vec::with_capacity(host_counts.len());
    let mut timer_topologies = Vec::with_capacity(host_counts.len());
    for host_count in host_counts {
        end_topologies.push(campaign.measure_topology(host_count).await);
        timer_topologies.push(campaign.measure_timer_topology(host_count).await);
    }
    let report = campaign.report(&end_topologies, &timer_topologies);
    fs::create_dir_all(report_path.parent().expect("report parent directory"))
        .expect("create report directory");
    fs::write(
        &report_path,
        format!(
            "{}\n",
            serde_json::to_string_pretty(&report).expect("campaign JSON")
        ),
    )
    .expect("write campaign report");

    // Assert
    assert_eq!(end_topologies.len(), 3);
    assert_eq!(timer_topologies.len(), 3);
    assert!(end_topologies.iter().all(|topology| {
        topology.redelivery_attempts > 0
            && topology.applied_effects == 1
            && topology.reclaimed_node_claims == 0
            && topology.pending_outbox == 0
            && topology.elapsed_seconds > 0.0
    }));
    assert!(timer_topologies.iter().all(|topology| {
        topology.profile == "timer-x1-y02"
            && topology.redelivery_attempts == 0
            && topology.reclaimed_node_claims == 0
            && topology.pending_outbox == 0
            && topology.elapsed_seconds > 0.0
    }));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "open-load durable capacity matrix requires manual configuration"]
async fn open_load_capacity_matrix_compares_single_and_multi_host_curves() {
    // Arrange
    let run_id = EnvVar("FLEKTOR_CAPACITY_MATRIX_RUN_ID").expect("matrix run ID");
    assert!(!run_id.is_empty() && run_id.len() <= 32);
    assert!(
        run_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
    );
    let table_directory = PathBuf::from(
        EnvVar("FLEKTOR_CAPACITY_MATRIX_TABLE_DIRECTORY").expect("matrix duration table directory"),
    );
    let report_path =
        PathBuf::from(EnvVar("FLEKTOR_CAPACITY_MATRIX_REPORT").expect("matrix report path"));
    assert!(!report_path.exists(), "matrix report already exists");
    let window_seconds = EnvVar("FLEKTOR_CAPACITY_MATRIX_WINDOW_SECONDS")
        .expect("matrix measurement window")
        .parse::<usize>()
        .expect("valid matrix measurement window");
    let rate_per_second = EnvVar("FLEKTOR_CAPACITY_MATRIX_RATE")
        .expect("matrix target arrival rate")
        .parse::<f64>()
        .expect("valid matrix target arrival rate");
    let smoke = EnvVar("FLEKTOR_CAPACITY_MATRIX_SMOKE").expect("matrix smoke selector") == "true";
    assert!(window_seconds > 0);
    assert!(rate_per_second.is_finite() && rate_per_second > 0.0);
    if !smoke {
        assert!(window_seconds >= 900);
        assert_eq!(rate_per_second, 166.67);
    }
    let profiles = if smoke {
        &TIMER_MATRIX[..1]
    } else {
        &TIMER_MATRIX[..]
    };
    let host_counts: &[usize] = if smoke { &[1] } else { &[1, 2, 3] };
    let mut profile_reports = Vec::with_capacity(profiles.len());
    let mut report = json!({
        "schemaVersion": 1,
        "campaign": "local durable Host open-load characterization using seeded timer profiles",
        "campaignStatus": "running",
        "runId": run_id,
        "observedAt": Utc::now(),
        "headRevision": CampaignMetadata::git_revision(),
        "workingTreeDirty": CampaignMetadata::working_tree_dirty(),
        "hardware": CampaignMetadata::hardware(),
        "toolchain": CampaignMetadata::toolchain(),
        "profile": "durable-production",
        "controlPath": "Local cluster_host_fixture command listener calling the durable Host start path; product gRPC and Connect transport are not measured.",
        "controlTimeoutMs": 30000,
        "evidenceKind": "local_durable_start_path_characterization",
        "acceptance": false,
        "productTransportMeasured": false,
        "productStartAndTakeResultLoopMeasured": false,
        "longSoakIncluded": false,
        "hostCounts": host_counts,
        "ratePerSecond": rate_per_second,
        "measurementWindowSeconds": window_seconds,
        "timerProfiles": [],
        "blocking-x5-y1": {
            "status": "not_supported",
            "reason": "The durable Host fixture does not compose the HTTP connector and latency fixture for this timer profile."
        },
        "mixed-service-x5-y1": {
            "status": "not_supported",
            "reason": "The durable Host fixture does not compose the HTTP connector and latency fixture for this timer profile."
        },
        "measurementNotes": [
            "Each topology uses the same seeded duration table, arrival rate, 60-second ramp, profile warmup, and measurement window against local PostgreSQL/Kafka/Redis Testcontainers.",
            "Admission is open-loop with a bounded 259-request client concurrency; lateness, rejected starts, transport failures, and dropped iterations are reported so a saturated generator cannot appear as valid load.",
            "The custom fixture command listener accepts up to 512 concurrent command handlers; the open-load client caps in-flight requests at 259. The report measures this local durable Host start path, not the product gRPC or Connect transport.",
            "The blocking and mixed-service realizations are reported unsupported rather than substituted because the durable Host fixture does not compose their HTTP connector fixture.",
            "Each topology includes an idempotent destination redelivery probe and records execution fence reclaims and unpublished outbox jobs.",
            "Measurement throughput uses terminal completions from executions scheduled in the measurement phase after their drain; completions after the scheduled window remain part of that cohort. Queue latency records each measurement execution with a start timestamp, including pending executions after a drain timeout; end-to-end latency is terminal-only. Each topology needs at least 100 queue samples for complete local characterization, while backlog remains a saturation outcome. The campaign continues with independent profile/Host cells.",
            "These local fixture measurements are comparative observations, not production SLOs or scale guarantees; the public StartExecution/TakeExecutionResult iteration and one-hour soak are not included."
        ]
    });
    write_capacity_matrix_report(&report_path, &report);

    // Act
    for (profile_index, profile) in profiles.iter().copied().enumerate() {
        let duration_table_path = table_directory.join(format!("{}.json", profile.name));
        let duration_document: Value = serde_json::from_slice(
            &fs::read(duration_table_path).expect("read seeded timer duration table"),
        )
        .expect("parse seeded timer duration table");
        let duration_table = duration_document["durationsMs"]
            .as_array()
            .expect("duration table values")
            .iter()
            .map(|duration| duration.as_u64().expect("unsigned timer duration"))
            .collect::<Vec<_>>();
        let duration_checksum = duration_document["checksumSha256"]
            .as_str()
            .expect("duration table checksum")
            .to_owned();
        let duration_moments = duration_document["effectiveMoments"].clone();
        let expected_maximum_ms = (profile.maximum_seconds * 1_000.0) as u64;
        assert!(
            duration_table
                .iter()
                .all(|duration| *duration <= expected_maximum_ms)
        );
        let mut profile_report = json!({
            "name": profile.name,
            "meanSeconds": profile.mean_seconds,
            "stdSeconds": profile.std_seconds,
            "minimumSeconds": 0.0,
            "maximumSeconds": profile.maximum_seconds,
            "durationTable": {
                "count": duration_table.len(),
                "checksumSha256": duration_checksum.clone(),
                "effectiveMoments": duration_moments.clone()
            },
            "topologies": []
        });
        profile_reports.push(profile_report.clone());
        for host_count in host_counts.iter().copied() {
            let topology_report = measure_capacity_matrix_topology(CapacityMatrixTopologyInput {
                run_id: &run_id,
                profile_index,
                profile,
                duration_table: &duration_table,
                duration_checksum: &duration_checksum,
                duration_moments: &duration_moments,
                host_count,
                rate_per_second,
                window_seconds,
                smoke,
            })
            .await;
            profile_report["topologies"]
                .as_array_mut()
                .expect("mutable profile topology reports")
                .push(topology_report);
            profile_reports[profile_index] = profile_report.clone();
            report["timerProfiles"] = Value::Array(profile_reports.clone());
            write_capacity_matrix_report(&report_path, &report);
            let latest_topology = profile_report["topologies"]
                .as_array()
                .and_then(|topologies| topologies.last())
                .expect("measured topology report");
            assert!(latest_topology["topologyStatus"].as_str().is_some());
        }
    }
    let timer_profiles = report["timerProfiles"]
        .as_array()
        .expect("timer profile reports");
    let all_topologies_collected = timer_profiles.len() == profiles.len()
        && timer_profiles
            .iter()
            .zip(profiles.iter())
            .all(|(profile_report, expected_profile)| {
                profile_report["name"].as_str() == Some(expected_profile.name)
                    && profile_report["topologies"]
                        .as_array()
                        .is_some_and(|topologies| {
                            topologies.len() == host_counts.len()
                                && topologies.iter().zip(host_counts.iter()).all(
                                    |(topology, expected_hosts)| {
                                        topology["hosts"].as_u64()
                                            == u64::try_from(*expected_hosts).ok()
                                            && topology["topologyStatus"].as_str().is_some()
                                    },
                                )
                        })
            });
    let all_generators_valid = timer_profiles.iter().all(|profile| {
        profile["topologies"].as_array().is_some_and(|topologies| {
            topologies
                .iter()
                .all(capacity_matrix_topology_has_valid_generator)
        })
    });
    let any_backlog_observed = timer_profiles.iter().any(|profile| {
        profile["topologies"].as_array().is_some_and(|topologies| {
            topologies
                .iter()
                .any(|topology| topology["topologyStatus"] == "backlog_observed")
        })
    });
    let all_topologies_complete = timer_profiles.iter().all(|profile| {
        profile["topologies"]
            .as_array()
            .is_some_and(|topologies| topologies.iter().all(capacity_matrix_topology_is_complete))
    });
    let any_topology_saturated = timer_profiles.iter().any(|profile| {
        profile["topologies"].as_array().is_some_and(|topologies| {
            topologies.iter().any(|topology| {
                topology["capacityOutcome"] == "saturated"
                    || topology["capacityOutcome"] == "workflow_failures"
            })
        })
    });
    report["campaignEvidenceComplete"] = Value::Bool(all_topologies_complete);
    report["campaignStatus"] = Value::String(if !all_generators_valid {
        "invalid_generator_observed".to_owned()
    } else if !all_topologies_collected {
        "incomplete".to_owned()
    } else if any_backlog_observed {
        "backlog_observed".to_owned()
    } else if !all_topologies_complete {
        "incomplete_measurement_evidence".to_owned()
    } else if any_topology_saturated && smoke {
        "smoke_measured_with_saturation_or_failures".to_owned()
    } else if smoke {
        "smoke_complete".to_owned()
    } else if any_topology_saturated {
        "measured_with_saturation_or_failures".to_owned()
    } else {
        "measured_local_characterization".to_owned()
    });
    write_capacity_matrix_report(&report_path, &report);
    assert!(
        all_topologies_collected,
        "capacity matrix did not collect every configured cell"
    );
    assert!(
        all_generators_valid,
        "capacity matrix had an invalid load-generator cell"
    );

    // Assert
    let timer_profiles = report["timerProfiles"]
        .as_array()
        .expect("timer profile reports");
    assert_eq!(timer_profiles.len(), profiles.len());
    for profile in timer_profiles {
        let topologies = profile["topologies"]
            .as_array()
            .expect("profile topologies");
        assert_eq!(topologies.len(), host_counts.len());
        assert!(
            topologies
                .iter()
                .all(capacity_matrix_topology_has_valid_generator)
        );
    }
}

#[tokio::test]
#[ignore = "multi-hour durable cluster soak requires manual configuration"]
async fn durable_cluster_soak_recovers_workers_and_dependencies() {
    // Arrange
    let minutes = EnvVar("FLEKTOR_CAPACITY_SOAK_MINUTES")
        .expect("soak duration")
        .parse::<u64>()
        .expect("valid soak duration");
    assert!((2..=4_320).contains(&minutes));
    let admission_interval_seconds = EnvVar("FLEKTOR_CAPACITY_SOAK_ADMISSION_INTERVAL_SECONDS")
        .unwrap_or_else(|_| "5".into())
        .parse::<u64>()
        .expect("valid admission interval");
    assert!((1..=300).contains(&admission_interval_seconds));
    let fault_interval_seconds = EnvVar("FLEKTOR_CAPACITY_SOAK_FAULT_INTERVAL_SECONDS")
        .unwrap_or_else(|_| "300".into())
        .parse::<u64>()
        .expect("valid fault interval");
    assert!((30..=3_600).contains(&fault_interval_seconds));
    let max_queue_latency_seconds = EnvVar("FLEKTOR_CAPACITY_SOAK_MAX_QUEUE_LATENCY_SECONDS")
        .unwrap_or_else(|_| "180".into())
        .parse::<u64>()
        .expect("valid maximum queue latency");
    assert!((10..=900).contains(&max_queue_latency_seconds));
    let run_id = EnvVar("FLEKTOR_CAPACITY_SOAK_RUN_ID").expect("soak run ID");
    let report_path =
        PathBuf::from(EnvVar("FLEKTOR_CAPACITY_SOAK_REPORT").expect("soak report path"));
    let mut harness = ClusterHarness::start(2)
        .await
        .expect("start durable PostgreSQL/Kafka/Redis soak topology");
    let duration = Duration::from_secs(minutes * 60);
    let fault_interval = Duration::from_secs(fault_interval_seconds);
    let admission_interval = Duration::from_secs(admission_interval_seconds);
    let max_queue_latency = Duration::from_secs(max_queue_latency_seconds);
    let soak_started_at = Instant::now();
    let mut next_sample_at = Duration::from_secs(60);
    let mut next_fault_at = Duration::ZERO;
    let mut fault_cycle = 0_u64;
    let mut restart_host_during_execution = false;
    let mut admitted = 0_u64;
    let mut queue_latencies_ms = Vec::new();
    let mut faults = Vec::new();
    let mut samples = Vec::new();

    // Act
    while soak_started_at.elapsed() < duration {
        if soak_started_at.elapsed() >= next_fault_at {
            match fault_cycle % 4 {
                0 => {
                    faults.push("host_restart_during_timer".to_owned());
                    restart_host_during_execution = true;
                }
                1 => {
                    harness
                        .restart_postgres()
                        .await
                        .expect("restart PostgreSQL during soak");
                    faults.push("postgres_restart".to_owned());
                    for host in 0..harness.hosts.len() {
                        harness.wait_for_ready(host).await;
                    }
                }
                2 => {
                    harness.stop_kafka().await.expect("stop Kafka during soak");
                    harness
                        .start_kafka()
                        .await
                        .expect("restart Kafka during soak");
                    faults.push("kafka_restart".to_owned());
                    for host in 0..harness.hosts.len() {
                        harness.wait_for_ready(host).await;
                    }
                }
                _ => {
                    harness.stop_redis().await.expect("stop Redis during soak");
                    harness
                        .start_redis()
                        .await
                        .expect("restart Redis during soak");
                    faults.push("redis_restart".to_owned());
                    for host in 0..harness.hosts.len() {
                        harness.wait_for_ready(host).await;
                    }
                }
            }
            fault_cycle = fault_cycle.saturating_add(1);
            next_fault_at = next_fault_at.saturating_add(fault_interval);
        }

        let host = (admitted as usize) % harness.hosts.len();
        let execution_suffix = format!("soak-{run_id}-{admitted}");
        let execution_id = format!(
            "{}-{execution_suffix}",
            harness.hosts[host].process.environment.owner_id
        );
        let submitted_at = Instant::now();
        let start = harness
            .start_soak_work_with_suffix(host, &execution_suffix)
            .await
            .expect("admit durable timer execution during soak");
        assert_eq!(start["started"], true, "{start}");
        harness.wait_for_pending_schedule(&execution_id).await;

        if restart_host_during_execution {
            harness.kill(host).await;
            let status = harness
                .wait_for_execution_terminal_on_any_host(&execution_id)
                .await;
            assert_eq!(status["terminal"], true);
            harness
                .restart(host)
                .await
                .expect("restart worker Host after durable timer claim");
            harness.wait_for_ready(host).await;
            restart_host_during_execution = false;
        } else {
            let status = harness
                .wait_for_execution_terminal_on_any_host(&execution_id)
                .await;
            assert_eq!(status["terminal"], true);
        }
        let queue_latency = submitted_at.elapsed();
        assert!(
            queue_latency <= max_queue_latency,
            "durable soak queue latency exceeded configured limit: {} ms > {} ms",
            queue_latency.as_millis(),
            max_queue_latency.as_millis()
        );
        queue_latencies_ms.push(queue_latency.as_secs_f64() * 1_000.0);
        admitted = admitted.saturating_add(1);

        let elapsed = soak_started_at.elapsed();
        while elapsed >= next_sample_at && next_sample_at <= duration {
            samples.push(harness.soak_sample(elapsed, &queue_latencies_ms).await);
            next_sample_at = next_sample_at.saturating_add(Duration::from_secs(60));
        }
        if elapsed < duration {
            TimeSleep(admission_interval).await;
        }
    }

    let final_sample = harness
        .soak_sample(soak_started_at.elapsed(), &queue_latencies_ms)
        .await;
    if samples.last() != Some(&final_sample) {
        samples.push(final_sample.clone());
    }
    let report = json!({
        "schemaVersion": 1,
        "campaign": "durable PostgreSQL/Kafka/Redis cluster soak",
        "runId": run_id,
        "observedAt": Utc::now(),
        "headRevision": CampaignMetadata::git_revision(),
        "workingTreeDirty": CampaignMetadata::working_tree_dirty(),
        "hardware": CampaignMetadata::hardware(),
        "toolchain": CampaignMetadata::toolchain(),
        "requestedDurationMinutes": minutes,
        "actualDurationSeconds": soak_started_at.elapsed().as_secs(),
        "admissionIntervalSeconds": admission_interval_seconds,
        "faultIntervalSeconds": fault_interval_seconds,
        "maximumQueueLatencySeconds": max_queue_latency_seconds,
        "admittedExecutions": admitted,
        "queueLatencyMs": {
            "p50": percentile(&queue_latencies_ms, 0.50),
            "p95": percentile(&queue_latencies_ms, 0.95),
            "max": queue_latencies_ms.iter().copied().max_by(f64::total_cmp).unwrap_or(0.0)
        },
        "injectedFaults": faults,
        "samples": samples,
        "final": final_sample,
        "limitations": [
            "The soak uses a deterministic two-node timer workflow and local PostgreSQL, Kafka, and Redis Testcontainers.",
            "Queue latency includes the fifteen-second durable timer and any injected recovery interval.",
            "The configured queue-latency bound is an experiment guardrail, not a product SLO."
        ]
    });
    fs::create_dir_all(report_path.parent().expect("soak report parent directory"))
        .expect("create soak report directory");
    fs::write(
        &report_path,
        format!(
            "{}\n",
            serde_json::to_string_pretty(&report).expect("soak report JSON")
        ),
    )
    .expect("write durable cluster soak report");

    // Assert
    assert!(admitted > 0);
    assert!(
        faults
            .iter()
            .any(|fault| fault == "host_restart_during_timer")
    );
    if minutes >= 120 {
        assert!(faults.iter().any(|fault| fault == "postgres_restart"));
        assert!(faults.iter().any(|fault| fault == "kafka_restart"));
        assert!(faults.iter().any(|fault| fault == "redis_restart"));
    } else {
        assert!(faults.len() >= 2, "smoke recovers at least one dependency");
    }
    assert_eq!(final_sample["executions"], admitted);
    assert_eq!(final_sample["terminalExecutions"], admitted);
    assert_eq!(final_sample["expiredClaims"], 0);
    assert_eq!(final_sample["orphanClaims"], 0);
    assert_eq!(
        final_sample["journalEvents"].as_i64(),
        i64::try_from(admitted.saturating_mul(3)).ok()
    );
    assert!(final_sample["journalEvents"].as_i64().unwrap_or_default() > 0);
    assert!(final_sample["journalBytes"].as_i64().unwrap_or_default() > 0);
    assert!(final_sample["projectionBytes"].as_i64().unwrap_or_default() > 0);
    assert!(samples.windows(2).all(|window| {
        window[1]["executions"].as_i64().unwrap_or_default()
            >= window[0]["executions"].as_i64().unwrap_or_default()
            && window[1]["journalEvents"].as_i64().unwrap_or_default()
                >= window[0]["journalEvents"].as_i64().unwrap_or_default()
            && window[1]["journalBytes"].as_i64().unwrap_or_default()
                >= window[0]["journalBytes"].as_i64().unwrap_or_default()
    }));
    assert!(queue_latencies_ms.iter().all(|latency| *latency > 0.0));
    harness.shutdown().await;
}

fn percentile(values: &[f64], percentile: f64) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    let mut ordered = values.to_vec();
    ordered.sort_by(f64::total_cmp);
    let index = ((percentile * ordered.len() as f64).ceil() as usize)
        .saturating_sub(1)
        .min(ordered.len() - 1);
    ordered[index]
}
