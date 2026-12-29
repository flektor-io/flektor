#![cfg(feature = "cache-redis")]

use futures::future::join_all as FutureJoinAll;
use redis::aio::MultiplexedConnection as AioMultiplexedConnection;
#[allow(
    deprecated,
    reason = "Keep the established ring provider until a post-quantum-capable provider migration is reviewed."
)]
use rustls::crypto::ring::default_provider as CryptoRingDefaultProvider;
use std::array::from_fn as ArrayFromFn;
use std::collections::BTreeSet;
use std::env::var;
use std::future::pending;
use std::io::Result as IoResult;
use std::net::{IpAddr, Ipv4Addr, TcpListener};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant as TimeInstant;
use std::time::{Duration, Instant};
use tokio::task::yield_now as TaskYieldNow;
use tokio::time::sleep as TimeSleep;

use async_trait::async_trait;
use flektor_connector_cache_provider::{RedisCacheProvider, registration};
use flektor_contracts::ports::{
    AuthorizedUrl, EgressAuthorizer, EgressError, EgressPolicy, EgressRequest, EgressResolver,
    OriginRule, PolicyEgressAuthorizer,
};
use flektor_hosting_testkit::{MassCancellationHarness, RedactionProbe};
use flektor_plugin_sdk::{
    CapabilityInvoker, ConnectorServices, EGRESS_DENIED, Invocation, OperatorError,
    SecretHandleResolver,
};
use redis::{AsyncConnectionConfig, Client, TlsCertificates, aio::MultiplexedConnection};
use serde_json::{Value, json};
use testcontainers_modules::testcontainers::core::{
    ContainerRequest, ExecCommand, IntoContainerPort, WaitFor,
};
use testcontainers_modules::testcontainers::{
    ContainerAsync, CopyTargetOptions, GenericImage, ImageExt, runners::AsyncRunner,
};
use tokio::sync::{Mutex, Notify, Semaphore, SemaphorePermit};
use tokio::task::JoinSet;
use tokio::time::timeout;

#[expect(
    deprecated,
    reason = "test TLS fixtures explicitly select ring when Cargo feature unification enables multiple providers"
)]
fn install_test_crypto_provider() {
    let _ = CryptoRingDefaultProvider().install_default();
}

const CACHE_CAPABILITY: &str = "flektor.cache.operation.v1";
const URL_HANDLE: &str = "@secret.REDIS_URL";
const PASSWORD_HANDLE: &str = "@secret.REDIS_PASSWORD";
const ROOT_CA_HANDLE: &str = "@secret.REDIS_CA";
const REDIS_PASSWORD: &str = "cache-provider-cache-password";
const REDIS_TEST_IMAGE_TAG: &str =
    "7.4-alpine@sha256:7f7d30b7fdd09467bac58198a1f166dd69789d348d4fe859cccb20e0cf287fbe";
static REDIS_TEST_CONTAINER_PERMIT: Semaphore = Semaphore::const_new(1);

struct StagingCorruptingCapability {
    inner: Arc<RedisCacheProvider>,
    observer: Mutex<MultiplexedConnection>,
}

#[async_trait]
impl CapabilityInvoker for StagingCorruptingCapability {
    async fn invoke(&self, capability: &str, input: Value) -> Result<Value, OperatorError> {
        let staging_key = (input["operation"].as_str() == Some("set"))
            .then(|| input["key"].as_str())
            .flatten()
            .filter(|key| key.ends_with(":staging"))
            .map(str::to_owned);
        let response = self.inner.invoke(capability, input).await?;
        if let Some(key) = staging_key {
            let mut observer = self.observer.lock().await;
            let redis_key = format!("flektor:cache:v1:primary:key:{key}");
            let _: String = redis::cmd("SET")
                .arg(redis_key)
                .arg("partial-envelope")
                .arg("PX")
                .arg(60_000)
                .query_async(&mut *observer)
                .await
                .map_err(|_| OperatorError::new("TEST_FIXTURE", "could not corrupt staging"))?;
        }
        Ok(response)
    }
}

async fn invoke_cache_handler(
    capability: Arc<dyn CapabilityInvoker>,
    identity: &str,
    input: Value,
) -> Result<Value, OperatorError> {
    let invocation = Invocation {
        operation_kind: "FLEKTOR.CACHE:OPERATION".into(),
        invocation_id: identity.into(),
        idempotency_key: format!("cache-{identity}"),
        input,
        services: ConnectorServices {
            capabilities: capability,
            ..Default::default()
        },
        ..Default::default()
    };
    registration()
        .handler
        .invoke(invocation)
        .await
        .map(|output| output.output)
}

struct RedisTestFixture {
    container: ContainerAsync<GenericImage>,
    _container_permit: SemaphorePermit<'static>,
    port: u16,
}

struct TestSecretResolver {
    endpoint: String,
    password: String,
}

impl SecretHandleResolver for TestSecretResolver {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        match handle {
            URL_HANDLE => Ok(self.endpoint.as_bytes().to_vec()),
            PASSWORD_HANDLE => Ok(self.password.as_bytes().to_vec()),
            ROOT_CA_HANDLE => Ok(include_bytes!(
                "../../../sql/provider/tests/fixtures/postgres-tls/ca-cert.pem"
            )
            .to_vec()),
            _ => Err(OperatorError::new(
                "secret.not_found",
                "unknown test handle",
            )),
        }
    }
}

struct LoopbackResolver;

struct BlockingEgressAuthorizer {
    started: AtomicUsize,
    changed: Notify,
}

struct CountingNodeEgressAuthorizer {
    inner: Arc<dyn EgressAuthorizer>,
    seed_port: u16,
    denied_nodes: Arc<AtomicUsize>,
}

#[async_trait]
impl EgressAuthorizer for CountingNodeEgressAuthorizer {
    async fn authorize(&self, request: EgressRequest) -> Result<AuthorizedUrl, EgressError> {
        if request.url.port_or_known_default() != Some(self.seed_port) {
            self.denied_nodes.fetch_add(1, Ordering::AcqRel);
        }
        self.inner.authorize(request).await
    }

    async fn authorize_redirect(
        &self,
        from: &AuthorizedUrl,
        to: url::Url,
    ) -> Result<AuthorizedUrl, EgressError> {
        self.inner.authorize_redirect(from, to).await
    }
}

impl BlockingEgressAuthorizer {
    fn new() -> Self {
        Self {
            started: AtomicUsize::new(0),
            changed: Notify::new(),
        }
    }

    async fn wait_for_started(&self, required: usize) {
        loop {
            let notified = self.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.started.load(Ordering::Acquire) >= required {
                return;
            }
            notified.await;
        }
    }
}

#[async_trait]
impl EgressAuthorizer for BlockingEgressAuthorizer {
    async fn authorize(&self, _request: EgressRequest) -> Result<AuthorizedUrl, EgressError> {
        self.started.fetch_add(1, Ordering::AcqRel);
        self.changed.notify_waiters();
        pending().await
    }

    async fn authorize_redirect(
        &self,
        _from: &AuthorizedUrl,
        _to: url::Url,
    ) -> Result<AuthorizedUrl, EgressError> {
        Err(EgressError::RedirectNotAuthorized)
    }
}

#[async_trait]
impl EgressResolver for LoopbackResolver {
    async fn resolve(&self, host: &str, _port: u16) -> Result<Vec<IpAddr>, EgressError> {
        if host == "127.0.0.1" {
            Ok(vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        } else {
            Err(EgressError::MissingHost)
        }
    }
}

impl RedisTestFixture {
    #[expect(
        clippy::expect_used,
        reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
    )]
    async fn start() -> Option<Self> {
        if var("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
            eprintln!("SKIP Redis conformance: set FLEKTOR_TEST_SERVICES=1");
            return None;
        }
        let permit = REDIS_TEST_CONTAINER_PERMIT
            .acquire()
            .await
            .expect("Redis test service permit");
        if !Command::new("docker")
            .arg("info")
            .output()
            .is_ok_and(|output| output.status.success())
        {
            eprintln!("SKIP Redis conformance: Docker is unavailable");
            return None;
        }
        let port = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .expect("reserve a Redis test port")
            .local_addr()
            .expect("read reserved Redis test port")
            .port();
        let container = Self::image(port)
            .start()
            .await
            .expect("start TLS Redis fixture");
        let mapped_port = container
            .get_host_port_ipv4(6379)
            .await
            .expect("mapped Redis TLS port");
        assert_eq!(mapped_port, port, "Redis test port mapping stays stable");
        Some(Self {
            container,
            _container_permit: permit,
            port,
        })
    }

    fn image(port: u16) -> ContainerRequest<GenericImage> {
        GenericImage::new("redis", REDIS_TEST_IMAGE_TAG)
            .with_wait_for(WaitFor::message_on_stdout("Ready to accept connections"))
            .with_entrypoint("/bin/sh")
            .with_mapped_port(port, 6379.tcp())
            .with_cmd([
                "-ec",
                "exec redis-server --port 0 --tls-port 6379 --tls-cert-file /tmp/redis-server-cert.pem --tls-key-file /tmp/redis-server-key.pem --tls-ca-cert-file /tmp/redis-ca-cert.pem --tls-auth-clients no --requirepass cache-provider-cache-password",
            ])
            .with_copy_to(
                CopyTargetOptions::new("/tmp/redis-server-cert.pem").with_mode(0o644),
                include_bytes!("../../../sql/provider/tests/fixtures/postgres-tls/server-cert.pem")
                    .to_vec(),
            )
            .with_copy_to(
                CopyTargetOptions::new("/tmp/redis-server-key.pem").with_mode(0o600),
                include_bytes!("../../../sql/provider/tests/fixtures/postgres-tls/server-key.pem")
                    .to_vec(),
            )
            .with_copy_to(
                CopyTargetOptions::new("/tmp/redis-ca-cert.pem").with_mode(0o644),
                include_bytes!("../../../sql/provider/tests/fixtures/postgres-tls/ca-cert.pem")
                    .to_vec(),
            )
    }

    fn endpoint(&self) -> String {
        format!("rediss://127.0.0.1:{}", self.port)
    }

    fn secrets(&self, password: &str) -> Arc<dyn SecretHandleResolver> {
        Arc::new(TestSecretResolver {
            endpoint: self.endpoint(),
            password: password.into(),
        })
    }

    fn egress(&self) -> Arc<dyn EgressAuthorizer> {
        Arc::new(PolicyEgressAuthorizer::new(
            EgressPolicy {
                allowed_origins: BTreeSet::from([OriginRule::new(
                    "rediss",
                    "127.0.0.1",
                    Some(self.port),
                )]),
                allow_private_networks: true,
                ..Default::default()
            },
            LoopbackResolver,
        ))
    }

    fn provider(&self, password: &str, max_value_bytes: usize) -> Arc<RedisCacheProvider> {
        self.provider_with_egress(password, max_value_bytes, self.egress())
    }
    #[expect(
        clippy::expect_used,
        reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
    )]
    fn provider_with_egress(
        &self,
        password: &str,
        max_value_bytes: usize,
        egress: Arc<dyn EgressAuthorizer>,
    ) -> Arc<RedisCacheProvider> {
        Arc::new(
            RedisCacheProvider::configured(
                json!({
                    "bindings": {
                        "primary": {
                            "urlHandle": URL_HANDLE,
                            "passwordHandle": PASSWORD_HANDLE,
                            "rootCaHandle": ROOT_CA_HANDLE,
                            "defaultTtlMs": 60_000,
                            "maxTtlMs": 86_400_000,
                            "maxValueBytes": max_value_bytes,
                            "namespaces": ["orders"],
                            "commandTimeoutMs": 3_000
                        },
                        "secondary": {
                            "urlHandle": URL_HANDLE,
                            "passwordHandle": PASSWORD_HANDLE,
                            "rootCaHandle": ROOT_CA_HANDLE,
                            "defaultTtlMs": 60_000,
                            "maxTtlMs": 86_400_000,
                            "maxValueBytes": max_value_bytes,
                            "commandTimeoutMs": 3_000
                        }
                    }
                }),
                self.secrets(password),
                egress,
            )
            .expect("valid Redis provider settings"),
        )
    }
    #[expect(
        clippy::expect_used,
        reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
    )]
    async fn observer(&self) -> AioMultiplexedConnection {
        self.try_observer()
            .await
            .expect("Redis observer connection")
    }
    #[expect(
        clippy::expect_used,
        reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
    )]
    async fn try_observer(&self) -> redis::RedisResult<AioMultiplexedConnection> {
        let client = Client::build_with_tls(
            format!("rediss://:{REDIS_PASSWORD}@127.0.0.1:{}", self.port),
            TlsCertificates {
                client_tls: None,
                root_cert: Some(
                    include_bytes!("../../../sql/provider/tests/fixtures/postgres-tls/ca-cert.pem")
                        .to_vec(),
                ),
            },
        )
        .expect("TLS Redis client");
        let connection_timeout = Some(Duration::from_secs(3));
        let config = AsyncConnectionConfig::new()
            .set_connection_timeout(connection_timeout)
            .set_response_timeout(Some(Duration::from_secs(3)));
        client
            .get_multiplexed_async_connection_with_config(&config)
            .await
    }
}

struct RedisClusterTestFixture {
    container: ContainerAsync<GenericImage>,
    _container_permit: SemaphorePermit<'static>,
    ports: [u16; 3],
}

type ClusterSlotRange = (u16, u16, (String, u16, String, Vec<String>));
#[expect(
    clippy::expect_used,
    reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
)]
async fn key_for_cluster_port(
    observer: &mut MultiplexedConnection,
    requested_port: u16,
    key_prefix: &str,
) -> (String, u16, String) {
    let ranges: Vec<ClusterSlotRange> = redis::cmd("CLUSTER")
        .arg("SLOTS")
        .query_async(observer)
        .await
        .expect("read cluster slot ranges");
    for index in 0..10_000 {
        let key = format!("{key_prefix}-{index}");
        let redis_key = format!("flektor:cache:v1:primary:key:{key}");
        let slot: u16 = redis::cmd("CLUSTER")
            .arg("KEYSLOT")
            .arg(redis_key)
            .query_async(observer)
            .await
            .expect("calculate cache key slot");
        if let Some((_, _, (host, _port, node_id, _))) =
            ranges.iter().find(|(first, last, (_, port, _, _))| {
                slot >= *first && slot <= *last && *port == requested_port
            })
        {
            assert_eq!(host.trim_matches('"'), "127.0.0.1");
            return (key, slot, node_id.clone());
        }
    }
    panic!("could not find a key assigned to Redis Cluster port {requested_port}");
}
#[expect(
    clippy::expect_used,
    reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
)]
async fn keys_with_distinct_slots(
    observer: &mut MultiplexedConnection,
    count: usize,
) -> Vec<String> {
    let mut slots = BTreeSet::new();
    let mut keys = Vec::with_capacity(count);
    for index in 0..10_000 {
        let key = format!("conn00-distinct-slot-{index}");
        let redis_key = format!("flektor:cache:v1:primary:key:{key}");
        let slot: u16 = redis::cmd("CLUSTER")
            .arg("KEYSLOT")
            .arg(redis_key)
            .query_async(observer)
            .await
            .expect("calculate cache key slot");
        if slots.insert(slot) {
            keys.push(key);
            if keys.len() == count {
                return keys;
            }
        }
    }
    panic!("could not find {count} cache keys in different Redis Cluster slots");
}

impl RedisClusterTestFixture {
    #[expect(
        clippy::expect_used,
        reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
    )]
    async fn start() -> Option<Self> {
        if var("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
            eprintln!("SKIP Redis Cluster conformance: set FLEKTOR_TEST_SERVICES=1");
            return None;
        }
        let permit = REDIS_TEST_CONTAINER_PERMIT
            .acquire()
            .await
            .expect("Redis test service permit");
        if !Command::new("docker")
            .arg("info")
            .output()
            .is_ok_and(|output| output.status.success())
        {
            eprintln!("SKIP Redis Cluster conformance: Docker is unavailable");
            return None;
        }
        let ports = Self::reserve_ports();
        let spec = ports
            .iter()
            .enumerate()
            .map(|(index, port)| format!("'{index} {port} {} {}'", 6_379 + index, 16_379 + index))
            .collect::<Vec<_>>()
            .join(" ");
        let nodes = ports
            .iter()
            .map(|port| format!("127.0.0.1:{port}"))
            .collect::<Vec<_>>()
            .join(" ");
        let ports_text = ports
            .iter()
            .map(u16::to_string)
            .collect::<Vec<_>>()
            .join(" ");
        let script = format!(
            "set -eu\nexport REDISCLI_AUTH='{REDIS_PASSWORD}'\nfor spec in {spec}; do\n  set -- $spec\n  index=$1\n  tls_port=$2\n  port=$3\n  bus_port=$4\n  dir=/tmp/redis-$index\n  mkdir -p $dir\n  cat >$dir/redis.conf <<EOF\nbind 0.0.0.0\nport $port\ntls-port $tls_port\ntls-cert-file /tmp/redis-server-cert.pem\ntls-key-file /tmp/redis-server-key.pem\ntls-ca-cert-file /tmp/redis-ca-cert.pem\ntls-auth-clients no\nrequirepass {REDIS_PASSWORD}\nmasterauth {REDIS_PASSWORD}\ncluster-enabled yes\ncluster-config-file $dir/nodes.conf\ncluster-node-timeout 5000\ncluster-announce-ip 127.0.0.1\ncluster-announce-port $tls_port\ncluster-announce-bus-port $bus_port\ncluster-preferred-endpoint-type ip\ndir $dir\nEOF\n  redis-server $dir/redis.conf --daemonize yes --pidfile $dir/redis.pid\ndone\nfor port in {ports_text}; do\n  until redis-cli --tls --cacert /tmp/redis-ca-cert.pem -h 127.0.0.1 -p $port PING >/dev/null 2>&1; do sleep 0.1; done\ndone\nredis-cli --tls --cacert /tmp/redis-ca-cert.pem --cluster create {nodes} --cluster-replicas 0 --cluster-yes\nfor port in {ports_text}; do\n  attempt=0\n  until redis-cli --tls --cacert /tmp/redis-ca-cert.pem -h 127.0.0.1 -p $port CLUSTER INFO | grep -q '^cluster_state:ok'; do\n    attempt=$((attempt + 1))\n    if [ $attempt -ge 100 ]; then\n      redis-cli --tls --cacert /tmp/redis-ca-cert.pem -h 127.0.0.1 -p $port CLUSTER NODES >&2\n      exit 1\n    fi\n    sleep 0.1\n  done\ndone\necho 'Redis cluster ready'\ntail -f /dev/null"
        );
        let mut image = GenericImage::new("redis", REDIS_TEST_IMAGE_TAG)
            .with_wait_for(WaitFor::message_on_stdout("Redis cluster ready"))
            .with_entrypoint("/bin/sh")
            .with_copy_to(
                CopyTargetOptions::new("/tmp/redis-server-cert.pem").with_mode(0o644),
                include_bytes!("../../../sql/provider/tests/fixtures/postgres-tls/server-cert.pem")
                    .to_vec(),
            )
            .with_copy_to(
                CopyTargetOptions::new("/tmp/redis-server-key.pem").with_mode(0o600),
                include_bytes!("../../../sql/provider/tests/fixtures/postgres-tls/server-key.pem")
                    .to_vec(),
            )
            .with_copy_to(
                CopyTargetOptions::new("/tmp/redis-ca-cert.pem").with_mode(0o644),
                include_bytes!("../../../sql/provider/tests/fixtures/postgres-tls/ca-cert.pem")
                    .to_vec(),
            );
        for port in ports {
            image = image.with_mapped_port(port, port.tcp());
        }
        let container = image
            .with_cmd(["-ec".to_owned(), script])
            .start()
            .await
            .expect("start three-node TLS Redis Cluster fixture");
        Some(Self {
            container,
            _container_permit: permit,
            ports,
        })
    }
    #[expect(
        clippy::expect_used,
        reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
    )]
    fn reserve_ports() -> [u16; 3] {
        let listeners = (0..3)
            .map(|_| TcpListener::bind((Ipv4Addr::LOCALHOST, 0)))
            .collect::<IoResult<Vec<_>>>()
            .expect("reserve Redis Cluster ports");
        let ports = ArrayFromFn(|index| {
            listeners[index]
                .local_addr()
                .expect("read reserved Redis Cluster port")
                .port()
        });
        drop(listeners);
        ports
    }

    fn endpoint(&self) -> String {
        format!("rediss://127.0.0.1:{}", self.ports[0])
    }

    fn secrets(&self) -> Arc<dyn SecretHandleResolver> {
        Arc::new(TestSecretResolver {
            endpoint: self.endpoint(),
            password: REDIS_PASSWORD.into(),
        })
    }

    fn egress_for_ports(&self, ports: &[u16]) -> Arc<dyn EgressAuthorizer> {
        Arc::new(PolicyEgressAuthorizer::new(
            EgressPolicy {
                allowed_origins: ports
                    .iter()
                    .map(|port| OriginRule::new("rediss", "127.0.0.1", Some(*port)))
                    .collect(),
                allow_private_networks: true,
                ..Default::default()
            },
            LoopbackResolver,
        ))
    }
    #[expect(
        clippy::expect_used,
        reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
    )]
    fn provider(
        &self,
        max_value_bytes: usize,
        egress: Arc<dyn EgressAuthorizer>,
    ) -> Arc<RedisCacheProvider> {
        Arc::new(
            RedisCacheProvider::configured(
                json!({"bindings":{"primary":{
                    "topology":"cluster",
                    "urlHandle":URL_HANDLE,
                    "passwordHandle":PASSWORD_HANDLE,
                    "rootCaHandle":ROOT_CA_HANDLE,
                    "defaultTtlMs":60_000,
                    "maxTtlMs":86_400_000,
                    "maxValueBytes":max_value_bytes,
                    "namespaces":["orders"],
                    "commandTimeoutMs":3_000
                }}}),
                self.secrets(),
                egress,
            )
            .expect("valid Redis Cluster provider settings"),
        )
    }
    #[expect(
        clippy::expect_used,
        reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
    )]
    async fn observer(&self, port: u16) -> AioMultiplexedConnection {
        let client = Client::build_with_tls(
            format!("rediss://:{REDIS_PASSWORD}@127.0.0.1:{port}"),
            TlsCertificates {
                client_tls: None,
                root_cert: Some(
                    include_bytes!("../../../sql/provider/tests/fixtures/postgres-tls/ca-cert.pem")
                        .to_vec(),
                ),
            },
        )
        .expect("TLS Redis Cluster observer client");
        let config = AsyncConnectionConfig::new()
            .set_connection_timeout(Some(Duration::from_secs(3)))
            .set_response_timeout(Some(Duration::from_secs(3)));
        client
            .get_multiplexed_async_connection_with_config(&config)
            .await
            .expect("TLS Redis Cluster observer connection")
    }
}
#[expect(
    clippy::expect_used,
    reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
)]
async fn measure_cache_provider(provider: &RedisCacheProvider, topology: &str) -> Value {
    let mut get_samples = Vec::with_capacity(40);
    let mut set_samples = Vec::with_capacity(40);
    let key = "conn00-measurement";

    // Act
    for sample in 0..45 {
        let set_started = TimeInstant::now();
        provider
            .invoke(
                CACHE_CAPABILITY,
                json!({"operation":"set","provider":"primary","key":key,"value":{"sample":sample}}),
            )
            .await
            .expect("standalone measurement set");
        let set_elapsed = set_started.elapsed().as_nanos();

        let get_started = TimeInstant::now();
        let value = provider
            .invoke(
                CACHE_CAPABILITY,
                json!({"operation":"get","provider":"primary","key":key}),
            )
            .await
            .expect("standalone measurement get");
        let get_elapsed = get_started.elapsed().as_nanos();
        assert_eq!(value["value"]["sample"], sample);
        if sample >= 5 {
            set_samples.push(set_elapsed);
            get_samples.push(get_elapsed);
        }
    }
    let summary = |samples: &mut [u128]| {
        samples.sort_unstable();
        json!({
            "p50_ns": samples[samples.len() / 2],
            "p95_ns": samples[(samples.len() * 95 / 100).min(samples.len() - 1)],
            "samples_ns": samples,
        })
    };

    json!({"topology":topology,"set":summary(&mut set_samples),"get":summary(&mut get_samples)})
}

#[tokio::test]
async fn conn00_measure_standalone_and_cluster_cache_get_and_set() {
    // Arrange
    if var("FLEKTOR_PERF_CONN00").as_deref() != Ok("1") {
        return;
    }
    install_test_crypto_provider();
    let Some(fixture) = RedisTestFixture::start().await else {
        return;
    };
    let standalone = {
        let provider = fixture.provider(REDIS_PASSWORD, 1024);
        measure_cache_provider(provider.as_ref(), "standalone").await
    };
    drop(fixture);
    let Some(fixture) = RedisClusterTestFixture::start().await else {
        return;
    };
    let cluster = {
        let provider = fixture.provider(1024, fixture.egress_for_ports(&fixture.ports));
        measure_cache_provider(provider.as_ref(), "cluster").await
    };

    // Assert
    println!(
        "CONN00_METRICS_JSON={}",
        json!({"standalone":standalone,"cluster":cluster})
    );
}

#[tokio::test]
async fn redis_cluster_conformance_covers_operations_and_bounded_scripts() {
    // Arrange
    install_test_crypto_provider();
    let Some(fixture) = RedisClusterTestFixture::start().await else {
        return;
    };
    let provider = fixture.provider(1024, fixture.egress_for_ports(&fixture.ports));
    let mut observer = fixture.observer(fixture.ports[0]).await;
    let keys = keys_with_distinct_slots(&mut observer, 5).await;

    // Act
    let missing = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"get","provider":"primary","key":keys[0]}),
        )
        .await
        .expect("get from cluster");
    let stored = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"set","provider":"primary","key":keys[1],"value":{"revision":1}}),
        )
        .await
        .expect("set on cluster");
    let loaded = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"get","provider":"primary","key":keys[1]}),
        )
        .await
        .expect("read from cluster");
    let initially_exists = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"exists","provider":"primary","key":keys[2]}),
        )
        .await
        .expect("exists on cluster");
    provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"set","provider":"primary","key":keys[2],"value":true}),
        )
        .await
        .expect("set exists test value");
    let exists = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"exists","provider":"primary","key":keys[2]}),
        )
        .await
        .expect("exists after set");
    let deleted = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"delete","provider":"primary","key":keys[2]}),
        )
        .await
        .expect("delete on cluster");
    let first_or_set = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"get_or_set","provider":"primary","key":keys[3],"value":{"revision":2}}),
        )
        .await
        .expect("get-or-set miss on cluster");
    let second_or_set = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"get_or_set","provider":"primary","key":keys[3],"value":{"revision":3}}),
        )
        .await
        .expect("get-or-set hit on cluster");
    let batch_write = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({
                "operation":"mset",
                "provider":"primary",
                "keys":[keys[0], keys[1]],
                "values":[{"cluster":0}, {"cluster":1}],
                "ttlMs":10_000
            }),
        )
        .await
        .expect("bounded batch writes route scripts to each cluster slot");
    let batch_read = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"mget","provider":"primary","keys":[keys[0], keys[1]]}),
        )
        .await
        .expect("batch reads route scripts to each cluster slot");
    let batch_delete = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"mdelete","provider":"primary","keys":[keys[0], keys[1]]}),
        )
        .await
        .expect("batch deletes route scripts to each cluster slot");
    let claimed = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"set_if_absent","provider":"primary","key":keys[4],"value":true}),
        )
        .await
        .expect("conditional write keeps data and sidecars in one cluster slot");
    let first_counter = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({
                "operation":"increment",
                "provider":"primary",
                "key":"conn00-cluster-counter",
                "delta":1,
                "ttlMs":10_000,
                "effectKey":"conn00-cluster-effect"
            }),
        )
        .await
        .expect("counter and effect record stay in one cluster slot");
    let repeated_counter = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({
                "operation":"increment",
                "provider":"primary",
                "key":"conn00-cluster-counter",
                "delta":1,
                "ttlMs":10_000,
                "effectKey":"conn00-cluster-effect"
            }),
        )
        .await
        .expect("cluster counter effect key deduplicates");
    provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"set","provider":"primary","key":"conn00-namespaced","namespace":"orders","value":1}),
        )
        .await
        .expect("namespaced write on cluster");
    let namespace_generation = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"invalidate_namespace","provider":"primary","namespace":"orders"}),
        )
        .await
        .expect("namespace generation and effect record stay in one cluster slot");
    let namespaced_read = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"get","provider":"primary","key":"conn00-namespaced","namespace":"orders"}),
        )
        .await
        .expect("read after cluster namespace invalidation");
    let (oversized_user_key, _, _) =
        key_for_cluster_port(&mut observer, fixture.ports[0], "conn00-oversized").await;
    let oversized_key = format!("flektor:cache:v1:primary:key:{oversized_user_key}");
    let _: String = redis::cmd("SET")
        .arg(oversized_key)
        .arg(vec![b'x'; 1025])
        .arg("PX")
        .arg(60_000)
        .query_async(&mut observer)
        .await
        .expect("write value over the provider read bound");
    let oversized_read = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"get","provider":"primary","key":oversized_user_key}),
        )
        .await;
    let (corrupt_get_user_key, _, _) =
        key_for_cluster_port(&mut observer, fixture.ports[0], "conn00-corrupt-get").await;
    let corrupt_get_key = format!("flektor:cache:v1:primary:key:{corrupt_get_user_key}");
    let _: String = redis::cmd("SET")
        .arg(corrupt_get_key)
        .arg("partial-envelope")
        .arg("PX")
        .arg(60_000)
        .query_async(&mut observer)
        .await
        .expect("write corrupt value for get cleanup");
    let corrupt_get = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"get","provider":"primary","key":corrupt_get_user_key}),
        )
        .await
        .expect("delete-if-match script runs on the cluster");
    let (corrupt_get_or_set_user_key, _, _) =
        key_for_cluster_port(&mut observer, fixture.ports[0], "conn00-corrupt-get-or-set").await;
    let corrupt_get_or_set_key =
        format!("flektor:cache:v1:primary:key:{corrupt_get_or_set_user_key}");
    let _: String = redis::cmd("SET")
        .arg(corrupt_get_or_set_key)
        .arg("partial-envelope")
        .arg("PX")
        .arg(60_000)
        .query_async(&mut observer)
        .await
        .expect("write corrupt value for get-or-set repair");
    let repaired_get_or_set = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"get_or_set","provider":"primary","key":corrupt_get_or_set_user_key,"value":{"repaired":true}}),
        )
        .await
        .expect("repair-if-match script runs on the cluster");

    // Assert
    assert_eq!(missing["hit"], false);
    assert_eq!(stored["stored"], true);
    assert_eq!(loaded["value"]["revision"], 1);
    assert_eq!(initially_exists["exists"], false);
    assert_eq!(exists["exists"], true);
    assert_eq!(deleted["deleted"], true);
    assert_eq!(first_or_set["hit"], false);
    assert_eq!(second_or_set["hit"], true);
    assert_eq!(second_or_set["value"]["revision"], 2);
    assert_eq!(batch_write["results"][0]["stored"], true);
    assert_eq!(batch_write["results"][1]["stored"], true);
    assert_eq!(batch_read["results"][0]["value"]["cluster"], 0);
    assert_eq!(batch_read["results"][1]["value"]["cluster"], 1);
    assert_eq!(batch_delete["results"][0]["deleted"], true);
    assert_eq!(batch_delete["results"][1]["deleted"], true);
    assert_eq!(claimed["stored"], true);
    assert_eq!(first_counter["value"], 1);
    assert_eq!(repeated_counter["value"], 1);
    assert_eq!(repeated_counter["deduplicated"], true);
    assert_eq!(namespace_generation["generation"], 1);
    assert_eq!(namespaced_read["hit"], false);
    assert_eq!(corrupt_get["hit"], false);
    assert_eq!(repaired_get_or_set["hit"], false);
    assert_eq!(repaired_get_or_set["value"]["repaired"], true);
    assert_eq!(
        oversized_read
            .expect_err("bounded read rejects oversized cache value")
            .code,
        "DATA_LIMIT_EXCEEDED"
    );
}

#[tokio::test]
async fn redis_cluster_follows_a_slot_move_redirect() {
    // Arrange
    install_test_crypto_provider();
    let Some(fixture) = RedisClusterTestFixture::start().await else {
        return;
    };
    let provider = fixture.provider(1024, fixture.egress_for_ports(&fixture.ports));
    let mut source = fixture.observer(fixture.ports[0]).await;
    let (key, slot, source_id) =
        key_for_cluster_port(&mut source, fixture.ports[0], "conn00-slot-move").await;
    let mut target = fixture.observer(fixture.ports[1]).await;
    let target_id: String = redis::cmd("CLUSTER")
        .arg("MYID")
        .query_async(&mut target)
        .await
        .expect("read target node ID");
    assert_ne!(source_id, target_id);
    let before_move = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"get","provider":"primary","key":key}),
        )
        .await
        .expect("load the slot map before moving the slot");
    assert_eq!(before_move["hit"], false);
    let mut observers = Vec::with_capacity(fixture.ports.len());
    for port in fixture.ports {
        observers.push(fixture.observer(port).await);
    }

    // Act
    for observer in &mut observers {
        let response: String = redis::cmd("CLUSTER")
            .arg("SETSLOT")
            .arg(slot)
            .arg("NODE")
            .arg(&target_id)
            .query_async(observer)
            .await
            .expect("move slot owner");
        assert_eq!(response, "OK");
    }
    let moved_write = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"set","provider":"primary","key":key,"value":{"owner":"after"}}),
        )
        .await;
    let moved_read = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"get","provider":"primary","key":key}),
        )
        .await;

    // Assert
    assert_eq!(moved_write.expect("client follows MOVED")["stored"], true);
    assert_eq!(
        moved_read.expect("read from new slot owner")["value"]["owner"],
        "after"
    );
}

#[tokio::test]
async fn redis_cluster_primary_loss_is_transient_and_recovers() {
    // Arrange
    install_test_crypto_provider();
    let Some(fixture) = RedisClusterTestFixture::start().await else {
        return;
    };
    let provider = fixture.provider(1024, fixture.egress_for_ports(&fixture.ports));
    let mut observer = fixture.observer(fixture.ports[0]).await;
    let (key, _, owner_id) =
        key_for_cluster_port(&mut observer, fixture.ports[0], "conn00-primary-loss").await;
    let primary_id: String = redis::cmd("CLUSTER")
        .arg("MYID")
        .query_async(&mut observer)
        .await
        .expect("read primary node ID");
    assert_eq!(owner_id, primary_id);
    provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"set","provider":"primary","key":key,"value":{"recovered":true}}),
        )
        .await
        .expect("write to primary before failure");
    let cache_key = format!("flektor:cache:v1:primary:key:{key}");
    let stored: Option<Vec<u8>> = redis::cmd("GET")
        .arg(cache_key)
        .query_async(&mut observer)
        .await
        .expect("verify the value is stored on the primary being stopped");
    assert!(stored.is_some());
    let stop = format!(
        "REDISCLI_AUTH='{REDIS_PASSWORD}' redis-cli --tls --cacert /tmp/redis-ca-cert.pem -h 127.0.0.1 -p {} SHUTDOWN SAVE >/dev/null 2>&1 || true",
        fixture.ports[0]
    );
    let mut stop_result = fixture
        .container
        .exec(ExecCommand::new(["sh", "-ec", stop.as_str()]))
        .await
        .expect("kill cluster primary");
    let _ = stop_result
        .stdout_to_vec()
        .await
        .expect("read primary stop command output");
    let _ = stop_result
        .stderr_to_vec()
        .await
        .expect("read primary stop command errors");
    assert_eq!(
        stop_result
            .exit_code()
            .await
            .expect("read primary stop command exit code"),
        Some(0)
    );
    let wait_for_stop = format!(
        "attempt=0; while [ $attempt -lt 50 ]; do if REDISCLI_AUTH='{REDIS_PASSWORD}' redis-cli --tls --cacert /tmp/redis-ca-cert.pem -h 127.0.0.1 -p {} PING >/dev/null 2>&1; then sleep 0.1; else exit 0; fi; attempt=$((attempt + 1)); done; exit 1",
        fixture.ports[0]
    );
    let mut wait_result = fixture
        .container
        .exec(ExecCommand::new(["sh", "-ec", wait_for_stop.as_str()]))
        .await
        .expect("wait until the cluster primary stops responding");
    let _ = wait_result
        .stdout_to_vec()
        .await
        .expect("read primary stop wait output");
    let _ = wait_result
        .stderr_to_vec()
        .await
        .expect("read primary stop wait errors");
    assert_eq!(
        wait_result
            .exit_code()
            .await
            .expect("read primary stop wait exit code"),
        Some(0)
    );

    // Act
    let unavailable = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"get","provider":"primary","key":key}),
        )
        .await;
    let start =
        "redis-server /tmp/redis-0/redis.conf --daemonize yes --pidfile /tmp/redis-0/redis.pid";
    let mut start_result = fixture
        .container
        .exec(ExecCommand::new(["sh", "-ec", start]))
        .await
        .expect("restart cluster primary");
    let _ = start_result
        .stdout_to_vec()
        .await
        .expect("read primary start output");
    let _ = start_result
        .stderr_to_vec()
        .await
        .expect("read primary start errors");
    assert_eq!(
        start_result
            .exit_code()
            .await
            .expect("read primary start exit code"),
        Some(0)
    );
    let recovery_deadline = Instant::now() + Duration::from_secs(15);
    let mut recovered = None;
    while Instant::now() < recovery_deadline {
        if let Ok(value) = provider
            .invoke(
                CACHE_CAPABILITY,
                json!({"operation":"get","provider":"primary","key":key}),
            )
            .await
            && value["value"]["recovered"] == true
        {
            recovered = Some(value);
            break;
        }
        TimeSleep(Duration::from_millis(100)).await;
    }

    // Assert
    assert_eq!(
        unavailable
            .expect_err("lost primary maps to transient")
            .code,
        "DATA_TRANSIENT"
    );
    assert_eq!(
        recovered.expect("cluster recovered before its deadline")["value"]["recovered"],
        true
    );
}

#[tokio::test]
async fn redis_cluster_rejects_an_unauthorized_announced_node_without_fallback() {
    // Arrange
    install_test_crypto_provider();
    let Some(fixture) = RedisClusterTestFixture::start().await else {
        return;
    };
    let seed_port = fixture.ports[0];
    let denied_nodes = Arc::new(AtomicUsize::new(0));
    let egress = Arc::new(CountingNodeEgressAuthorizer {
        inner: fixture.egress_for_ports(&[seed_port]),
        seed_port,
        denied_nodes: Arc::clone(&denied_nodes),
    });
    let provider = fixture.provider(1024, egress);
    let mut observer = fixture.observer(seed_port).await;
    let (key, _, _) = key_for_cluster_port(&mut observer, fixture.ports[1], "conn00-denied").await;

    // Act
    let result = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"get","provider":"primary","key":key}),
        )
        .await;

    // Assert
    let error = result.expect_err("unlisted cluster node must be denied");
    assert_eq!(error.code, EGRESS_DENIED);
    assert!(!error.message.contains("127.0.0.1"));
    assert!(denied_nodes.load(Ordering::Acquire) >= 1);
}

#[tokio::test]
async fn real_redis_conformance_covers_all_failure_modes() {
    // Arrange
    install_test_crypto_provider();
    let Some(fixture) = RedisTestFixture::start().await else {
        return;
    };
    let provider = fixture.provider(REDIS_PASSWORD, 1024);
    let mut observer = fixture.observer().await;
    let key = "orders:42";
    let timeout_provider = RedisCacheProvider::configured(
        json!({"bindings":{"primary":{
            "urlHandle":URL_HANDLE,
            "passwordHandle":PASSWORD_HANDLE,
            "rootCaHandle":ROOT_CA_HANDLE,
            "defaultTtlMs":60_000,
            "maxTtlMs":86_400_000,
            "maxValueBytes":1024,
            "commandTimeoutMs":75
        }}}),
        fixture.secrets(REDIS_PASSWORD),
        fixture.egress(),
    )
    .expect("valid command-timeout provider");
    let timed_out_operations = [
        json!({"operation":"get","provider":"primary","key":"timed-get"}),
        json!({"operation":"exists","provider":"primary","key":"timed-exists"}),
        json!({"operation":"delete","provider":"primary","key":"timed-delete"}),
        json!({"operation":"set","provider":"primary","key":"timed-set","value":1}),
        json!({"operation":"get_or_set","provider":"primary","key":"timed-get-or-set","value":1}),
    ];
    let mut timeout_errors = Vec::new();

    // Act
    timeout_provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"get","provider":"primary","key":"timeout-warmup"}),
        )
        .await
        .expect("prewarm the timeout provider connection");
    for operation in timed_out_operations {
        let _: redis::Value = redis::cmd("CLIENT")
            .arg("PAUSE")
            .arg(1_000)
            .arg("ALL")
            .query_async(&mut observer)
            .await
            .expect("pause Redis commands");
        let result = timeout_provider.invoke(CACHE_CAPABILITY, operation).await;
        let _: redis::Value = redis::cmd("CLIENT")
            .arg("UNPAUSE")
            .query_async(&mut observer)
            .await
            .expect("resume Redis commands");
        timeout_errors.push(
            result
                .expect_err("paused Redis command reaches its deadline")
                .code,
        );
    }

    let stored = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"set","provider":"primary","key":key,"ttlMs":0,"value":{"status":"ready"}}),
        )
        .await
        .expect("atomic SET with default TTL");
    let missing_set_value = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"set","provider":"primary","key":"missing-set-value"}),
        )
        .await
        .expect_err("SET requires a value");
    let missing_atomic_value = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"get_or_set","provider":"primary","key":"missing-atomic-value"}),
        )
        .await
        .expect_err("GET_OR_SET requires a value");
    let excessive_ttl = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"set","provider":"primary","key":"excessive-ttl","ttlMs":86_400_001,"value":true}),
        )
        .await
        .expect_err("TTL is bounded by its binding");
    let cache_capability: Arc<dyn CapabilityInvoker> = Arc::clone(&provider) as _;
    let cache_input = json!({
        "operation":"cache",
        "provider":"primary",
        "key":"content",
        "inputs":[{"bytes":[99,97,99,104,101]}],
        "produce":{"value":{"computed":true}}
    });
    let cached_content = invoke_cache_handler(
        Arc::clone(&cache_capability),
        "content-first",
        cache_input.clone(),
    )
    .await
    .expect("publish content cache through Redis");
    let reused_content =
        invoke_cache_handler(Arc::clone(&cache_capability), "content-second", cache_input)
            .await
            .expect("read content cache through Redis");
    provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"set","provider":"primary","key":"fallback-live","value":{"legacy":true}}),
        )
        .await
        .expect("seed a cache-aside fallback");
    let cache_aside_input = json!({
        "operation":"cache_aside",
        "provider":"primary",
        "keys":["preferred-live","fallback-live"],
        "writeKey":"preferred-live",
        "promoteFallback":true
    });
    let fallback_content = invoke_cache_handler(
        Arc::clone(&cache_capability),
        "fallback-first",
        cache_aside_input.clone(),
    )
    .await
    .expect("read and promote the Redis cache-aside fallback");
    let promoted_content = invoke_cache_handler(
        Arc::clone(&cache_capability),
        "fallback-second",
        cache_aside_input,
    )
    .await
    .expect("read the promoted Redis cache-aside value");
    let produced_content = invoke_cache_handler(
        Arc::clone(&cache_capability),
        "cache-aside-producer",
        json!({
            "operation":"cache_aside",
            "provider":"primary",
            "keys":["produced-live"],
            "produce":{"value":{"generated":true}}
        }),
    )
    .await
    .expect("produce and store a Redis cache-aside miss");
    let corrupting_capability: Arc<dyn CapabilityInvoker> = Arc::new(StagingCorruptingCapability {
        inner: Arc::clone(&provider),
        observer: Mutex::new(observer.clone()),
    });
    let incomplete_staging = invoke_cache_handler(
        corrupting_capability,
        "corrupt-content-stage",
        json!({
            "operation":"cache",
            "provider":"primary",
            "key":"corrupt-stage",
            "inputs":[{"bytes":[115,116,97,103,101]}],
            "produce":{"value":{"mustNotPublish":true}}
        }),
    )
    .await;
    let ttl: i64 = redis::cmd("PTTL")
        .arg("flektor:cache:v1:primary:key:orders:42")
        .query_async(&mut observer)
        .await
        .expect("read TTL");
    let value = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"get","provider":"primary","key":key}),
        )
        .await
        .expect("read stored value");
    let isolated = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"get","provider":"secondary","key":key}),
        )
        .await
        .expect("binding isolation");
    let existence = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"exists","provider":"primary","key":key}),
        )
        .await
        .expect("check existing cache entry");
    provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"set","provider":"primary","key":"delete-me","value":true}),
        )
        .await
        .expect("seed entry for delete");
    let deleted_entry = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"delete","provider":"primary","key":"delete-me"}),
        )
        .await
        .expect("delete an existing namespaced entry");
    let deleted_existence = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"exists","provider":"primary","key":"delete-me"}),
        )
        .await
        .expect("check deleted cache entry");
    let oversized_key = "k".repeat(513);
    provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"set","provider":"primary","key":oversized_key,"value":"hashed"}),
        )
        .await
        .expect("hashed key");
    let too_large = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"set","provider":"primary","key":"too-large","value":"x".repeat(2048)}),
        )
        .await
        .expect_err("oversized value rejected before Redis write");
    let oversized_stored_value = vec![b'x'; 2048];
    let _: String = redis::cmd("SET")
        .arg("flektor:cache:v1:primary:key:oversized-stored")
        .arg(&oversized_stored_value)
        .arg("PX")
        .arg(60_000)
        .query_async(&mut observer)
        .await
        .expect("seed an oversized external value");
    let oversized_read = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"get","provider":"primary","key":"oversized-stored"}),
        )
        .await
        .expect_err("oversized Redis result is bounded before GET");
    let denied_provider = fixture.provider_with_egress(
        REDIS_PASSWORD,
        1024,
        Arc::new(PolicyEgressAuthorizer::new(
            EgressPolicy::default(),
            LoopbackResolver,
        )),
    );
    let denied_egress = denied_provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"get","provider":"primary","key":"denied-key"}),
        )
        .await
        .expect_err("denied egress is rejected before Redis connect");
    let outside: String = redis::cmd("SET")
        .arg("unprefixed-key")
        .arg("preserved")
        .query_async(&mut observer)
        .await
        .expect("seed key outside provider prefix");
    let _ = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"delete","provider":"primary","key":"unprefixed-key"}),
        )
        .await
        .expect("delete namespaced key");
    let outside_exists: bool = redis::cmd("EXISTS")
        .arg("unprefixed-key")
        .query_async(&mut observer)
        .await
        .expect("verify outside key");
    let damaged_body = b"truncated";
    let mut damaged = Vec::new();
    damaged.extend_from_slice(b"FLKCACHE");
    damaged.extend_from_slice(&[1, 0, 0, 0]);
    damaged.extend_from_slice(&(damaged_body.len() as u64).to_be_bytes());
    damaged.extend_from_slice(&[0; 32]);
    damaged.extend_from_slice(damaged_body);
    let _: String = redis::cmd("SET")
        .arg("flektor:cache:v1:primary:key:damaged")
        .arg(&damaged)
        .arg("PX")
        .arg(60_000)
        .query_async(&mut observer)
        .await
        .expect("seed damaged cache envelope");
    let damaged_read = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"get","provider":"primary","key":"damaged"}),
        )
        .await
        .expect("damaged envelope is a cache miss");
    let damaged_exists: bool = redis::cmd("EXISTS")
        .arg("flektor:cache:v1:primary:key:damaged")
        .query_async(&mut observer)
        .await
        .expect("check damaged entry eviction");
    let _: String = redis::cmd("SET")
        .arg("flektor:cache:v1:primary:key:repair-me")
        .arg(&damaged)
        .arg("PX")
        .arg(60_000)
        .query_async(&mut observer)
        .await
        .expect("seed damaged entry for atomic repair");
    let repaired = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"get_or_set","provider":"primary","key":"repair-me","value":{"repair":true}}),
        )
        .await
        .expect("replace a damaged entry atomically");
    let repaired_read = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"get","provider":"primary","key":"repair-me"}),
        )
        .await
        .expect("read repaired entry");
    let _: String = redis::cmd("SET")
        .arg("flektor:cache:v1:primary:key:empty-damaged")
        .arg(Vec::<u8>::new())
        .arg("PX")
        .arg(60_000)
        .query_async(&mut observer)
        .await
        .expect("seed an empty damaged envelope");
    let empty_damaged_read = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"get","provider":"primary","key":"empty-damaged"}),
        )
        .await
        .expect("empty envelope is a cache miss");
    let empty_damaged_exists: bool = redis::cmd("EXISTS")
        .arg("flektor:cache:v1:primary:key:empty-damaged")
        .query_async(&mut observer)
        .await
        .expect("check empty damaged entry eviction");
    let short_lived = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"set","provider":"primary","key":"expiring","ttlMs":1,"value":1}),
        )
        .await
        .expect("short-lived set");
    let expires_by_deadline = timeout(Duration::from_secs(2), async {
        loop {
            let ttl: i64 = redis::cmd("PTTL")
                .arg("flektor:cache:v1:primary:key:expiring")
                .query_async(&mut observer)
                .await
                .expect("poll entry expiry");
            if ttl == -2 {
                break;
            }
            TaskYieldNow().await;
        }
    })
    .await;
    let concurrent = (0..16)
        .map(|index| {
            let provider = Arc::clone(&provider);
            tokio::spawn(async move {
                provider
                    .invoke(
                        CACHE_CAPABILITY,
                        json!({"operation":"get_or_set","provider":"primary","key":"atomic","ttlMs":5000,"value":{"writer":index}}),
                    )
                    .await
            })
        })
        .collect::<Vec<_>>();
    let concurrent_results = FutureJoinAll(concurrent).await;
    let final_atomic = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"get","provider":"primary","key":"atomic"}),
        )
        .await
        .expect("read atomic entry");
    let long_key = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"get","provider":"primary","key":oversized_key}),
        )
        .await
        .expect("read hashed key");
    let wrong_password_provider = fixture.provider("incorrect-password", 1024);
    let bad_credentials = wrong_password_provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"get","provider":"primary","key":"sensitive-user-key"}),
        )
        .await
        .expect_err("invalid credentials are rejected");
    fixture
        .container
        .stop_with_timeout(Some(0))
        .await
        .expect("stop Redis service");
    let service_loss = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"get","provider":"primary","key":"after-stop"}),
        )
        .await
        .expect_err("Redis loss is typed");
    fixture
        .container
        .start()
        .await
        .expect("restart Redis after the transient outage");
    assert_eq!(
        fixture
            .container
            .get_host_port_ipv4(6379)
            .await
            .expect("Redis TLS port after restart"),
        fixture.port,
        "Redis test endpoint remains stable across restarts"
    );
    let recovered_connection = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"get","provider":"primary","key":"after-restart"}),
        )
        .await
        .expect("provider reconnects after the Redis service returns");
    let mut recovered_service = fixture.observer().await;
    let recovered_ping: String = redis::cmd("PING")
        .query_async(&mut recovered_service)
        .await
        .expect("Redis service responds after reconnection");
    let shutdown_result = provider.shutdown(Duration::from_secs(2)).await;

    // Assert
    assert_eq!(timeout_errors, ["DATA_TIMEOUT"; 5]);
    assert_eq!(stored["stored"], true);
    assert_eq!(missing_set_value.code, "DATA_UNSUPPORTED");
    assert_eq!(missing_atomic_value.code, "DATA_UNSUPPORTED");
    assert_eq!(excessive_ttl.code, "DATA_LIMIT_EXCEEDED");
    assert_eq!(cached_content["hit"], false);
    assert_eq!(cached_content["value"], json!({"computed":true}));
    assert_eq!(reused_content["hit"], true);
    assert_eq!(reused_content["value"], json!({"computed":true}));
    assert_eq!(fallback_content["source"], "fallback");
    assert_eq!(promoted_content["source"], "preferred");
    assert_eq!(produced_content["source"], "producer");
    assert_eq!(
        incomplete_staging
            .expect_err("incomplete Redis staging cannot be published")
            .code,
        "FLEKTOR.CACHE.ATOMIC_PUBLISH_FAILED"
    );
    assert!(ttl > 0 && ttl <= 60_000);
    assert_eq!(value, json!({"hit":true,"value":{"status":"ready"}}));
    assert_eq!(isolated, json!({"hit":false}));
    assert_eq!(existence, json!({"exists":true}));
    assert_eq!(deleted_entry, json!({"deleted":true}));
    assert_eq!(deleted_existence, json!({"exists":false}));
    assert_eq!(too_large.code, "DATA_LIMIT_EXCEEDED");
    assert_eq!(oversized_read.code, "DATA_LIMIT_EXCEEDED");
    assert_eq!(denied_egress.code, EGRESS_DENIED);
    assert!(!denied_egress.to_string().contains("127.0.0.1"));
    assert_eq!(outside, "OK");
    assert!(outside_exists);
    assert_eq!(damaged_read, json!({"hit":false}));
    assert!(!damaged_exists);
    assert_eq!(repaired, json!({"hit":false,"value":{"repair":true}}));
    assert_eq!(repaired_read, json!({"hit":true,"value":{"repair":true}}));
    assert_eq!(empty_damaged_read, json!({"hit":false}));
    assert!(!empty_damaged_exists);
    assert_eq!(short_lived["stored"], true);
    assert!(expires_by_deadline.is_ok());
    assert!(concurrent_results.iter().all(Result::is_ok));
    assert!(final_atomic["value"]["writer"].as_u64().is_some());
    assert_eq!(long_key, json!({"hit":true,"value":"hashed"}));
    RedactionProbe::new(["incorrect-password", "sensitive-user-key"])
        .assert_absent(&bad_credentials)
        .expect("credential errors omit secrets and cache keys");
    assert!(shutdown_result.is_ok());
    assert!(matches!(
        service_loss.code.as_str(),
        "DATA_TRANSIENT" | "DATA_TIMEOUT"
    ));
    assert!(!service_loss.to_string().contains("after-stop"));
    assert_eq!(recovered_ping, "PONG");
    assert_eq!(recovered_connection, json!({"hit":false}));
}

#[tokio::test]
async fn conn02_cache_operations_cover_atomicity_bounds_batches_namespaces_and_refresh() {
    // Arrange
    install_test_crypto_provider();
    let Some(fixture) = RedisTestFixture::start().await else {
        return;
    };
    let provider = fixture.provider(REDIS_PASSWORD, 1_024);
    let mut observer = fixture.observer().await;
    let counter_key = "conn02-counter";
    let counter_redis_key = format!("flektor:cache:v1:primary:counter:key:{counter_key}");

    // Act: concurrent increments and the TTL-only-on-creation rule.
    let mut increments = JoinSet::new();
    for _ in 0..32 {
        let provider = Arc::clone(&provider);
        increments.spawn(async move {
            provider
                .invoke(
                    CACHE_CAPABILITY,
                    json!({
                        "operation":"increment",
                        "provider":"primary",
                        "key":"conn02-counter",
                        "delta":1,
                        "ttlMs":10_000
                    }),
                )
                .await
        });
    }
    let mut returned_counts = Vec::with_capacity(32);
    while let Some(result) = increments.join_next().await {
        returned_counts.push(
            result.expect("increment task").expect("atomic increment")["value"]
                .as_i64()
                .expect("counter value is an integer"),
        );
    }
    returned_counts.sort_unstable();
    let shortened_ttl: i64 = redis::cmd("PEXPIRE")
        .arg(&counter_redis_key)
        .arg(5_000)
        .query_async(&mut observer)
        .await
        .expect("shorten counter TTL before repeated increment");
    assert_eq!(
        shortened_ttl, 1,
        "counter exists before TTL preservation check"
    );
    let ttl_before: i64 = redis::cmd("PTTL")
        .arg(&counter_redis_key)
        .query_async(&mut observer)
        .await
        .expect("read counter TTL before repeated increment");
    provider
        .invoke(
            CACHE_CAPABILITY,
            json!({
                "operation":"increment",
                "provider":"primary",
                "key":counter_key,
                "delta":1,
                "ttlMs":10_000
            }),
        )
        .await
        .expect("repeat counter increment");
    let ttl_after: i64 = redis::cmd("PTTL")
        .arg(&counter_redis_key)
        .query_async(&mut observer)
        .await
        .expect("read counter TTL after repeated increment");
    let counter = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"get_counter","provider":"primary","key":counter_key}),
        )
        .await
        .expect("read atomic counter");
    let bounded = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({
                "operation":"decrement",
                "provider":"primary",
                "key":counter_key,
                "delta":100,
                "minValue":0,
                "ttlMs":10_000
            }),
        )
        .await;
    let counter_write = json!({
        "operation":"increment",
        "provider":"primary",
        "key":"conn02-deduplicated-counter",
        "delta":1,
        "ttlMs":10_000,
        "effectKey":"conn02-effect-once"
    });
    let first_counter_write = provider
        .invoke(CACHE_CAPABILITY, counter_write.clone())
        .await
        .expect("first keyed counter increment");
    let repeated_counter_write = provider
        .invoke(CACHE_CAPABILITY, counter_write)
        .await
        .expect("repeated keyed counter increment");

    // Act: set-if-absent contention and digest compare-and-set contention.
    let mut claims = JoinSet::new();
    for index in 0..16 {
        let provider = Arc::clone(&provider);
        claims.spawn(async move {
            provider
                .invoke(
                    CACHE_CAPABILITY,
                    json!({
                        "operation":"set_if_absent",
                        "provider":"primary",
                        "key":"conn02-claim",
                        "value":{"winner":index},
                        "ttlMs":10_000
                    }),
                )
                .await
        });
    }
    let mut claim_winners = 0;
    while let Some(result) = claims.join_next().await {
        claim_winners += usize::from(
            result.expect("claim task").expect("claim request")["stored"]
                .as_bool()
                .unwrap_or(false),
        );
    }
    provider
        .invoke(
            CACHE_CAPABILITY,
            json!({
                "operation":"set",
                "provider":"primary",
                "key":"conn02-cas",
                "value":{"revision":0},
                "ttlMs":10_000
            }),
        )
        .await
        .expect("prime CAS value");
    let cas_bytes: Vec<u8> = redis::cmd("GET")
        .arg("flektor:cache:v1:primary:key:conn02-cas")
        .query_async(&mut observer)
        .await
        .expect("read CAS envelope");
    let expected_digest = format!("sha256:{}", hex::encode(&cas_bytes[20..52]));
    let mut cas_writers = JoinSet::new();
    for revision in [1, 2] {
        let provider = Arc::clone(&provider);
        let expected_digest = expected_digest.clone();
        cas_writers.spawn(async move {
            provider
                .invoke(
                    CACHE_CAPABILITY,
                    json!({
                        "operation":"compare_and_set",
                        "provider":"primary",
                        "key":"conn02-cas",
                        "value":{"revision":revision},
                        "expectedDigest":expected_digest,
                        "ttlMs":10_000
                    }),
                )
                .await
        });
    }
    let mut cas_winners = 0;
    while let Some(result) = cas_writers.join_next().await {
        cas_winners += usize::from(
            result.expect("CAS task").expect("CAS request")["stored"]
                .as_bool()
                .unwrap_or(false),
        );
    }

    // Act: batch order, per-entry failures, lifetime extension, and namespace generations.
    let batch = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({
                "operation":"mset",
                "provider":"primary",
                "keys":["conn02-batch-a", "conn02-batch-large", "conn02-batch-corrupt"],
                "values":[1, "x".repeat(2_000), 3],
                "ttlMs":10_000
            }),
        )
        .await
        .expect("bounded partial mset");
    let corrupt_key = "flektor:cache:v1:primary:key:conn02-batch-corrupt";
    let _: String = redis::cmd("SET")
        .arg(corrupt_key)
        .arg("invalid-envelope")
        .arg("PX")
        .arg(10_000)
        .query_async(&mut observer)
        .await
        .expect("insert one corrupt batch entry");
    let wrong_type_key = "flektor:cache:v1:primary:key:conn02-batch-wrong-type";
    let _: i64 = redis::cmd("HSET")
        .arg(wrong_type_key)
        .arg("field")
        .arg("value")
        .query_async(&mut observer)
        .await
        .expect("insert one non-string batch entry");
    let batch_read = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({
                "operation":"mget",
                "provider":"primary",
                "keys":["conn02-batch-a", "conn02-batch-large", "conn02-batch-corrupt", "conn02-batch-wrong-type"]
            }),
        )
        .await
        .expect("bounded partial mget");
    let batch_deleted = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({
                "operation":"mdelete",
                "provider":"primary",
                "keys":["conn02-batch-a", "conn02-batch-corrupt", "conn02-batch-wrong-type"]
            }),
        )
        .await
        .expect("pipelined mdelete");
    provider
        .invoke(
            CACHE_CAPABILITY,
            json!({
                "operation":"set",
                "provider":"primary",
                "key":"conn02-lifetime",
                "value":true,
                "ttlMs":10_000
            }),
        )
        .await
        .expect("prime touch value");
    let lifetime = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"ttl","provider":"primary","key":"conn02-lifetime"}),
        )
        .await
        .expect("inspect lifetime");
    let touched = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({
                "operation":"touch",
                "provider":"primary",
                "key":"conn02-lifetime",
                "ttlMs":20_000
            }),
        )
        .await
        .expect("extend lifetime without rewriting");
    provider
        .invoke(
            CACHE_CAPABILITY,
            json!({
                "operation":"set",
                "provider":"primary",
                "key":"conn02-namespaced",
                "namespace":"orders",
                "value":{"visible":true},
                "ttlMs":10_000
            }),
        )
        .await
        .expect("write namespaced entry");
    let invalidated = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({"operation":"invalidate_namespace","provider":"primary","namespace":"orders"}),
        )
        .await
        .expect("advance namespace generation");
    let namespaced_after_invalidation = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({
                "operation":"get",
                "provider":"primary",
                "key":"conn02-namespaced",
                "namespace":"orders"
            }),
        )
        .await
        .expect("read invalidated namespace");

    // Act: stale-while-refresh and negative cache through the connector handler.
    let prime_stale = invoke_cache_handler(
        provider.clone(),
        "conn02-stale-prime",
        json!({
            "operation":"cache_aside",
            "provider":"primary",
            "keys":["conn02-stale"],
            "ttlMs":10_000,
            "staleForMs":5_000,
            "produce":{"value":{"revision":1}}
        }),
    )
    .await
    .expect("prime cache-aside stale value");
    let shortened_stale_ttl: i64 = redis::cmd("PEXPIRE")
        .arg("flektor:cache:v1:primary:key:conn02-stale")
        .arg(4_000)
        .query_async(&mut observer)
        .await
        .expect("enter the stale window without waiting on wall time");
    assert_eq!(shortened_stale_ttl, 1, "stale value exists before refresh");
    let refreshed_stale = invoke_cache_handler(
        provider.clone(),
        "conn02-stale-refresh",
        json!({
            "operation":"cache_aside",
            "provider":"primary",
            "keys":["conn02-stale"],
            "ttlMs":10_000,
            "staleForMs":5_000,
            "produce":{"value":{"revision":2}}
        }),
    )
    .await
    .expect("single caller refreshes stale value");
    let negative_first = invoke_cache_handler(
        provider.clone(),
        "conn02-negative-first",
        json!({
            "operation":"cache_aside",
            "provider":"primary",
            "keys":["conn02-negative"],
            "negativeCacheTtlMs":5_000,
            "produce":{"value":null}
        }),
    )
    .await
    .expect("write negative cache marker");
    let negative_second = invoke_cache_handler(
        provider.clone(),
        "conn02-negative-second",
        json!({
            "operation":"cache_aside",
            "provider":"primary",
            "keys":["conn02-negative"],
            "negativeCacheTtlMs":5_000,
            "produce":{"value":{"mustNotRun":true}}
        }),
    )
    .await
    .expect("negative cache marker suppresses a repeated producer call");

    // Act: restarting Redis flushes server-side script state; the provider executes it again.
    fixture
        .container
        .stop_with_timeout(Some(0))
        .await
        .expect("stop Redis after promotion operations");
    fixture.container.start().await.expect("restart Redis");
    let mut restarted = provider
        .invoke(
            CACHE_CAPABILITY,
            json!({
                "operation":"increment",
                "provider":"primary",
                "key":"conn02-after-restart",
                "delta":1,
                "ttlMs":10_000,
                "effectKey":"conn02-restart-effect"
            }),
        )
        .await;
    if restarted
        .as_ref()
        .is_err_and(|error| matches!(error.code.as_str(), "DATA_TRANSIENT" | "DATA_TIMEOUT"))
    {
        restarted = provider
            .invoke(
                CACHE_CAPABILITY,
                json!({
                    "operation":"increment",
                    "provider":"primary",
                    "key":"conn02-after-restart",
                    "delta":1,
                    "ttlMs":10_000,
                    "effectKey":"conn02-restart-effect"
                }),
            )
            .await;
    }

    // Assert
    assert_eq!(returned_counts, (1..=32).collect::<Vec<_>>());
    assert_eq!(counter["value"], 33);
    assert!(
        ttl_before > 0
            && ttl_before <= 5_000
            && ttl_after > 0
            && ttl_after <= ttl_before
            && ttl_after < 10_000,
        "counter TTL changed from {ttl_before} ms to {ttl_after} ms"
    );
    assert_eq!(first_counter_write["value"], 1);
    assert_eq!(repeated_counter_write["value"], 1);
    assert_eq!(repeated_counter_write["deduplicated"], true);
    assert_eq!(
        bounded.expect_err("counter bound is atomic").code,
        "DATA_LIMIT_EXCEEDED"
    );
    assert_eq!(claim_winners, 1);
    assert_eq!(cas_winners, 1);
    assert_eq!(batch["results"][0]["stored"], true);
    assert_eq!(batch["results"][1]["error"], "DATA_LIMIT_EXCEEDED");
    assert_eq!(batch_read["results"][0]["value"], 1);
    assert_eq!(batch_read["results"][1]["hit"], false);
    assert_eq!(batch_read["results"][2]["error"], "DATA_UNSUPPORTED");
    assert_eq!(batch_read["results"][3]["error"], "DATA_UNSUPPORTED");
    assert_eq!(batch_deleted["results"][0]["deleted"], true);
    assert_eq!(batch_deleted["results"][1]["deleted"], true);
    assert_eq!(batch_deleted["results"][2]["deleted"], true);
    assert_eq!(lifetime["exists"], true);
    assert_eq!(touched["touched"], true);
    assert_eq!(invalidated["generation"], 1);
    assert_eq!(namespaced_after_invalidation["hit"], false);
    assert_eq!(prime_stale["source"], "producer");
    assert_eq!(refreshed_stale["source"], "producer");
    assert_eq!(refreshed_stale["value"]["revision"], 2);
    assert_eq!(negative_first["source"], "negative");
    assert_eq!(negative_second["source"], "negative");
    assert_eq!(
        restarted.expect("counter script runs after Redis restart")["value"],
        1
    );
}

#[tokio::test]
async fn mass_cancellation_releases_all_cache_invocations_before_egress_connects() {
    // Arrange
    let egress = Arc::new(BlockingEgressAuthorizer::new());
    let provider = Arc::new(
        RedisCacheProvider::configured(
            json!({
                "bindings": {
                    "primary": {
                        "urlHandle": URL_HANDLE,
                        "passwordHandle": PASSWORD_HANDLE
                    }
                }
            }),
            Arc::new(TestSecretResolver {
                endpoint: "rediss://cache.example.test:6379".into(),
                password: REDIS_PASSWORD.into(),
            }),
            egress.clone(),
        )
        .expect("valid cancellation fixture provider"),
    );
    let harness = MassCancellationHarness::new(16, 0x38_172)
        .expect("cancellation harness accepts bounded invocations");
    let invocation_provider = Arc::clone(&provider);
    let invocation_egress = Arc::clone(&egress);

    // Act
    let report = harness
        .run(move |_, cancellation| {
            let provider = Arc::clone(&invocation_provider);
            let egress = Arc::clone(&invocation_egress);
            async move {
                let mut invocation = tokio::spawn(async move {
                    provider
                        .invoke(
                            CACHE_CAPABILITY,
                            json!({"operation":"exists","provider":"primary","key":"cancel"}),
                        )
                        .await
                        .map(|_| ())
                });
                egress.wait_for_started(16).await;
                tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => {
                        invocation.abort();
                        let _ = invocation.await;
                        Err(OperatorError::cancelled())
                    }
                    result = &mut invocation => match result {
                        Ok(result) => result,
                        Err(_) => Err(OperatorError::cancelled()),
                    }
                }
            }
        })
        .await;
    let shutdown = provider.shutdown(Duration::from_secs(1)).await;

    // Assert
    assert_eq!(report.started, 16);
    assert_eq!(report.cancelled, 16, "{report:?}");
    assert_eq!(report.failed, 0, "{report:?}");
    assert!(report.is_clean(), "{report:?}");
    assert!(shutdown.is_ok());
}
