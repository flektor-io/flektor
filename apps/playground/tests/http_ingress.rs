//! Cross-layer HTTP ingress recovery over the durable PostgreSQL start ledger.
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::collections::BTreeMap;
use std::env::var as EnvVar;
use std::io::ErrorKind;
use std::net::SocketAddr;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{Duration as ChronoDuration, Utc};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{Mutex, Notify};
use tokio::time::timeout;

use flektor_contracts::domain::context::{InvocationTarget, NodeContext, Principal, ProductScope};
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::utils::Version;
use flektor_contracts::domain::workflow::{
    DefinitionArtifact, DefinitionProvenance, EventCatalog, EventSchema, InvocationTrigger,
    SourceBinding, SourceBindingRef, SourceBindingTarget, TriggerSource, ValueExpression,
    WorkflowDocument, WorkflowProgram, WorkflowRegistration,
};
use flektor_contracts::ports::{
    DURABLE_ACTIVATION_PORT_NAME, DurableActivationPort, EngineMembershipConfig,
    EngineMembershipPort, ExecutionStore, IngestReceipt, IngressEnvelope, IngressError,
    JobConsumer, JobQueue, RuntimeEventSource, SchedulerAdapter, SourceBindingRegistryPort,
    StateStorePort, TimerPort,
};
use flektor_host::ingress_http::{
    BearerProfile, GitHubEvent, GitHubIdentity, GitHubProfile, HttpIngressAdapter,
    HttpIngressConfig, HttpIngressProfileRoute, HttpIngressRoute, IngressLimits, IngressProfile,
    IngressShutdownError, RunningHttpIngress, SecretWindow,
};
use flektor_host::storage_postgres_implementation::{
    PostgresDurableActivationStore, PostgresJobQueue, PostgresMembership, PostgresOptions,
    PostgresScheduler, PostgresStateStore, PostgresStorage, PostgresTimer, PostgresTls, TlsMode,
};
use flektor_hosting_testkit::FixturePort;
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use flektor_sdk::host::{AdapterBundle, HostBuilder, PersistenceBundle, QueueBundle};
use flektor_sdk::runtime::FlektorRuntime;
use testcontainers_modules::{postgres::Postgres, testcontainers::ContainerAsync};

const WORKFLOW_ID: &str = "http-ingress-recovery";
const BINDING_ID: &str = "orders-http";
const EVENT_PATH: &str = "/events/orders";
const GITHUB_BINDING_ID: &str = "github-http";
const GITHUB_EVENT_PATH: &str = "/events/github";
const GITHUB_DELIVERY_ID: &str = "123e4567-e89b-12d3-a456-426614174000";
const GITHUB_SECRET: &[u8] = b"flektor-github-ingress-github-secret-long-enough-for-tests";
const GITHUB_BODY: &str =
    "{\"repository\":{\"full_name\":\"flektor/repo\"},\"action\":\"created\"}";
const GITHUB_CHANGED_BODY: &str =
    "{\"repository\":{\"full_name\":\"flektor/repo\"},\"action\":\"closed\"}";
const GITHUB_SIGNATURE: &str =
    "sha256=27f10d7196cf0659583f4b6fe60c8daed194da81dbab06d43c0ef1b3af81e988";
const GITHUB_CHANGED_SIGNATURE: &str =
    "sha256=a4b245b608469cbd53614fa885d46b4c80591a389c6872d181be5b8d6a44c298";
const IO_DEADLINE: Duration = Duration::from_secs(10);

struct HeldDurableReply {
    inner: Arc<dyn RuntimeEventSource>,
    hold_first: AtomicBool,
    receipt: Mutex<Option<IngestReceipt>>,
    persisted: Notify,
    release: Notify,
}

impl HeldDurableReply {
    fn new(inner: Arc<dyn RuntimeEventSource>) -> Self {
        Self {
            inner,
            hold_first: AtomicBool::new(true),
            receipt: Mutex::new(None),
            persisted: Notify::new(),
            release: Notify::new(),
        }
    }

    async fn durable_receipt(&self) -> IngestReceipt {
        timeout(IO_DEADLINE, self.persisted.notified())
            .await
            .expect("durable source reply reached the response barrier");
        self.receipt
            .lock()
            .await
            .clone()
            .expect("source persisted a receipt before notifying the test")
    }
}

#[async_trait]
impl RuntimeEventSource for HeldDurableReply {
    async fn ingest(
        &self,
        context: &NodeContext,
        binding: SourceBindingRef,
        envelope: IngressEnvelope,
    ) -> Result<IngestReceipt, IngressError> {
        let receipt = self.inner.ingest(context, binding, envelope).await?;
        if self.hold_first.swap(false, Ordering::AcqRel) {
            *self.receipt.lock().await = Some(receipt.clone());
            self.persisted.notify_one();
            self.release.notified().await;
        }
        Ok(receipt)
    }
}

struct FailedDurableReply {
    inner: Arc<dyn RuntimeEventSource>,
    fail_first: AtomicBool,
}

#[async_trait]
impl RuntimeEventSource for FailedDurableReply {
    async fn ingest(
        &self,
        context: &NodeContext,
        binding: SourceBindingRef,
        envelope: IngressEnvelope,
    ) -> Result<IngestReceipt, IngressError> {
        let receipt = self.inner.ingest(context, binding, envelope).await?;
        if self.fail_first.swap(false, Ordering::AcqRel) {
            return Err(IngressError::Unavailable);
        }
        Ok(receipt)
    }
}

struct UnusedSecrets;

impl SecretHandleResolver for UnusedSecrets {
    fn resolve(&self, _handle: &str) -> Result<Vec<u8>, OperatorError> {
        Err(OperatorError::new(
            "TEST_SECRET_UNAVAILABLE",
            "the loopback test has no secret profile",
        ))
    }
}

struct PostgresDatabase {
    _container: ContainerAsync<Postgres>,
    connection: String,
}

struct PostgresSecrets(String);

impl SecretHandleResolver for PostgresSecrets {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        if handle == "postgres/test-dsn" {
            Ok(self.0.as_bytes().to_vec())
        } else {
            Err(OperatorError::new(
                "TEST_SECRET_UNAVAILABLE",
                "the PostgreSQL test connection is unavailable",
            ))
        }
    }
}

impl PostgresDatabase {
    async fn start() -> Option<Self> {
        if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
            eprintln!("SKIP HTTP ingress PostgreSQL recovery: set FLEKTOR_TEST_SERVICES=1");
            return None;
        }
        if !Command::new("docker")
            .arg("info")
            .output()
            .is_ok_and(|output| output.status.success())
        {
            eprintln!("SKIP HTTP ingress PostgreSQL recovery: Docker is unavailable");
            return None;
        }
        let container = FixturePort::start(Postgres::default(), 5432)
            .await
            .expect("start PostgreSQL test service");
        let host = container.get_host().await.expect("PostgreSQL host");
        let port = container
            .get_host_port_ipv4(5432)
            .await
            .expect("mapped PostgreSQL port");
        Some(Self {
            _container: container,
            connection: format!(
                "postgres://postgres:postgres@{host}:{port}/postgres?sslmode=disable"
            ),
        })
    }

    async fn connect(&self) -> Arc<PostgresStorage> {
        let resolver = PostgresSecrets(self.connection.clone());
        let options = PostgresOptions::new("postgres/test-dsn")
            .with_tls(PostgresTls {
                mode: TlsMode::Disable,
                root_certificate: None,
                client_certificate: None,
                client_key: None,
            })
            .expect("configure PostgreSQL test TLS");
        let storage = PostgresStorage::connect(options, &resolver)
            .await
            .expect("connect PostgreSQL test service");
        storage
            .migrate_schema()
            .await
            .expect("apply PostgreSQL migrations");
        Arc::new(storage)
    }
}

struct GitHubSecrets;

impl SecretHandleResolver for GitHubSecrets {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        if handle == "github-webhook" {
            Ok(GITHUB_SECRET.to_vec())
        } else {
            Err(OperatorError::new(
                "TEST_SECRET_UNAVAILABLE",
                "the configured GitHub secret is unavailable",
            ))
        }
    }
}

/// Restores explicit binding configuration while PostgreSQL owns receipt and admission durability.
struct ConfiguredBindings {
    orders: SourceBinding,
    github: SourceBinding,
}

impl ConfiguredBindings {
    fn new() -> Self {
        Self {
            orders: SourceBinding {
                scope: ProductScope::default(),
                binding_id: BINDING_ID.into(),
                source_kind: "http".into(),
                topic: "orders.created".into(),
                revision: 1,
                target: SourceBindingTarget::WorkflowTrigger {
                    trigger_id: "orders-trigger".into(),
                },
                enabled: true,
            },
            github: SourceBinding {
                scope: ProductScope::default(),
                binding_id: GITHUB_BINDING_ID.into(),
                source_kind: "http".into(),
                topic: "github.push".into(),
                revision: 1,
                target: SourceBindingTarget::WorkflowTrigger {
                    trigger_id: "github-trigger".into(),
                },
                enabled: true,
            },
        }
    }

    fn all(&self) -> [SourceBinding; 2] {
        [self.orders.clone(), self.github.clone()]
    }
}

#[async_trait]
impl SourceBindingRegistryPort for ConfiguredBindings {
    async fn register(
        &self,
        context: &NodeContext,
        binding: SourceBinding,
    ) -> Result<SourceBinding, CoreError> {
        if !self.all().contains(&binding) || context.execution.scope != binding.scope {
            return Err(CoreError::InvalidCommand {
                reason: "the test binding configuration is immutable".into(),
            });
        }
        binding.validate()?;
        Ok(binding)
    }

    async fn lookup(
        &self,
        context: &NodeContext,
        binding: &SourceBindingRef,
    ) -> Result<Option<SourceBinding>, CoreError> {
        Ok(self.all().into_iter().find(|configured| {
            context.execution.scope == configured.scope && binding == &configured.reference()
        }))
    }

    async fn active_bindings(
        &self,
        context: &NodeContext,
    ) -> Result<Vec<SourceBinding>, CoreError> {
        Ok(self
            .all()
            .into_iter()
            .filter(|binding| context.execution.scope == binding.scope)
            .collect())
    }
}

struct RecoveryFixture;

impl RecoveryFixture {
    async fn runtime(database: &PostgresDatabase) -> FlektorRuntime {
        let storage = database.connect().await;
        let bindings = Arc::new(ConfiguredBindings::new());
        let membership: Arc<dyn EngineMembershipPort> = Arc::new(
            PostgresMembership::new((*storage).clone(), EngineMembershipConfig::default())
                .expect("PostgreSQL engine membership"),
        );
        let execution_store: Arc<dyn ExecutionStore> = storage.clone();
        let state_store: Arc<dyn StateStorePort> =
            Arc::new(PostgresStateStore::new(storage.as_ref().clone()));
        let postgres_queue = Arc::new(PostgresJobQueue::new(storage.as_ref().clone()));
        let queue: Arc<dyn JobQueue> = postgres_queue.clone();
        let consumer: Arc<dyn JobConsumer> = postgres_queue;
        let scheduler: Arc<dyn SchedulerAdapter> =
            Arc::new(PostgresScheduler::new(storage.as_ref().clone()));
        let timer: Arc<dyn TimerPort> = Arc::new(PostgresTimer::new(storage.as_ref().clone()));
        let activation: Arc<dyn DurableActivationPort> = Arc::new(
            PostgresDurableActivationStore::new(storage.as_ref().clone())
                .expect("selected schema module"),
        );
        let adapters = AdapterBundle::new()
            .persistence(PersistenceBundle::new(execution_store).with_state_store(state_store))
            .queue(QueueBundle::new(queue, consumer))
            .port("scheduler", scheduler)
            .port("timer", timer)
            .port("engine_membership", membership)
            .port(DURABLE_ACTIVATION_PORT_NAME, activation)
            .resource(Arc::new(storage.readiness_resource()));
        let host = HostBuilder::new()
            .builtins_all()
            .adapters(adapters)
            .expect("install PostgreSQL durability adapters")
            .source_bindings(bindings.clone())
            .build()
            .expect("compose PostgreSQL Host");
        let mut runtime = FlektorRuntime::from_host(host).expect("compose durable runtime");
        runtime
            .register_workflow(Self::registration())
            .await
            .expect("register the durable source workflow");
        for binding in bindings.all() {
            runtime
                .register_source_binding(binding)
                .await
                .expect("register durable HTTP source binding");
        }
        runtime.serve().expect("serve durable workflow admissions");
        runtime
    }

    fn registration() -> WorkflowRegistration {
        let mut document = WorkflowDocument::from_json_str(
            &json!({
                "api_version": "1.0.0",
                "workflow": {
                    "id": WORKFLOW_ID,
                    "entry": ["start"],
                    "event_schema": {"type": "object"}
                },
                "nodes": [{"id": "start", "operation": "mapping"}]
            })
            .to_string(),
        )
        .expect("workflow document");
        let mut catalog = EventCatalog::new("1");
        catalog
            .insert(
                "order.created",
                EventSchema::new(json!({"type": "object"})).expect("event schema"),
            )
            .expect("register event schema");
        catalog
            .insert(
                "push",
                EventSchema::new(json!({"type": "object"})).expect("event schema"),
            )
            .expect("register GitHub event schema");
        document.event_catalog = Some(catalog.snapshot().expect("event catalog snapshot"));
        let trigger = InvocationTrigger {
            id: "orders-trigger".into(),
            source: TriggerSource::Event {
                name: "order.created".into(),
                predicate: None,
            },
            target: InvocationTarget::WorkflowRun {
                workflow_id: WORKFLOW_ID.into(),
                version: document.api_version,
                scope: None,
            },
            key: None,
            input: ValueExpression::Literal(json!({"input": "constant-trigger-input"})),
            idempotency: ValueExpression::Literal(json!("constant-trigger-key")),
            cancel_on: None,
            cancel_previous: None,
            flow_control: None,
            batch: None,
        };
        let mut github_trigger = trigger.clone();
        github_trigger.id = "github-trigger".into();
        github_trigger.source = TriggerSource::Event {
            name: "push".into(),
            predicate: None,
        };
        document.workflow.invocation_triggers = vec![trigger.clone(), github_trigger.clone()];
        WorkflowRegistration {
            scope: ProductScope::default(),
            definition_id: WORKFLOW_ID.into(),
            version: Version::init(),
            version_tag: None,
            source_ref: None,
            artifact: DefinitionArtifact::from_workflow_document(
                &document,
                DefinitionProvenance::local(),
            ),
            lifecycle: Default::default(),
            program: WorkflowProgram::Graph { document },
            invocation_triggers: vec![trigger, github_trigger],
            migration_map: None,
        }
    }

    async fn listener(
        runtime: &FlektorRuntime,
        source: Arc<dyn RuntimeEventSource>,
    ) -> RunningHttpIngress {
        HttpIngressAdapter::new(
            HttpIngressConfig::loopback(
                "127.0.0.1:0".parse().expect("loopback address"),
                vec![HttpIngressRoute {
                    path: EVENT_PATH.into(),
                    scope: ProductScope::default(),
                    binding_id: BINDING_ID.into(),
                    principal: Principal::anonymous(),
                    limits: IngressLimits::default(),
                    allowed_remote_ips: Vec::new(),
                    bearer: None,
                }],
            ),
            source,
            runtime
                .host()
                .source_bindings()
                .expect("durable source registry")
                .clone(),
            &UnusedSecrets,
        )
        .expect("HTTP adapter")
        .bind()
        .await
        .expect("bind HTTP loopback listener")
    }

    async fn github_listener(
        runtime: &FlektorRuntime,
        source: Arc<dyn RuntimeEventSource>,
    ) -> RunningHttpIngress {
        let now = Utc::now();
        let adapter = HttpIngressAdapter::new_with_profiles(
            HttpIngressConfig::loopback(
                "127.0.0.1:0".parse().expect("loopback address"),
                vec![HttpIngressRoute {
                    path: GITHUB_EVENT_PATH.into(),
                    scope: ProductScope::default(),
                    binding_id: GITHUB_BINDING_ID.into(),
                    principal: Principal::anonymous(),
                    limits: IngressLimits::default(),
                    allowed_remote_ips: Vec::new(),
                    bearer: None,
                }],
            ),
            vec![HttpIngressProfileRoute {
                path: GITHUB_EVENT_PATH.into(),
                profile: IngressProfile::GitHub(GitHubProfile {
                    secrets: BearerProfile {
                        current: SecretWindow {
                            secret_handle: "github-webhook".into(),
                            not_before: now - ChronoDuration::minutes(1),
                            not_after: now + ChronoDuration::hours(1),
                        },
                        next: None,
                    },
                    source: "urn:flektor:github:test/repository".into(),
                    installation: None,
                    events: BTreeMap::from([(
                        "push".into(),
                        GitHubEvent::required(["/repository/full_name"])
                            .identity(GitHubIdentity::DeliveryGuid),
                    )]),
                }),
            }],
            source,
            runtime
                .host()
                .source_bindings()
                .expect("durable source registry")
                .clone(),
            &GitHubSecrets,
        )
        .expect("GitHub HTTP adapter");
        adapter.bind().await.expect("bind GitHub loopback listener")
    }

    async fn request(address: SocketAddr, id: &str, order: u32) -> TcpStream {
        let body = json!({
            "specversion": "1.0",
            "id": id,
            "source": "urn:flektor:orders",
            "type": "order.created",
            "datacontenttype": "application/json",
            "data": {"order": order}
        })
        .to_string();
        let request = format!(
            "POST {EVENT_PATH} HTTP/1.1\r\nHost: {address}\r\nContent-Type: application/cloudevents+json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let mut client = timeout(IO_DEADLINE, TcpStream::connect(address))
            .await
            .expect("HTTP connect deadline")
            .expect("connect to HTTP listener");
        timeout(IO_DEADLINE, client.write_all(request.as_bytes()))
            .await
            .expect("HTTP write deadline")
            .expect("write CloudEvent request");
        client
    }

    async fn github_request(address: SocketAddr, body: &str, signature: &str) -> TcpStream {
        let request = format!(
            "POST {GITHUB_EVENT_PATH} HTTP/1.1\r\nHost: {address}\r\nContent-Type: application/json\r\nX-Hub-Signature-256: {signature}\r\nX-GitHub-Delivery: {GITHUB_DELIVERY_ID}\r\nX-GitHub-Event: push\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let mut client = timeout(IO_DEADLINE, TcpStream::connect(address))
            .await
            .expect("GitHub HTTP connect deadline")
            .expect("connect to GitHub HTTP listener");
        timeout(IO_DEADLINE, client.write_all(request.as_bytes()))
            .await
            .expect("GitHub HTTP write deadline")
            .expect("write GitHub webhook request");
        client
    }

    async fn response(client: TcpStream) -> (u16, Value) {
        let mut response = Vec::new();
        timeout(
            IO_DEADLINE,
            client.take(16 * 1024).read_to_end(&mut response),
        )
        .await
        .expect("HTTP response deadline")
        .expect("read HTTP response");
        let response = String::from_utf8(response).expect("HTTP response UTF-8");
        let (headers, body) = response
            .split_once("\r\n\r\n")
            .expect("HTTP response framing");
        let status = headers
            .lines()
            .next()
            .expect("HTTP status line")
            .split_whitespace()
            .nth(1)
            .expect("HTTP status")
            .parse()
            .expect("numeric HTTP status");
        (
            status,
            serde_json::from_str(body).expect("JSON receipt or error"),
        )
    }
}

#[tokio::test]
async fn crash_between_receipt_and_response_does_not_duplicate_the_effect() {
    // Arrange
    let Some(database) = PostgresDatabase::start().await else {
        return;
    };
    let mut runtime = RecoveryFixture::runtime(&database).await;
    let source = Arc::new(HeldDurableReply::new(
        runtime
            .host()
            .event_source()
            .expect("runtime source")
            .clone(),
    ));
    let listener = RecoveryFixture::listener(&runtime, source.clone()).await;

    // Act
    let first_client = RecoveryFixture::request(listener.local_addr(), "order-1", 1).await;
    let durable_receipt = source.durable_receipt().await;
    let response_before_barrier = first_client.try_read(&mut [0; 1]);
    let admitted_before_restart = runtime
        .list_executions(Some(WORKFLOW_ID), &[], 10)
        .await
        .expect("read admission before losing the HTTP response");
    let interrupted_drain = listener.shutdown(Duration::ZERO).await;
    drop(first_client);
    drop(listener);
    runtime
        .shutdown(IO_DEADLINE)
        .await
        .expect("stop first runtime");
    drop(runtime);
    drop(source);

    let mut recovered = RecoveryFixture::runtime(&database).await;
    let listener = RecoveryFixture::listener(
        &recovered,
        recovered
            .host()
            .event_source()
            .expect("recovered runtime source")
            .clone(),
    )
    .await;
    let duplicate = RecoveryFixture::response(
        RecoveryFixture::request(listener.local_addr(), "order-1", 1).await,
    )
    .await;
    let admitted_after_retry = recovered
        .list_executions(Some(WORKFLOW_ID), &[], 10)
        .await
        .expect("read admission after redelivery");
    let conflict = RecoveryFixture::response(
        RecoveryFixture::request(listener.local_addr(), "order-1", 99).await,
    )
    .await;
    let admitted_after_conflict = recovered
        .list_executions(Some(WORKFLOW_ID), &[], 10)
        .await
        .expect("read admission after conflict");
    let distinct = RecoveryFixture::response(
        RecoveryFixture::request(listener.local_addr(), "order-2", 2).await,
    )
    .await;
    let admitted_after_distinct = recovered
        .list_executions(Some(WORKFLOW_ID), &[], 10)
        .await
        .expect("read admission for the second event on the same binding and source");
    listener
        .shutdown(IO_DEADLINE)
        .await
        .expect("drain recovered listener");
    recovered
        .shutdown(IO_DEADLINE)
        .await
        .expect("stop recovered runtime");

    // Assert
    assert!(!durable_receipt.duplicate);
    assert_eq!(
        response_before_barrier.unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
    assert_eq!(interrupted_drain, Err(IngressShutdownError::DrainExpired));
    assert_eq!(admitted_before_restart.len(), 1);
    assert_eq!(duplicate.0, 200);
    assert_eq!(
        duplicate.1,
        json!({"contractVersion": 1, "deliveryId": durable_receipt.delivery_id})
    );
    assert_eq!(admitted_after_retry.len(), 1);
    assert_eq!(
        admitted_before_restart[0].execution,
        admitted_after_retry[0].execution
    );
    assert_eq!(conflict.0, 409);
    assert_eq!(conflict.1["code"], "SOURCE_DIGEST_CONFLICT");
    assert_eq!(admitted_after_conflict.len(), 1);
    assert_eq!(
        admitted_before_restart[0].execution,
        admitted_after_conflict[0].execution
    );
    assert_eq!(distinct.0, 202);
    assert_ne!(distinct.1["deliveryId"], duplicate.1["deliveryId"]);
    assert_eq!(admitted_after_distinct.len(), 2);
    assert!(
        admitted_after_distinct
            .iter()
            .any(|view| view.execution == admitted_before_restart[0].execution)
    );
}

#[tokio::test]
async fn github_redelivery_after_durable_receipt_and_restart_triggers_once() {
    // Arrange
    let Some(database) = PostgresDatabase::start().await else {
        return;
    };
    let mut runtime = RecoveryFixture::runtime(&database).await;
    let source = Arc::new(HeldDurableReply::new(
        runtime
            .host()
            .event_source()
            .expect("runtime source")
            .clone(),
    ));
    let listener = RecoveryFixture::github_listener(&runtime, source.clone()).await;

    // Act
    let first_client =
        RecoveryFixture::github_request(listener.local_addr(), GITHUB_BODY, GITHUB_SIGNATURE).await;
    let durable_receipt = source.durable_receipt().await;
    let response_before_barrier = first_client.try_read(&mut [0; 1]);
    let admitted_before_restart = runtime
        .list_executions(Some(WORKFLOW_ID), &[], 10)
        .await
        .expect("read admission before losing the GitHub response");
    let interrupted_drain = listener.shutdown(Duration::ZERO).await;
    drop(first_client);
    drop(listener);
    runtime
        .shutdown(IO_DEADLINE)
        .await
        .expect("stop first Host after GitHub response loss");
    drop(runtime);
    drop(source);

    let mut recovered = RecoveryFixture::runtime(&database).await;
    let listener = RecoveryFixture::github_listener(
        &recovered,
        recovered
            .host()
            .event_source()
            .expect("recovered runtime source")
            .clone(),
    )
    .await;
    let duplicate = RecoveryFixture::response(
        RecoveryFixture::github_request(listener.local_addr(), GITHUB_BODY, GITHUB_SIGNATURE).await,
    )
    .await;
    let admitted_after_retry = recovered
        .list_executions(Some(WORKFLOW_ID), &[], 10)
        .await
        .expect("read admissions after GitHub redelivery");
    let conflict = RecoveryFixture::response(
        RecoveryFixture::github_request(
            listener.local_addr(),
            GITHUB_CHANGED_BODY,
            GITHUB_CHANGED_SIGNATURE,
        )
        .await,
    )
    .await;
    let admitted_after_conflict = recovered
        .list_executions(Some(WORKFLOW_ID), &[], 10)
        .await
        .expect("read admissions after GitHub delivery conflict");
    listener
        .shutdown(IO_DEADLINE)
        .await
        .expect("drain recovered GitHub listener");
    recovered
        .shutdown(IO_DEADLINE)
        .await
        .expect("stop recovered Host");

    // Assert
    assert!(!durable_receipt.duplicate);
    assert_eq!(
        response_before_barrier.unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
    assert_eq!(interrupted_drain, Err(IngressShutdownError::DrainExpired));
    assert_eq!(admitted_before_restart.len(), 1);
    assert_eq!(duplicate.0, 200);
    assert_eq!(
        duplicate.1,
        json!({"contractVersion": 1, "deliveryId": durable_receipt.delivery_id})
    );
    assert_eq!(admitted_after_retry.len(), 1);
    assert_eq!(
        admitted_before_restart[0].execution,
        admitted_after_retry[0].execution
    );
    assert_eq!(conflict.0, 409);
    assert_eq!(conflict.1["code"], "SOURCE_DIGEST_CONFLICT");
    assert_eq!(admitted_after_conflict.len(), 1);
    assert_eq!(
        admitted_before_restart[0].execution,
        admitted_after_conflict[0].execution
    );
}

#[tokio::test]
async fn github_retry_after_persisted_receipt_uses_retryable_5xx() {
    // Arrange
    let Some(database) = PostgresDatabase::start().await else {
        return;
    };
    let mut runtime = RecoveryFixture::runtime(&database).await;
    let source = Arc::new(FailedDurableReply {
        inner: runtime
            .host()
            .event_source()
            .expect("runtime source")
            .clone(),
        fail_first: AtomicBool::new(true),
    });
    let listener = RecoveryFixture::github_listener(&runtime, source).await;

    // Act
    let failed = RecoveryFixture::response(
        RecoveryFixture::github_request(listener.local_addr(), GITHUB_BODY, GITHUB_SIGNATURE).await,
    )
    .await;
    let retried = RecoveryFixture::response(
        RecoveryFixture::github_request(listener.local_addr(), GITHUB_BODY, GITHUB_SIGNATURE).await,
    )
    .await;
    let admitted = runtime
        .list_executions(Some(WORKFLOW_ID), &[], 10)
        .await
        .expect("read admissions after the retried GitHub delivery");
    listener
        .shutdown(IO_DEADLINE)
        .await
        .expect("drain GitHub listener after 5xx retry");
    runtime
        .shutdown(IO_DEADLINE)
        .await
        .expect("stop Host after 5xx retry");

    // Assert
    assert_eq!(failed.0, 503);
    assert_eq!(failed.1["code"], "SOURCE_UNAVAILABLE");
    assert_eq!(failed.1["retryable"], true);
    assert_eq!(retried.0, 200);
    assert_eq!(admitted.len(), 1);
}
