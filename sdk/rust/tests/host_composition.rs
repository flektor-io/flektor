//! Public consumer coverage for managed Host composition.
#![cfg(feature = "runtime")]

#[cfg(feature = "protocol")]
use flektor_sdk::client::ControlAction;
#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
use flektor_sdk::client::{ApplyBatchRequest, BatchState, GetBatchRequest, PreviewBatchRequest};
use std::collections::BTreeMap;
use std::error::Error;
#[cfg(all(
    feature = "plugin-host",
    feature = "plugin-manager",
    not(target_arch = "wasm32")
))]
use std::fs;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
use std::{env, path::Path, process::Command};
#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
use tokio::sync::Notify;
use tokio::time::timeout as TimeTimeout;
#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
use tokio::{task::yield_now, time::sleep};

use async_trait::async_trait;
use flektor_contracts::domain::error::ErrorCode;
use flektor_contracts::ports::{SecretRef, VisibilityFilter, VisibilityOrder, VisibilityQuery};
#[cfg(all(
    feature = "postgres",
    feature = "protocol",
    not(target_arch = "wasm32")
))]
use flektor_host::protocol_impl::WorkerActivationBroker;
use flektor_runtime::internal::PromiseLimitsConfig;
use flektor_sdk::adapters::ResourceLifecycle;
#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
use flektor_sdk::client::{
    ExecutionRef, ExecutionResult, ExecutionSnapshot, ScheduleBackfill, ScheduleDefinition,
    ScheduleOccurrenceOutcome, ScheduleOverlap, ScheduleSpec, StartOptions,
};
#[cfg(all(feature = "postgres", feature = "code", not(target_arch = "wasm32")))]
use flektor_sdk::client::{MessageOptions, PromiseStatus, QueryOptions};
#[cfg(all(feature = "postgres", feature = "code", not(target_arch = "wasm32")))]
use flektor_sdk::code::host::{
    CodeEntrypointFuture, CodeWorkerRegistry, CodeWorkflowDefinition, workflow_extension,
};
#[cfg(all(feature = "postgres", feature = "code", not(target_arch = "wasm32")))]
use flektor_sdk::code::runtime::{CodeContext, CodeError, CodeFuture, ValueOrFailure};
#[cfg(all(feature = "postgres", feature = "audit", not(target_arch = "wasm32")))]
use flektor_sdk::host::HostBusinessAuditOptions;
use flektor_sdk::host::native::configured_durability_adapters;
use flektor_sdk::host::ports::CoreError;
use flektor_sdk::host::{
    AdapterBundle, CapabilityBinding, FlektorBuilder, HostComposition, HostCompositionError,
    HostDurabilityOptions, HostExecutionOptions, HostWorkerOptions, WorkflowExtension,
};
#[cfg(feature = "postgres")]
use flektor_sdk::host::{
    HostAdapterSections, HostStorage, HostStorageBase, HostStorageModule, HostVisibilityOptions,
};
#[cfg(all(
    feature = "plugin-host",
    feature = "plugin-manager",
    not(target_arch = "wasm32")
))]
use flektor_sdk::plugins::ComponentBootstrapOptions;
use flektor_sdk::plugins::api::{
    CAPABILITY_PROVIDER_FAILED, CapabilityInvoker, ConnectorPackage, ConnectorPackagePin,
    ConnectorProfile, EffectClass, EffectDeclaration, HTTP_REQUEST_CAPABILITY, Invocation,
    OperatorDescriptor, OperatorError, OperatorHandler, OperatorOutput, OperatorRegistration,
    StaticConnectorPackage,
};
#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
use flektor_sdk::plugins::api::{ConnectorErrorKind, SecretHandleResolver};
#[cfg(all(
    feature = "postgres",
    feature = "protocol",
    not(target_arch = "wasm32")
))]
use flektor_sdk::runtime::RuntimeBuilder;
use flektor_sdk::{
    Flektor, FlektorError, HostOptions, ListenerOptions, PluginOptions, Scope, StorageOptions,
};
use serde_json::{Value, json};
#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
use testcontainers_modules::testcontainers::core::{IntoContainerPort, WaitFor};
#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
use testcontainers_modules::testcontainers::{
    ContainerAsync, ContainerRequest, CopyTargetOptions, GenericImage, ImageExt,
    runners::AsyncRunner,
};

const OPERATOR_KIND: &str = "ACME.ORDERS:TOTAL";

struct OrderTotal;

#[async_trait]
impl OperatorHandler for OrderTotal {
    async fn invoke(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        let amount = invocation
            .input
            .get("amount")
            .and_then(Value::as_i64)
            .filter(|amount| *amount > 0)
            .ok_or_else(|| OperatorError::new("ORDER_AMOUNT_INVALID", "amount must be positive"))?;
        Ok(OperatorOutput {
            output: json!({"total": amount * 2}),
            ..OperatorOutput::default()
        })
    }
}

struct OrderPackage;

impl OrderPackage {
    fn create() -> StaticConnectorPackage {
        Self::with_handler(Arc::new(OrderTotal))
    }

    fn with_handler(handler: Arc<dyn OperatorHandler>) -> StaticConnectorPackage {
        let descriptor = OperatorDescriptor {
            kind: OPERATOR_KIND.into(),
            schema_version: 1,
            label: "Order total".into(),
            description: "Calculates an order total".into(),
            category: "business".into(),
            icon: "box".into(),
            config_schema: json!({"type": "object"})
                .as_object()
                .cloned()
                .unwrap_or_default(),
            output_schema: json!({"type": "object"})
                .as_object()
                .cloned()
                .unwrap_or_default(),
            graph_rules: json!({"type": "object"})
                .as_object()
                .cloned()
                .unwrap_or_default(),
            effect: Some(EffectDeclaration::fixed(EffectClass::Idempotent)),
            ..OperatorDescriptor::default()
        };
        StaticConnectorPackage::from_registrations(
            "acme.orders",
            "acme.orders",
            "1.0.0",
            vec![OperatorRegistration::new(descriptor, handler)],
        )
    }
}

struct CloseProbe(Arc<AtomicUsize>);

#[async_trait]
impl ResourceLifecycle for CloseProbe {
    fn quiesce(&self) {}

    async fn shutdown(&self, _deadline: Duration) -> Result<(), CoreError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

struct NoopCapability;

#[async_trait]
impl CapabilityInvoker for NoopCapability {
    async fn invoke(&self, _capability: &str, input: Value) -> Result<Value, OperatorError> {
        Ok(input)
    }
}

#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
#[expect(
    clippy::expect_used,
    reason = "A registration failure must fail this focused Host recovery test with context."
)]
async fn register_recoverable_wait_workflow(
    host: &Flektor,
    workflow_id: &str,
    event_name: &str,
    correlation_key: &str,
) -> String {
    let registration = host
        .register(json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": workflow_id, "entry": ["wait"]},
            "nodes": [
                {
                    "id": "wait",
                    "operation": "core.wait_event",
                    "input": {
                        "eventName": event_name,
                        "correlationKey": correlation_key,
                        "timeoutMs": 60_000
                    }
                },
                {
                    "id": "finish",
                    "operation": "core.end",
                    "input": {"answer": 42}
                }
            ],
            "edges": [{"from": "wait", "to": "finish"}],
            "eventCatalog": {
                "revision": "1",
                "events": {
                    (event_name): {
                        "name": event_name,
                        "schema": {"type": "object"}
                    }
                }
            }
        }))
        .await
        .expect("register recoverable wait workflow");
    registration.workflow_id
}

#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
#[expect(
    clippy::expect_used,
    reason = "A redelivery or timeout failure must fail this focused Host recovery test with context."
)]
async fn wait_for_recovered_success(
    host: &Flektor,
    workflow_id: String,
    execution: &ExecutionRef,
    request_id: String,
    idempotency_key: String,
) -> ExecutionResult {
    let mut options = StartOptions::default();
    options.request_id = Some(request_id);
    options.idempotency_key = Some(idempotency_key);
    options.execution_id = Some(execution.execution_id.clone());
    options.run_id = Some(execution.run_id.clone());
    let recovered = host
        .start_with_options(workflow_id, json!({}), options)
        .await
        .expect("redeliver the interrupted execution after Host restart");
    TimeTimeout(Duration::from_secs(10), recovered.result())
        .await
        .expect("recovered execution should reach a terminal state")
        .expect("read recovered terminal result")
}

#[tokio::test]
async fn create_rejects_unselected_http_and_runs_a_basic_graph_without_http_feature() {
    // Arrange
    let host = Flektor::create(Scope::new("test-org", "test-project", "test"))
        .await
        .expect("stateless Host starts");
    let worker = &host;

    // Act
    let http_registration = worker
        .register(json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "unselected-http", "entry": ["request"]},
            "nodes": [{"id": "request", "operation": "FLEKTOR.HTTP:REQUEST", "input": {}}]
        }))
        .await;
    assert!(
        http_registration.is_err(),
        "unselected HTTP must be rejected during registration"
    );
    let registration = worker
        .register(json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "stateless-basic", "entry": ["finish"]},
            "nodes": [{"id": "finish", "operation": "core.end", "input": {"answer": 42}}]
        }))
        .await
        .expect("register core graph without a business connector");
    let result = worker
        .start(registration.workflow_id, json!({}))
        .await
        .expect("start core graph")
        .result()
        .await
        .expect("basic graph completes");
    host.close().await.expect("close Host");

    // Assert
    assert_eq!(result.status.as_str(), "succeeded");
    assert_eq!(result.output, Some(json!({"answer": 42})));
}

#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
struct PostgresHostSecretResolver(String);

#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
impl SecretHandleResolver for PostgresHostSecretResolver {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        match handle {
            "postgres/test-host-dsn" => Ok(self.0.as_bytes().to_vec()),
            "promises/test-escrow-key" => Ok("5a".repeat(32).into_bytes()),
            "visibility/test-cursor-key" => Ok("7b".repeat(32).into_bytes()),
            _ => Err(OperatorError::new(
                "secret.not_found",
                "secret is unavailable",
            )),
        }
    }
}

#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
fn postgres_tls_image() -> ContainerRequest<GenericImage> {
    GenericImage::new("postgres", "17-alpine")
        .with_wait_for(WaitFor::message_on_stderr(
            "database system is ready to accept connections",
        ))
        .with_entrypoint("/bin/sh")
        .with_exposed_port(5432.tcp())
        .with_env_var("POSTGRES_USER", "postgres")
        .with_env_var("POSTGRES_PASSWORD", "postgres")
        .with_env_var("POSTGRES_DB", "postgres")
        .with_cmd([
            "-ec",
            r#"
                mkdir -p /var/lib/postgresql/data
                chown postgres:postgres /var/lib/postgresql/data
                chmod 700 /var/lib/postgresql/data
                chown postgres:postgres /tmp/flektor-server-cert.pem /tmp/flektor-server-key.pem
                chmod 600 /tmp/flektor-server-key.pem
                printf '%s' "$POSTGRES_PASSWORD" > /tmp/flektor-pg-password
                chown postgres:postgres /tmp/flektor-pg-password
                gosu postgres initdb -D /var/lib/postgresql/data --username=postgres --pwfile=/tmp/flektor-pg-password --auth-host=scram-sha-256
                rm /tmp/flektor-pg-password
                printf '\nhostssl all all all scram-sha-256\n' >> /var/lib/postgresql/data/pg_hba.conf
                exec gosu postgres postgres -D /var/lib/postgresql/data -c listen_addresses='*' -c ssl=on -c ssl_cert_file=/tmp/flektor-server-cert.pem -c ssl_key_file=/tmp/flektor-server-key.pem
            "#,
        ])
        .with_copy_to(
            CopyTargetOptions::new("/tmp/flektor-server-cert.pem").with_mode(0o644),
            include_bytes!("../../../connectors/sql/provider/tests/fixtures/postgres-tls/server-cert.pem")
                .to_vec(),
        )
        .with_copy_to(
            CopyTargetOptions::new("/tmp/flektor-server-key.pem").with_mode(0o600),
            include_bytes!("../../../connectors/sql/provider/tests/fixtures/postgres-tls/server-key.pem")
                .to_vec(),
        )
}

type TestResult<T> = Result<T, Box<dyn Error>>;

/// The running container and the resolver of its connection string.
#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
type PostgresFixture = (ContainerAsync<GenericImage>, Arc<dyn SecretHandleResolver>);

#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
async fn start_postgres() -> TestResult<Option<PostgresFixture>> {
    if env::var("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP PostgreSQL HostOptions: set FLEKTOR_TEST_SERVICES=1 to run services");
        return Ok(None);
    }
    if !Command::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success())
    {
        eprintln!("SKIP PostgreSQL HostOptions: Docker is unavailable");
        return Ok(None);
    }
    let container = postgres_tls_image().start().await?;
    let port = container.get_host_port_ipv4(5432).await?;
    let certificate = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../connectors/sql/provider/tests/fixtures/postgres-tls/ca-cert.pem");
    let resolver: Arc<dyn SecretHandleResolver> = Arc::new(PostgresHostSecretResolver(format!(
        "postgres://postgres:postgres@127.0.0.1:{port}/postgres?sslmode=verify-full&sslrootcert={}",
        certificate.display()
    )));
    Ok(Some((container, resolver)))
}

#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
#[tokio::test]
async fn configured_postgres_host_migrates_and_recovers_interrupted_work() {
    // Arrange
    let Some((_container, resolver)) = start_postgres().await.expect("start PostgreSQL") else {
        return;
    };
    let durability = HostDurabilityOptions::Postgres {
        connection: SecretRef::new("postgres/test-host-dsn"),
        schema: Some("flektor_host_test".into()),
        base: None,
        modules: vec![HostStorageModule::Visibility],
        promise_escrow_key: None,
    };
    let options = HostOptions::builder()
        .storage(StorageOptions::default().with_durability(
            durability.clone(),
            HostWorkerOptions::default(),
            HostExecutionOptions::default(),
        ))
        .build()
        .expect("valid Host durability options");

    // Act
    let pending = HostStorage::status(&durability, Some(resolver.as_ref()))
        .await
        .expect("read pending PostgreSQL schema");
    let unready = Flektor::builder(Scope::new("test-org", "test-project", "test"))
        .options(options.clone())
        .secret_handle_resolver(resolver.clone())
        .build()
        .await;
    let still_pending = HostStorage::status(&durability, Some(resolver.as_ref()))
        .await
        .expect("confirm Host startup did not migrate");
    let migration = HostStorage::migrate(&durability, Some(resolver.as_ref()))
        .await
        .expect("apply PostgreSQL migrations explicitly");
    let installed = HostStorage::status(&durability, Some(resolver.as_ref()))
        .await
        .expect("read installed PostgreSQL schema");
    let host = Flektor::builder(Scope::new("test-org", "test-project", "test"))
        .options(options.clone())
        .secret_handle_resolver(resolver.clone())
        .build()
        .await
        .expect("build PostgreSQL Host from HostOptions");
    let registration = host
        .register(json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "postgres-host-options", "entry": ["finish"]},
            "nodes": [{"id": "finish", "operation": "core.end", "input": {"answer": 42}}]
        }))
        .await
        .expect("register PostgreSQL durable workflow");
    let result = host
        .run(registration.workflow_id, json!({}))
        .await
        .expect("complete PostgreSQL durable workflow");
    let delayed = host
        .register(json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "postgres-host-options-delay", "entry": ["pause"]},
            "nodes": [
                {"id": "pause", "operation": "core.delay", "input": {"durationMs": 100}},
                {"id": "finish", "operation": "core.end", "input": {"answer": 42}}
            ],
            "edges": [{"from": "pause", "to": "finish"}]
        }))
        .await
        .expect("register PostgreSQL delay workflow");
    let delayed = TimeTimeout(
        Duration::from_secs(20),
        host.run(delayed.workflow_id, json!({})),
    )
    .await
    .expect("the durable Host resumes the delay")
    .expect("complete PostgreSQL delay workflow");
    let workflow_id = register_recoverable_wait_workflow(
        &host,
        "postgres-host-options-recovery",
        "postgres.host.recovery",
        "postgres-host-options-recovery-key",
    )
    .await;
    let interrupted = host
        .start(workflow_id.clone(), json!({}))
        .await
        .expect("start PostgreSQL workflow that waits for a durable event");
    let interrupted_execution = interrupted
        .snapshot_typed()
        .await
        .expect("read started PostgreSQL execution")
        .execution;
    let request_id = interrupted.request_id().to_owned();
    let idempotency_key = interrupted.idempotency_key().to_owned();
    let before_restart = host
        .executions()
        .get(interrupted_execution.clone())
        .await
        .expect("read pending PostgreSQL execution");
    assert!(!matches!(
        before_restart.status.as_str(),
        "succeeded" | "completed" | "failed"
    ));
    host.close().await.expect("close PostgreSQL Host");
    drop(interrupted);
    let execution = ExecutionRef::new(result.execution_id.clone(), result.run_id.clone());
    let reopened = Flektor::builder(Scope::new("test-org", "test-project", "test"))
        .options(options)
        .secret_handle_resolver(resolver)
        .build()
        .await
        .expect("reopen PostgreSQL Host");
    let recovered = reopened
        .executions()
        .get(execution)
        .await
        .expect("read execution after Host reopen");
    reopened
        .events()
        .publish(json!({
            "eventId": "postgres-host-recovery-event",
            "eventName": "postgres.host.recovery",
            "correlationKey": "postgres-host-options-recovery-key",
            "payloadJson": {"released": true}
        }))
        .await
        .expect("publish event after PostgreSQL Host restart");
    let continued = wait_for_recovered_success(
        &reopened,
        workflow_id,
        &interrupted_execution,
        request_id,
        idempotency_key,
    )
    .await;
    reopened
        .close()
        .await
        .expect("close reopened PostgreSQL Host");

    // Assert
    assert!(unready.is_err(), "startup must reject an unmigrated schema");
    assert!(pending.installed.is_empty());
    assert_eq!(still_pending, pending);
    assert_eq!(migration.applied, pending.pending);
    assert!(
        migration
            .applied
            .iter()
            .any(|applied| applied.module == HostStorageModule::Visibility)
    );
    assert_eq!(installed.installed, migration.current);
    assert!(installed.pending.is_empty());
    assert!(installed.checksums_valid);
    assert_eq!(result.status.as_str(), "succeeded");
    assert_eq!(delayed.status.as_str(), "succeeded");
    assert_eq!(recovered.status.as_str(), "succeeded");
    assert_eq!(recovered.output, Some(json!({"answer": 42})));
    assert_eq!(continued.status.as_str(), "succeeded");
    assert_eq!(continued.output, Some(json!({"answer": 42})));
}

/// Fails its first call.
#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
struct FailsOnce {
    calls: Arc<AtomicUsize>,
    retried: Arc<Notify>,
}

#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
#[async_trait]
impl OperatorHandler for FailsOnce {
    async fn invoke(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            return Err(OperatorError {
                kind: ConnectorErrorKind::Transient,
                ..OperatorError::new("ORDER_SERVICE_BUSY", "try again")
            });
        }
        self.retried.notify_one();
        OrderTotal.invoke(invocation).await
    }
}

#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
async fn wait_for_end(host: &Flektor, execution: &ExecutionRef) -> TestResult<ExecutionSnapshot> {
    TimeTimeout(Duration::from_secs(30), async {
        loop {
            let current = host.executions().get(execution.clone()).await?;
            if matches!(current.status.as_str(), "succeeded" | "failed") {
                return Ok(current);
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await?
}

#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
fn test_visibility() -> Result<HostVisibilityOptions, serde_json::Error> {
    serde_json::from_value(json!({
        "cursorKey": {"type": "secret_ref", "ref": "visibility/test-cursor-key"},
        "scopes": [{"organization": "test-org", "namespace": "test-project", "environment": "test"}]
    }))
}

#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
#[tokio::test]
async fn a_postgres_host_with_the_visibility_module_searches_a_completed_execution() {
    // Arrange
    let Some((_container, resolver)) = start_postgres().await.expect("start PostgreSQL") else {
        return;
    };
    let durability = HostDurabilityOptions::Postgres {
        connection: SecretRef::new("postgres/test-host-dsn"),
        schema: Some("flektor_host_search".into()),
        base: None,
        modules: vec![HostStorageModule::Visibility],
        promise_escrow_key: None,
    };
    let mut sections = HostAdapterSections::default();
    sections.visibility = Some(test_visibility().expect("visibility options"));
    let options = HostOptions::builder()
        .storage(
            StorageOptions::default()
                .with_durability(
                    durability.clone(),
                    HostWorkerOptions::default(),
                    HostExecutionOptions::default(),
                )
                .with_adapter_sections(sections),
        )
        .build()
        .expect("valid Host durability options");
    HostStorage::migrate(&durability, Some(resolver.as_ref()))
        .await
        .expect("apply PostgreSQL migrations explicitly");
    let host = Flektor::builder(Scope::new("test-org", "test-project", "test"))
        .options(options)
        .secret_handle_resolver(resolver)
        .build()
        .await
        .expect("build PostgreSQL Host with search");
    let registration = host
        .register(json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "postgres-search", "entry": ["finish"]},
            "nodes": [{"id": "finish", "operation": "core.end", "input": {}}],
            "edges": []
        }))
        .await
        .expect("register a workflow");
    host.run(registration.workflow_id, json!({}))
        .await
        .expect("run the workflow");

    // Act
    let filter = VisibilityFilter {
        workflow_ids: vec!["postgres-search".to_owned()],
        ..VisibilityFilter::default()
    };
    let mut matches = 0;
    // The Host limits the queries per minute, so the test polls slowly and only a few times.
    for _ in 0..40 {
        let page = host
            .executions()
            .search(VisibilityQuery {
                filter: filter.clone(),
                page_size: 10,
                order: VisibilityOrder::default(),
                cursor: None,
            })
            .await
            .expect("search executions");
        matches = page.executions.len();
        if matches == 1 {
            break;
        }
        sleep(Duration::from_millis(500)).await;
    }

    // Assert
    let count = host
        .executions()
        .count(filter)
        .await
        .expect("count executions");
    assert_eq!(matches, 1);
    assert_eq!(count.count, 1);
}

#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
#[tokio::test]
async fn a_postgres_host_with_the_batch_module_restarts_a_previewed_execution() {
    // Arrange
    let Some((_container, resolver)) = start_postgres().await.expect("start PostgreSQL") else {
        return;
    };
    let module = ModuleHost::migrate(
        vec![HostStorageModule::Batch, HostStorageModule::Visibility],
        resolver,
    )
    .await
    .expect("install the batch module");
    let host = module
        .build(HostComposition::stateless())
        .await
        .expect("build PostgreSQL Host with batch");
    let failing = host
        .register(json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "postgres-batch", "entry": ["check"]},
            "nodes": [{"id": "check", "operation": "core.assert", "input": {
                "condition": false, "message": "rejected"
            }}],
            "edges": []
        }))
        .await
        .expect("register a failing workflow");
    let other = host
        .register(json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "postgres-batch-other", "entry": ["check"]},
            "nodes": [{"id": "check", "operation": "core.assert", "input": {
                "condition": false, "message": "rejected"
            }}],
            "edges": []
        }))
        .await
        .expect("register a second failing workflow");
    // The second failed workflow shows that the selector filters by workflow.
    host.run(failing.workflow_id, json!({}))
        .await
        .expect("run the failing workflow");
    host.run(other.workflow_id, json!({}))
        .await
        .expect("run the second failing workflow");
    let preview_request: PreviewBatchRequest = serde_json::from_value(json!({
        "selector": {"workflowId": "postgres-batch", "statuses": ["failed"]},
        "action": {"type": "restart_as_new"}
    }))
    .expect("preview request");

    // The search index is updated in the background. Both failures must be in it, so that the
    // preview shows the effect of the workflow filter.
    let failures = VisibilityFilter {
        statuses: vec!["failed".to_owned()],
        ..VisibilityFilter::default()
    };
    let mut indexed = 0;
    for _ in 0..40 {
        indexed = host
            .executions()
            .count(failures.clone())
            .await
            .expect("count the failed executions")
            .count;
        if indexed == 2 {
            break;
        }
        sleep(Duration::from_millis(500)).await;
    }
    assert_eq!(indexed, 2);

    // Act
    let preview = host
        .executions()
        .batch()
        .preview(preview_request)
        .await
        .expect("preview a batch");
    let apply_request: ApplyBatchRequest = serde_json::from_value(json!({
        "previewId": preview.preview_id,
        "previewDigest": preview.preview_digest
    }))
    .expect("apply request");
    let applied = host
        .executions()
        .batch()
        .apply(apply_request)
        .await
        .expect("apply the batch");
    let get_request: GetBatchRequest =
        serde_json::from_value(json!({"commandId": applied.command_id})).expect("get request");
    let mut batch = applied.batch;
    for _ in 0..100 {
        batch = host
            .executions()
            .batch()
            .get(get_request.clone())
            .await
            .expect("read the batch")
            .batch;
        if batch.state != BatchState::Running {
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    host.close().await.expect("close PostgreSQL Host");

    // Assert
    // The workflow filter leaves out the other failed execution.
    assert_eq!(preview.total, 1);
    assert_eq!(batch.state, BatchState::Completed);
    assert_eq!(batch.restarted, 1);
    assert_eq!(
        batch.selector.workflow_id.as_deref(),
        Some("postgres-batch")
    );
}

#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
#[tokio::test]
async fn a_postgres_host_with_the_locks_module_acquires_a_fenced_lock() {
    // Arrange
    let Some((_container, resolver)) = start_postgres().await.expect("start PostgreSQL") else {
        return;
    };
    let durability = HostDurabilityOptions::Postgres {
        connection: SecretRef::new("postgres/test-host-dsn"),
        schema: Some("flektor_host_locks".into()),
        base: None,
        modules: vec![HostStorageModule::Locks],
        promise_escrow_key: None,
    };
    let options = HostOptions::builder()
        .storage(StorageOptions::default().with_durability(
            durability.clone(),
            HostWorkerOptions::default(),
            HostExecutionOptions::default(),
        ))
        .build()
        .expect("valid Host durability options");
    HostStorage::migrate(&durability, Some(resolver.as_ref()))
        .await
        .expect("apply PostgreSQL migrations explicitly");
    let host = Flektor::builder(Scope::new("test-org", "test-project", "test"))
        .options(options)
        .secret_handle_resolver(resolver)
        .build()
        .await
        .expect("build PostgreSQL Host with locks");
    let registration = host
        .register(json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "postgres-locks", "entry": ["acquire"]},
            "nodes": [
                {"id": "acquire", "operation": "core.lock", "input": {"key": "report"}},
                {"id": "finish", "operation": "core.end", "input": {
                    "acquired": "@node.acquire.output.acquired"
                }}
            ],
            "edges": [{"from": "acquire", "to": "finish"}]
        }))
        .await
        .expect("register a workflow that uses a lock");

    // Act
    let result = host.run(registration.workflow_id, json!({})).await;

    // Assert
    assert_eq!(
        result.expect("run with a lock").output,
        Some(json!({"acquired": true}))
    );
}

#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
#[tokio::test]
async fn a_postgres_host_with_the_human_tasks_module_resumes_a_workflow_at_the_task_deadline() {
    // Arrange
    let Some((_container, resolver)) = start_postgres().await.expect("start PostgreSQL") else {
        return;
    };
    let durability = HostDurabilityOptions::Postgres {
        connection: SecretRef::new("postgres/test-host-dsn"),
        schema: Some("flektor_host_tasks".into()),
        base: None,
        modules: vec![HostStorageModule::HumanTasks],
        promise_escrow_key: None,
    };
    let options = HostOptions::builder()
        .storage(StorageOptions::default().with_durability(
            durability.clone(),
            HostWorkerOptions::default(),
            HostExecutionOptions::default(),
        ))
        .build()
        .expect("valid Host durability options");
    HostStorage::migrate(&durability, Some(resolver.as_ref()))
        .await
        .expect("apply PostgreSQL migrations explicitly");
    let host = Flektor::builder(Scope::new("test-org", "test-project", "test"))
        .options(options)
        .secret_handle_resolver(resolver)
        .build()
        .await
        .expect("build PostgreSQL Host with human tasks");
    let registration = host
        .register(json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "postgres-human-tasks", "entry": ["approve"]},
            "nodes": [
                {"id": "approve", "operation": "core.human_task", "input": {
                    "taskId": "approval", "title": "Approve the report", "timeoutMs": 500
                }},
                {"id": "approved", "operation": "core.end", "input": {"approved": true}},
                {"id": "expired", "operation": "core.end", "input": {
                    "state": "@node.approve.output.state",
                    "timedOut": "@node.approve.output.timedOut"
                }}
            ],
            "edges": [
                {"from": "approve", "to": "approved"},
                {"from": "approve", "to": "expired", "on": "timed_out"}
            ]
        }))
        .await
        .expect("register a workflow that awaits a task");

    // Act
    let result = host.run(registration.workflow_id, json!({})).await;

    // Assert
    let result = result.expect("run past the task deadline");
    assert_eq!(
        result.output,
        Some(json!({"state": "expired", "timedOut": true}))
    );
    let tasks = host
        .executions()
        .human_tasks(ExecutionRef::new(result.execution_id, result.run_id))
        .await
        .expect("list the human tasks of the execution");
    let listed: Vec<_> = tasks
        .iter()
        .map(|task| (task.task_id.as_str(), task.state.as_str()))
        .collect();
    assert_eq!(listed, [("approval", "expired")]);
}

/// Uses state, a retry, and a delay, so it needs every module of the minimal base.
#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
#[tokio::test]
async fn a_minimal_postgres_host_resumes_state_retries_and_delays_after_a_restart() {
    // Arrange
    let Some((_container, resolver)) = start_postgres().await.expect("start PostgreSQL") else {
        return;
    };
    let durability = HostDurabilityOptions::Postgres {
        connection: SecretRef::new("postgres/test-host-dsn"),
        schema: Some("flektor_minimal".into()),
        base: Some(HostStorageBase::Minimal),
        modules: Vec::new(),
        promise_escrow_key: None,
    };
    let options = HostOptions::builder()
        .storage(StorageOptions::default().with_durability(
            durability.clone(),
            HostWorkerOptions::default(),
            HostExecutionOptions::default(),
        ))
        .build()
        .expect("valid Host durability options");
    let calls = Arc::new(AtomicUsize::new(0));
    let retried = Arc::new(Notify::new());
    let build = || {
        let package = OrderPackage::with_handler(Arc::new(FailsOnce {
            calls: Arc::clone(&calls),
            retried: Arc::clone(&retried),
        }));
        Flektor::builder(Scope::new("local", "test-project", "test"))
            .options(options.clone())
            .secret_handle_resolver(resolver.clone())
            .composition(HostComposition::stateless().install_connector(package))
            .build()
    };
    let migration = HostStorage::migrate(&durability, Some(resolver.as_ref()))
        .await
        .expect("install the minimal base");
    let workflow = json!({
        "apiVersion": "1.0.0",
        "workflow": {"id": "minimal-order", "entry": ["save"]},
        "nodes": [
            {"id": "save", "operation": "core.state",
             "input": {"scope": "execution", "op": "set", "key": "amount", "value": 7}},
            {"id": "total", "operation": OPERATOR_KIND, "input": {"amount": 7},
             "retries": {"maxAttempts": 3, "backoffMs": 1, "maxBackoffMs": 1, "onMaxAttempts": "fail"}},
            {"id": "pause", "operation": "core.delay", "input": {"durationMs": 3_000}},
            {"id": "read", "operation": "core.state",
             "input": {"scope": "execution", "op": "get", "key": "amount"}},
            {"id": "finish", "operation": "core.end",
             "input": {"amount": "@node.read.output.value", "total": "@node.total.output.total"}}
        ],
        "edges": [
            {"from": "save", "to": "total"},
            {"from": "total", "to": "pause"},
            {"from": "pause", "to": "read"},
            {"from": "read", "to": "finish"}
        ]
    });
    let host = build().await.expect("build minimal Host");
    let workflow_id = host
        .register(workflow.clone())
        .await
        .expect("register workflow")
        .workflow_id;
    let started = host
        .start(workflow_id, json!({}))
        .await
        .expect("start workflow");
    let execution = started
        .snapshot_typed()
        .await
        .expect("read started execution")
        .execution;
    TimeTimeout(Duration::from_secs(10), retried.notified())
        .await
        .expect("the retry runs");
    drop(started);
    host.close().await.expect("close minimal Host");

    // Act
    let reopened = build().await.expect("reopen minimal Host");
    reopened
        .register(workflow)
        .await
        .expect("register the workflow in the new process");
    let result = wait_for_end(&reopened, &execution)
        .await
        .expect("the delay resumes");
    reopened.close().await.expect("close reopened Host");

    // Assert
    let installed = migration
        .current
        .iter()
        .map(|installed| installed.module)
        .collect::<Vec<_>>();
    assert_eq!(
        installed,
        [
            HostStorageModule::Core,
            HostStorageModule::State,
            HostStorageModule::Timers
        ]
    );
    assert_eq!(result.status.as_str(), "succeeded");
    assert_eq!(result.output, Some(json!({"amount": 7, "total": 14})));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

/// The activations of remote workers live in the `cluster` module.
#[cfg(all(
    feature = "postgres",
    feature = "protocol",
    not(target_arch = "wasm32")
))]
#[tokio::test]
async fn a_minimal_postgres_host_refuses_remote_workers_while_it_is_built() {
    // Arrange
    let Some((_container, resolver)) = start_postgres().await.expect("start PostgreSQL") else {
        return;
    };
    let durability = HostDurabilityOptions::Postgres {
        connection: SecretRef::new("postgres/test-host-dsn"),
        schema: None,
        base: Some(HostStorageBase::Minimal),
        modules: Vec::new(),
        promise_escrow_key: None,
    };
    HostStorage::migrate(&durability, Some(resolver.as_ref()))
        .await
        .expect("install the minimal base");
    let limits = PromiseLimitsConfig::default();
    let adapters = configured_durability_adapters(&durability, &limits, Some(resolver.as_ref()))
        .await
        .expect("compose minimal adapters")
        .expect("durable adapters");

    // Act
    let result = RuntimeBuilder::new()
        .with_in_process_adapters(adapters)
        .worker_activation_port(Arc::new(WorkerActivationBroker::new()))
        .build()
        .await;

    // Assert
    assert!(matches!(
        result.err(),
        Some(CoreError::CapabilityUnavailable { capability }) if capability.contains("cluster")
    ));
}

#[cfg(not(feature = "postgres"))]
#[tokio::test]
async fn postgres_host_options_return_capability_unavailable_without_feature() {
    // Arrange
    let durability = HostDurabilityOptions::Postgres {
        connection: SecretRef::new("env:PG_DSN"),
        schema: None,
        base: None,
        modules: Vec::new(),
        promise_escrow_key: None,
    };

    // Act
    let result =
        configured_durability_adapters(&durability, &PromiseLimitsConfig::default(), None).await;

    // Assert
    assert!(matches!(
        result,
        Err(CoreError::CapabilityUnavailable { .. })
    ));
}

#[tokio::test]
async fn builder_with_stateless_composition_installs_operator_package_and_closes_resource_once() {
    // Arrange
    let closed = Arc::new(AtomicUsize::new(0));
    let resource: Arc<dyn ResourceLifecycle> = Arc::new(CloseProbe(Arc::clone(&closed)));
    let extensions = AdapterBundle::new()
        .resource(Arc::clone(&resource))
        .resource(Arc::clone(&resource));
    let composition = HostComposition::stateless()
        .with_extensions(extensions)
        .expect("extensions preserve volatile stores")
        .install_connector(OrderPackage::create());
    let builder: FlektorBuilder = Flektor::builder(Scope::new("local", "test-project", "test"));

    // Act
    let host = builder
        .composition(composition)
        .build()
        .await
        .expect("build stateless Host with an operator package");
    let registration = host
        .register(json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "order-total", "entry": ["total"]},
            "nodes": [
                {"id": "total", "operation": OPERATOR_KIND, "input": {"amount": 7}},
                {"id": "finish", "operation": "core.end", "input": {"result": "@node.total.output.total"}}
            ],
            "edges": [{"from": {"node": "total", "on": "succeeded"}, "to": "finish"}]
        }))
        .await
        .expect("register custom operator workflow");
    let result = host
        .start(registration.workflow_id, json!({}))
        .await
        .expect("start custom operator workflow")
        .result()
        .await
        .expect("custom operator completes");
    host.close().await.expect("close Host resources");

    // Assert
    assert_eq!(result.status.as_str(), "succeeded");
    assert_eq!(result.output, Some(json!({"result": 14})));
    assert_eq!(closed.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn composition_rejects_duplicate_connector_packages_with_a_typed_error() {
    // Arrange
    let adapters = AdapterBundle::new().connector_package(Box::new(OrderPackage::create()));
    let composition = HostComposition::durable(adapters).install_connector(OrderPackage::create());

    // Act
    let result = Flektor::builder(Scope::new("test-org", "test-project", "test"))
        .composition(composition)
        .build()
        .await;

    // Assert
    match result {
        Err(FlektorError::Composition(HostCompositionError::DuplicateConnectorPackage)) => {}
        Err(error) => panic!("unexpected composition error: {error}"),
        Ok(host) => {
            let _ = host.close().await;
            panic!("duplicate package identifiers are rejected");
        }
    }
}

#[tokio::test]
async fn composition_rejects_duplicate_capability_bindings_with_a_typed_error() {
    // Arrange
    let first = CapabilityBinding::new(HTTP_REQUEST_CAPABILITY, Arc::new(NoopCapability))
        .expect("valid capability binding");
    let second = CapabilityBinding::new(HTTP_REQUEST_CAPABILITY, Arc::new(NoopCapability))
        .expect("valid capability binding");
    let composition = HostComposition::stateless()
        .provide_capability(first)
        .provide_capability(second);

    // Act
    let result = Flektor::builder(Scope::new("test-org", "test-project", "test"))
        .composition(composition)
        .build()
        .await;

    // Assert
    match result {
        Err(FlektorError::Composition(HostCompositionError::DuplicateCapabilityBinding)) => {}
        Err(error) => panic!("unexpected composition error: {error}"),
        Ok(host) => {
            let _ = host.close().await;
            panic!("duplicate capability names are rejected");
        }
    }
}

#[tokio::test]
async fn composition_rejects_connector_providers_without_a_connector_profile() {
    // Arrange
    let invoked = Arc::new(AtomicUsize::new(0));
    let factory_invoked = Arc::clone(&invoked);
    let composition = HostComposition::stateless().register_connector_provider(move |_context| {
        factory_invoked.fetch_add(1, Ordering::SeqCst);
        Err(OperatorError::new(
            CAPABILITY_PROVIDER_FAILED,
            "provider is not reached",
        ))
    });

    // Act
    let result = Flektor::builder(Scope::new("test-org", "test-project", "test"))
        .composition(composition)
        .build()
        .await;

    // Assert
    match result {
        Err(FlektorError::Composition(HostCompositionError::ConnectorProvidersWithoutProfile)) => {}
        Err(error) => panic!("unexpected composition error: {error}"),
        Ok(host) => {
            let _ = host.close().await;
            panic!("connector providers require a connector profile");
        }
    }
    assert_eq!(invoked.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn connector_provider_factory_runs_once_during_build_and_classifies_its_error() {
    // Arrange
    let package = OrderPackage::create();
    let profile = ConnectorProfile {
        packages: vec![ConnectorPackagePin::from_package(&package)],
        permissions: package.manifest().permissions.iter().cloned().collect(),
        ..ConnectorProfile::default()
    };
    let options = HostOptions::builder()
        .plugins(PluginOptions::default().with_connectors(Vec::new(), Some(profile), Vec::new()))
        .build()
        .map_err(|error| error.to_string());
    let invoked = Arc::new(AtomicUsize::new(0));
    let factory_invoked = Arc::clone(&invoked);
    let composition = HostComposition::stateless()
        .install_connector(package)
        .register_connector_provider(move |context| {
            factory_invoked.fetch_add(1, Ordering::SeqCst);
            let _authorizer = context.egress_authorizer();
            Err(OperatorError::new(
                CAPABILITY_PROVIDER_FAILED,
                "provider health check failed",
            ))
        });

    // Act
    let result = match options {
        Ok(options) => {
            Flektor::builder(Scope::new("test-org", "test-project", "test"))
                .options(options)
                .composition(composition)
                .build()
                .await
        }
        Err(error) => panic!("valid connector profile options: {error}"),
    };

    // Assert
    match result {
        Err(error) => assert_eq!(error.code(), "CAPABILITY_UNAVAILABLE"),
        Ok(host) => {
            let _ = host.close().await;
            panic!("a failing connector provider factory stops the Host build");
        }
    }
    assert_eq!(invoked.load(Ordering::SeqCst), 1);
}

#[cfg(all(
    feature = "plugin-host",
    feature = "plugin-manager",
    not(target_arch = "wasm32")
))]
#[tokio::test]
async fn a_component_project_accepts_connector_providers_without_a_connector_profile()
-> Result<(), Box<dyn Error>> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let project = directory.path().join("flektor.json");
    fs::write(
        &project,
        serde_json::to_vec(&json!({
            "schemaVersion": 1,
            "runtime": {"version": env!("CARGO_PKG_VERSION"), "profile": "runtime"},
            "packages": [{"id": "flektor-http", "version": env!("CARGO_PKG_VERSION")}],
            "executionPolicy": "trusted-native",
        }))?,
    )?;
    let composition = HostComposition::stateless().register_connector_provider(|_context| {
        Err(OperatorError::new(
            CAPABILITY_PROVIDER_FAILED,
            "provider is not reached",
        ))
    });

    // Act
    let result = Flektor::builder(Scope::new("test-org", "test-project", "test"))
        .composition(composition)
        .bootstrap(ComponentBootstrapOptions {
            project: Some(project),
            ..ComponentBootstrapOptions::default()
        })
        .build()
        .await;

    // Assert
    match result {
        Err(FlektorError::Host(_)) => Ok(()),
        Err(error) => panic!("the missing component lock must stop the build: {error}"),
        Ok(host) => {
            host.close().await?;
            panic!("a component project without a lock must not start");
        }
    }
}

fn order_profile_with_settings(package: &StaticConnectorPackage) -> Result<HostOptions, String> {
    let profile = ConnectorProfile {
        contract_version: "1.1.0".into(),
        packages: vec![ConnectorPackagePin::from_package(package)],
        permissions: package.manifest().permissions.iter().cloned().collect(),
        provider_settings: BTreeMap::from([(
            package.manifest().package_id.clone(),
            json!({"destination": {"maxConcurrent": 64}}),
        )]),
        ..ConnectorProfile::default()
    };
    HostOptions::builder()
        .plugins(PluginOptions::default().with_connectors(Vec::new(), Some(profile), Vec::new()))
        .build()
        .map_err(|error| error.to_string())
}

#[tokio::test]
async fn composition_rejects_provider_settings_that_no_connector_provider_reads() {
    // Arrange
    let package = OrderPackage::create();
    let options = order_profile_with_settings(&package)
        .unwrap_or_else(|error| panic!("valid connector profile options: {error}"));
    let composition = HostComposition::stateless().install_connector(package);

    // Act
    let result = Flektor::builder(Scope::new("test-org", "test-project", "test"))
        .options(options)
        .composition(composition)
        .build()
        .await;

    // Assert
    match result {
        Err(
            error @ FlektorError::Composition(HostCompositionError::UnconsumedProviderSettings),
        ) => {
            assert_eq!(error.code(), "INVALID_HOST_COMPOSITION");
        }
        Err(error) => panic!("unexpected composition error: {error}"),
        Ok(host) => {
            let _ = host.close().await;
            panic!("unread provider settings stop the Host build");
        }
    }
}

#[tokio::test]
async fn connector_provider_factory_reads_the_profile_provider_settings() {
    // Arrange
    let package = OrderPackage::create();
    let package_id = package.manifest().package_id.clone();
    let options = order_profile_with_settings(&package)
        .unwrap_or_else(|error| panic!("valid connector profile options: {error}"));
    let observed = Arc::new(Mutex::new(None));
    let factory_observed = Arc::clone(&observed);
    let composition = HostComposition::stateless()
        .install_connector(package)
        .register_connector_provider(move |context| {
            let settings = context.provider_settings(&package_id).cloned();
            *factory_observed.lock().expect("settings lock") = settings;
            Err(OperatorError::new(
                CAPABILITY_PROVIDER_FAILED,
                "provider health check failed",
            ))
        });

    // Act
    let result = Flektor::builder(Scope::new("test-org", "test-project", "test"))
        .options(options)
        .composition(composition)
        .build()
        .await;

    // Assert
    match result {
        Err(error) => assert_eq!(error.code(), "CAPABILITY_UNAVAILABLE"),
        Ok(host) => {
            let _ = host.close().await;
            panic!("a failing connector provider factory stops the Host build");
        }
    }
    assert_eq!(
        *observed.lock().expect("settings lock"),
        Some(json!({"destination": {"maxConcurrent": 64}}))
    );
}

#[tokio::test]
async fn durable_composition_rejects_a_remote_port_bridge_with_a_typed_error() {
    // Arrange
    let composition = HostComposition::durable(AdapterBundle::new());
    let options = HostOptions::builder()
        .listener(ListenerOptions::default().with_port_bridge(
            Some("http://127.0.0.1:1".into()),
            None,
            None,
        ))
        .build()
        .expect("valid Host listener options");

    // Act
    let result = Flektor::builder(Scope::new("test-org", "test-project", "test"))
        .options(options)
        .composition(composition)
        .build()
        .await;

    // Assert
    match result {
        Err(FlektorError::Composition(HostCompositionError::DurableWithRemotePortBridge)) => {}
        Err(error) => panic!("unexpected composition error: {error}"),
        Ok(host) => {
            let _ = host.close().await;
            panic!("durable adapters cannot use a remote PortBridge");
        }
    }
}

#[test]
fn supported_host_module_exports_extension_types_without_internal_paths() {
    // Arrange
    let _builder = Flektor::builder(Scope::new("test-org", "test-project", "test"));
    let _composition = HostComposition::stateless();
    let _extension: Option<WorkflowExtension> = None;

    // Act
    let binding = CapabilityBinding::new(HTTP_REQUEST_CAPABILITY, Arc::new(NoopCapability));

    // Assert
    assert!(binding.is_ok());
}

/// Workflows that write, remove, guard, and concurrently update one key, with the output of each.
async fn assert_workflow_state_is_stored(host: &Flektor) -> TestResult<()> {
    // Arrange
    let state = |id: &str, op: &str, extra: Value| {
        let mut input = json!({"scope": "execution", "op": op, "key": "total"});
        for (name, value) in extra.as_object().into_iter().flatten() {
            input[name] = value.clone();
        }
        json!({"id": id, "operation": "core.state", "input": input})
    };
    let branches = (0..8)
        .map(|index| format!("set-{index}"))
        .collect::<Vec<_>>();
    let mut parallel_nodes =
        vec![json!({"id": "start", "operation": "core.mapping", "input": {"a": 1}})];
    parallel_nodes.extend(
        branches
            .iter()
            .enumerate()
            .map(|(index, id)| state(id, "set", json!({"value": index}))),
    );
    parallel_nodes.push(state("read", "get", json!({})));
    parallel_nodes.push(json!({
        "id": "finish", "operation": "core.end",
        "input": {"writes": "@node.read.output.revision"}
    }));
    let mut parallel_edges = branches
        .iter()
        .map(|id| json!({"from": "start", "to": id}))
        .collect::<Vec<_>>();
    parallel_edges.push(json!({"from": {"all": branches}, "to": "read"}));
    parallel_edges.push(json!({"from": "read", "to": "finish"}));
    let recreated = json!({
        "apiVersion": "1.0.0",
        "workflow": {"id": "recreated-state", "entry": ["first"]},
        "nodes": [
            state("first", "set", json!({"value": 1})),
            state("second", "set", json!({
                "value": 2, "expectedRevision": "@node.first.output.revision"
            })),
            state("clear", "delete", json!({})),
            state("third", "set", json!({"value": 3})),
            state("read", "get", json!({})),
            {"id": "finish", "operation": "core.end", "input": {
                "second": "@node.second.output.revision",
                "value": "@node.read.output.value",
                "revision": "@node.read.output.revision"
            }}
        ],
        "edges": [
            {"from": "first", "to": "second"},
            {"from": "second", "to": "clear"},
            {"from": "clear", "to": "third"},
            {"from": "third", "to": "read"},
            {"from": "read", "to": "finish"}
        ]
    });
    let stale = json!({
        "apiVersion": "1.0.0",
        "workflow": {"id": "stale-state", "entry": ["write"]},
        "nodes": [
            state("write", "set", json!({"value": 1, "expectedRevision": 5})),
            {"id": "finish", "operation": "core.end", "input": {"done": true}}
        ],
        "edges": [{"from": "write", "to": "finish"}]
    });
    let parallel = json!({
        "apiVersion": "1.0.0",
        "workflow": {"id": "parallel-state", "entry": ["start"]},
        "nodes": parallel_nodes,
        "edges": parallel_edges
    });

    // Act
    let mut results = Vec::new();
    for workflow in [recreated, parallel, stale] {
        let workflow_id = host.register(workflow).await?.workflow_id;
        results
            .push(TimeTimeout(Duration::from_secs(30), host.run(workflow_id, json!({}))).await??);
    }

    // Assert
    assert_eq!(
        results[0].output,
        Some(json!({"second": 2, "value": 3, "revision": 1}))
    );
    assert_eq!(results[1].output, Some(json!({"writes": 8})));
    assert_eq!(
        results[2].error.as_ref().map(|error| error.code),
        Some(ErrorCode::StateConflict)
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stateless_host_stores_the_state_that_a_workflow_writes() {
    // Arrange
    let host = Flektor::create(Scope::new("local", "test-project", "test"))
        .await
        .expect("build stateless Host");

    // Act and assert
    assert_workflow_state_is_stored(&host)
        .await
        .expect("run the state workflows");
    host.close().await.expect("close stateless Host");
}

#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
#[tokio::test(flavor = "multi_thread")]
async fn a_postgres_host_stores_the_state_that_a_workflow_writes() {
    // Arrange
    let Some((_container, resolver)) = start_postgres().await.expect("start PostgreSQL") else {
        return;
    };
    let durability = HostDurabilityOptions::Postgres {
        connection: SecretRef::new("postgres/test-host-dsn"),
        schema: None,
        base: Some(HostStorageBase::Minimal),
        modules: Vec::new(),
        promise_escrow_key: None,
    };
    HostStorage::migrate(&durability, Some(resolver.as_ref()))
        .await
        .expect("install the minimal base");
    let options = HostOptions::builder()
        .storage(StorageOptions::default().with_durability(
            durability,
            HostWorkerOptions::default(),
            HostExecutionOptions::default(),
        ))
        .build()
        .expect("valid Host durability options");
    let host = Flektor::builder(Scope::new("local", "test-project", "test"))
        .options(options)
        .secret_handle_resolver(resolver)
        .build()
        .await
        .expect("build PostgreSQL Host");

    // Act and assert
    assert_workflow_state_is_stored(&host)
        .await
        .expect("run the state workflows");
    host.close().await.expect("close PostgreSQL Host");
}

/// Migrates a database for the options and builds Hosts that use it.
#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
struct ModuleHost {
    options: HostOptions,
    resolver: Arc<dyn SecretHandleResolver>,
}

#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
impl ModuleHost {
    async fn migrate(
        modules: Vec<HostStorageModule>,
        resolver: Arc<dyn SecretHandleResolver>,
    ) -> TestResult<Self> {
        let promise_escrow_key = modules
            .contains(&HostStorageModule::Promises)
            .then(|| SecretRef::new("promises/test-escrow-key"));
        let mut sections = HostAdapterSections::default();
        sections.visibility = modules
            .contains(&HostStorageModule::Visibility)
            .then(test_visibility)
            .transpose()?;
        let durability = HostDurabilityOptions::Postgres {
            connection: SecretRef::new("postgres/test-host-dsn"),
            schema: None,
            base: None,
            modules,
            promise_escrow_key,
        };
        HostStorage::migrate(&durability, Some(resolver.as_ref())).await?;
        let options = HostOptions::builder()
            .storage(
                StorageOptions::default()
                    .with_durability(
                        durability,
                        HostWorkerOptions::default(),
                        HostExecutionOptions::default(),
                    )
                    .with_adapter_sections(sections),
            )
            .build()?;
        Ok(Self { options, resolver })
    }

    async fn build(&self, composition: HostComposition) -> Result<Flektor, FlektorError> {
        Flektor::builder(Scope::new("test-org", "test-project", "test"))
            .options(self.options.clone())
            .secret_handle_resolver(Arc::clone(&self.resolver))
            .composition(composition)
            .build()
            .await
    }
}

#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
#[tokio::test(flavor = "multi_thread")]
async fn a_postgres_host_runs_its_schedules_after_a_restart() {
    // Arrange
    let Some((_container, resolver)) = start_postgres().await.expect("start PostgreSQL") else {
        return;
    };
    let module = ModuleHost::migrate(vec![HostStorageModule::Schedules], resolver)
        .await
        .expect("install the schedules module");
    let host = module
        .build(HostComposition::stateless())
        .await
        .expect("build PostgreSQL Host");
    let workflow = json!({
        "apiVersion": "1.0.0",
        "workflow": {"id": "scheduled-report", "entry": ["finish"]},
        "nodes": [{"id": "finish", "operation": "core.end", "input": {"answer": 42}}]
    });
    let registration = host
        .register(workflow.clone())
        .await
        .expect("register the scheduled workflow");
    let created = host
        .workflows()
        .schedules()
        .create(
            &ScheduleDefinition::for_registration(
                "report",
                &registration,
                ScheduleSpec::every(Duration::from_secs(1))
                    .with_overlap(ScheduleOverlap::Allow)
                    .with_max_backfill(2),
            ),
            "create-report",
        )
        .await
        .expect("create the schedule");
    host.close().await.expect("close the first Host");

    // Act
    let reopened = module
        .build(HostComposition::stateless())
        .await
        .expect("reopen PostgreSQL Host");
    reopened
        .register(workflow)
        .await
        .expect("register the workflow in the new process");
    let schedules = reopened.workflows().schedules();
    let triggered = schedules
        .trigger("report", "manual", "trigger-report", Some(1))
        .await
        .expect("trigger the schedule that the first Host created");
    let execution = triggered.occurrences[0]
        .execution
        .clone()
        .expect("the trigger starts an execution");
    let result = wait_for_end(&reopened, &execution)
        .await
        .expect("the scheduled execution ends");
    let dispatched = TimeTimeout(Duration::from_secs(30), async {
        loop {
            let schedule = schedules.get("report").await.expect("read the schedule");
            if schedule.last_occurrence_at.is_some() {
                break schedule;
            }
            yield_now().await;
        }
    })
    .await
    .expect("the background dispatcher runs the interval");
    let backfilled = schedules
        .backfill(
            "report",
            &ScheduleBackfill::new("2026-12-24T00:00:00Z", "2026-12-24T00:00:02Z", 2),
            created.revision,
            "backfill-report",
        )
        .await
        .expect("backfill two occurrences");
    reopened.close().await.expect("close reopened Host");

    // Assert
    assert_eq!(created.revision, 1);
    assert_eq!(backfilled.occurrences.len(), 2);
    assert_eq!(
        triggered.occurrences[0].outcome,
        ScheduleOccurrenceOutcome::Created
    );
    assert_eq!(result.status.as_str(), "succeeded");
    assert_eq!(dispatched.spec["expression"]["everyMs"], 1_000);
}

#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
#[tokio::test(flavor = "multi_thread")]
async fn a_postgres_host_without_the_modules_reports_the_missing_capability() {
    // Arrange
    let Some((_container, resolver)) = start_postgres().await.expect("start PostgreSQL") else {
        return;
    };
    let module = ModuleHost::migrate(Vec::new(), resolver)
        .await
        .expect("install the standard base");
    let host = module
        .build(HostComposition::stateless())
        .await
        .expect("build PostgreSQL Host");

    // Act
    let schedule = host.workflows().schedules().get("report").await;
    let trigger = host
        .workflows()
        .schedules()
        .trigger("report", "manual", "trigger-report", Some(1))
        .await;
    let promise = host
        .events()
        .promises()
        .resolve(&"ab".repeat(32), &json!(true), Default::default())
        .await;
    let batch = host
        .executions()
        .batch()
        .get(serde_json::from_value(json!({"batchId": "missing"})).expect("get request"))
        .await;
    host.close().await.expect("close PostgreSQL Host");

    // Assert
    let code = |error: Option<FlektorError>| error.map(|error| error.code());
    assert_eq!(
        code(schedule.err()).as_deref(),
        Some("SCHEDULES_UNAVAILABLE")
    );
    assert_eq!(
        code(trigger.err()).as_deref(),
        Some("SCHEDULES_UNAVAILABLE")
    );
    assert_eq!(
        code(promise.err()).as_deref(),
        Some("PROMISE_DURABILITY_UNAVAILABLE")
    );
    assert_eq!(
        code(batch.err()).as_deref(),
        Some("BATCH_LEDGER_UNAVAILABLE")
    );
}

/// Publishes the token of an awakeable and ends with the value that settles it.
#[cfg(all(feature = "postgres", feature = "code", not(target_arch = "wasm32")))]
fn approval_code(context: &mut CodeContext, _input: Value) -> CodeEntrypointFuture<'_> {
    Box::pin(async move {
        let awakeable = context.promise_create_awakeable("approval".into(), Some(600_000))?;
        let token = resolved_json(context, &awakeable)?;
        context
            .boundary("publish-token", token, |token| async move {
                if let Ok(mut published) = PUBLISHED_TOKEN.lock() {
                    *published = token.as_str().map(ToOwned::to_owned);
                }
                Ok(json!({"published": true}))
            })
            .await?;
        let approval = context.promise_get("approval".into())?;
        resolved_json(context, &approval)
    })
}

#[cfg(all(feature = "postgres", feature = "code", not(target_arch = "wasm32")))]
static PUBLISHED_TOKEN: Mutex<Option<String>> = Mutex::new(None);

#[cfg(all(feature = "postgres", feature = "code", not(target_arch = "wasm32")))]
fn resolved_json(context: &mut CodeContext, future: &CodeFuture) -> Result<Value, CodeError> {
    let bytes = match context.resolve(future)?.into_iter().next() {
        Some(ValueOrFailure::Value { bytes, .. }) => bytes,
        _ => Vec::new(),
    };
    Ok(serde_json::from_slice(&bytes).unwrap_or_default())
}

#[cfg(all(feature = "postgres", feature = "code", not(target_arch = "wasm32")))]
fn approval_workflow() -> TestResult<(CodeWorkflowDefinition, HostComposition)> {
    let definition = CodeWorkflowDefinition::builder("durable-approval", "1.0.0")
        .boundaries(&["publish-token"])
        .entrypoint("run", approval_code)?;
    let mut workers = CodeWorkerRegistry::default();
    workers.register_workflow(definition.clone())?;
    let extension = workflow_extension(Arc::new(workers))?;
    Ok((
        definition,
        HostComposition::stateless().mount_workflow_extension(extension),
    ))
}

#[cfg(all(feature = "postgres", feature = "code", not(target_arch = "wasm32")))]
#[tokio::test(flavor = "multi_thread")]
async fn a_postgres_host_settles_a_promise_after_a_restart() {
    // Arrange
    let Some((_container, resolver)) = start_postgres().await.expect("start PostgreSQL") else {
        return;
    };
    let module = ModuleHost::migrate(vec![HostStorageModule::Promises], resolver)
        .await
        .expect("install the promises module");
    let (definition, composition) = approval_workflow().expect("define the Code workflow");
    let host = module
        .build(composition)
        .await
        .expect("build PostgreSQL Host");
    let workflow_id = host
        .register(definition)
        .await
        .expect("register the Code workflow")
        .workflow_id;
    let started = host
        .start(workflow_id, json!({}))
        .await
        .expect("start the Code workflow");
    let execution = started
        .snapshot_typed()
        .await
        .expect("read the started execution")
        .execution;
    let token = TimeTimeout(Duration::from_secs(30), async {
        loop {
            if let Some(token) = PUBLISHED_TOKEN.lock().expect("token lock").clone() {
                break token;
            }
            yield_now().await;
        }
    })
    .await
    .expect("the workflow publishes the token");
    host.close().await.expect("close the first Host");
    drop(started);

    // Act
    let (definition, composition) = approval_workflow().expect("define the Code workflow");
    let reopened = module
        .build(composition)
        .await
        .expect("reopen PostgreSQL Host");
    reopened
        .register(definition)
        .await
        .expect("register the Code workflow in the new process");
    let events = reopened.events();
    let mut options = MessageOptions::default();
    options.idempotency_key = Some("approve-order".into());
    let receipt = events
        .promises()
        .resolve(&token, &json!({"approved": true}), options.clone())
        .await
        .expect("settle the promise that the first Host created");
    let repeated = events
        .promises()
        .resolve(&token, &json!({"approved": true}), options)
        .await
        .expect("repeat the settlement");
    let view = events
        .promises()
        .get(&receipt.promise, QueryOptions::default())
        .await
        .expect("read the settled promise");
    let result = wait_for_end(&reopened, &execution)
        .await
        .expect("the settlement wakes the workflow");
    reopened.close().await.expect("close reopened Host");

    // Assert
    assert_eq!(receipt.state, PromiseStatus::Resolved);
    assert!(!receipt.duplicate);
    assert!(repeated.duplicate);
    assert_eq!(view.value, Some(json!({"approved": true})));
    assert_eq!(result.status.as_str(), "succeeded");
    assert_eq!(result.output, Some(json!({"approved": true})));
}

/// Every typed control action shares this encoding, including its `bytes` fields.
#[cfg(all(
    feature = "postgres",
    feature = "protocol",
    not(target_arch = "wasm32")
))]
#[tokio::test]
async fn a_typed_control_action_reaches_a_waiting_human_task() {
    // Arrange
    let Some((_container, resolver)) = start_postgres().await.expect("start PostgreSQL") else {
        return;
    };
    let durability = HostDurabilityOptions::Postgres {
        connection: SecretRef::new("postgres/test-host-dsn"),
        schema: Some("flektor_host_control".into()),
        base: None,
        modules: vec![HostStorageModule::HumanTasks],
        promise_escrow_key: None,
    };
    let options = HostOptions::builder()
        .storage(StorageOptions::default().with_durability(
            durability.clone(),
            HostWorkerOptions::default(),
            HostExecutionOptions::default(),
        ))
        .build()
        .expect("valid Host durability options");
    HostStorage::migrate(&durability, Some(resolver.as_ref()))
        .await
        .expect("apply PostgreSQL migrations explicitly");
    let host = Flektor::builder(Scope::new("test-org", "test-project", "test"))
        .options(options)
        .secret_handle_resolver(resolver)
        .build()
        .await
        .expect("build PostgreSQL Host with human tasks");
    let registration = host
        .register(json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "typed-control", "entry": ["approve"]},
            "nodes": [
                {"id": "approve", "operation": "core.human_task", "input": {
                    "taskId": "approval", "title": "Approve the report"
                }}
            ]
        }))
        .await
        .expect("register a workflow that awaits a task");

    for action in [
        ControlAction::CancelHumanTask {
            task_id: "approval".into(),
            reason: "no longer needed".into(),
        },
        ControlAction::RejectHumanTask {
            task_id: "approval".into(),
            input: json!({}),
            reason: "not approved".into(),
            principal: Default::default(),
        },
    ] {
        let execution = host
            .start(registration.workflow_id.clone(), json!({}))
            .await
            .expect("start the workflow")
            .snapshot_typed()
            .await
            .expect("read started execution")
            .execution;

        // Act
        // The command fails until the run has created the task.
        let accepted = TimeTimeout(Duration::from_secs(10), async {
            // A rejected command keeps its receipt, so every attempt needs a new identifier.
            for attempt in 0.. {
                let current = host.executions().get(execution.clone()).await?;
                let sent = host
                    .executions()
                    .control(
                        execution.clone(),
                        action.clone(),
                        "settle the approval",
                        format!("settle-{attempt}-{}", execution.execution_id),
                        current.revision,
                    )
                    .await;
                if sent.is_ok() {
                    return TestResult::Ok(());
                }
                yield_now().await;
            }
            unreachable!("the attempts are unbounded")
        })
        .await;

        // Assert
        accepted
            .expect("the Host accepts the typed action")
            .expect("read the run");
    }
}

#[cfg(all(feature = "postgres", feature = "audit", not(target_arch = "wasm32")))]
#[tokio::test(flavor = "multi_thread")]
async fn a_postgres_host_appends_one_audit_event_from_a_workflow() {
    // Arrange
    let Some((_container, resolver)) = start_postgres().await.expect("start PostgreSQL") else {
        return;
    };
    ModuleHost::migrate(vec![HostStorageModule::Audit], Arc::clone(&resolver))
        .await
        .expect("install the audit module");
    let section: HostBusinessAuditOptions = serde_json::from_value(json!({
        "backend": "postgres",
        "cursorKey": {"type": "secret_ref", "ref": "promises/test-escrow-key"},
        "producers": [{
            "producerId": "orders",
            "attributesSchema": {
                "type": "object",
                "additionalProperties": false,
                "properties": {"total": {"type": "integer"}}
            }
        }]
    }))
    .expect("business audit section");
    let mut sections = HostAdapterSections::default();
    sections.business_audit = Some(section);
    let durability = HostDurabilityOptions::Postgres {
        connection: SecretRef::new("postgres/test-host-dsn"),
        schema: None,
        base: None,
        modules: vec![HostStorageModule::Audit],
        promise_escrow_key: None,
    };
    let storage = StorageOptions::default()
        .with_durability(
            durability,
            HostWorkerOptions::default(),
            HostExecutionOptions::default(),
        )
        .with_adapter_sections(sections);
    let options = HostOptions::builder()
        .storage(storage)
        .build()
        .expect("valid business audit options");
    let module = ModuleHost { options, resolver };
    let host = module
        .build(HostComposition::stateless())
        .await
        .expect("build PostgreSQL Host with business audit");
    let workflow_id = host
        .register(json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "audited-order", "entry": ["record"]},
            "nodes": [
                {"id": "record", "operation": "FLEKTOR.AUDIT.APPEND", "input": {
                    "eventKey": "order-42-approved",
                    "eventType": "order.approved",
                    "occurredAt": "2026-12-31T00:00:00Z",
                    "resource": {"type": "order", "id": "42"},
                    "action": "approve",
                    "result": "success",
                    "attributes": {"total": 84}
                }},
                {"id": "finish", "operation": "core.end",
                 "input": {"receipt": "@node.record.output"}}
            ],
            "edges": [{"from": "record", "to": "finish"}]
        }))
        .await
        .expect("register the audited workflow")
        .workflow_id;

    // Act
    let first = host
        .run(workflow_id.clone(), json!({}))
        .await
        .expect("append the event");
    let repeated = host
        .run(workflow_id, json!({}))
        .await
        .expect("reuse the event key in another execution");
    host.close().await.expect("close PostgreSQL Host");

    // Assert
    assert_eq!(first.status.as_str(), "succeeded", "{:?}", first.error);
    // The stored event names the first execution, so the same key from another one conflicts.
    assert_eq!(
        repeated.error.as_ref().map(|error| error.code),
        Some(ErrorCode::AuditEventConflict)
    );
    let receipt = first.output.expect("the receipt of the first append");
    assert_eq!(receipt["receipt"]["sequence"], json!(1), "{receipt}");
}

/// Hosts of one database share quota only if they all keep it in the same place.
#[cfg(all(feature = "redis", not(target_arch = "wasm32")))]
#[tokio::test]
async fn hosts_share_redis_coordination_and_refuse_a_different_flow_control_backend() {
    // Arrange
    let Some((_postgres, resolver)) = start_postgres().await.expect("start PostgreSQL") else {
        return;
    };
    let redis = GenericImage::new("redis", "7.4-alpine")
        .with_wait_for(WaitFor::message_on_stdout("Ready to accept connections"))
        .with_exposed_port(6379.tcp())
        .start()
        .await
        .expect("start Redis");
    let port = redis.get_host_port_ipv4(6379).await.expect("Redis port");
    let durability = HostDurabilityOptions::Postgres {
        connection: SecretRef::new("postgres/test-host-dsn"),
        schema: Some("flektor_coordination".into()),
        base: None,
        modules: Vec::new(),
        promise_escrow_key: None,
    };
    HostStorage::migrate(&durability, Some(resolver.as_ref()))
        .await
        .expect("apply PostgreSQL migrations");
    let coordination: HostAdapterSections = serde_json::from_value(json!({
        "coordination": {
            "backend": "redis",
            "endpoint": format!("redis://127.0.0.1:{port}/0"),
            "namespace": "composition-test"
        }
    }))
    .expect("coordination section");
    let build = |sections: HostAdapterSections| {
        let options = HostOptions::builder()
            .storage(
                StorageOptions::default()
                    .with_durability(
                        durability.clone(),
                        HostWorkerOptions::default(),
                        HostExecutionOptions::default(),
                    )
                    .with_adapter_sections(sections),
            )
            .build()
            .expect("valid Host options");
        Flektor::builder(Scope::new("test-org", "test-project", "test"))
            .options(options)
            .secret_handle_resolver(resolver.clone())
            .build()
    };

    // Act
    let first = build(coordination.clone())
        .await
        .expect("build the first Host with Redis coordination");
    let workflow = first
        .register(json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "coordinated", "entry": ["finish"]},
            "nodes": [{"id": "finish", "operation": "core.end", "input": {"answer": 42}}]
        }))
        .await
        .expect("register workflow");
    let result = first
        .run(workflow.workflow_id, json!({}))
        .await
        .expect("run workflow with Redis coordination");
    let second = build(coordination.clone())
        .await
        .expect("a Host with the same backend joins");
    let mismatched = build(HostAdapterSections::default()).await;
    second.close().await.expect("close the second Host");
    first.close().await.expect("close the first Host");
    let after_drain = build(HostAdapterSections::default()).await;
    redis.stop().await.expect("stop Redis");
    let outage = build(coordination).await;

    // Assert
    assert_eq!(result.status.as_str(), "succeeded");
    let mismatch = mismatched.err().expect("a mismatched Host is refused");
    assert!(
        mismatch
            .to_string()
            .contains("different flow-control backend"),
        "{mismatch}"
    );
    after_drain
        .expect("the backend changes after every Host stopped")
        .close()
        .await
        .expect("close the drained Host");
    assert!(outage.is_err());
}
