//! Public consumer coverage for managed Host composition.
#![cfg(feature = "runtime")]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
use std::{env, path::Path, process::Command};
use tokio::time::timeout as TimeTimeout;

use async_trait::async_trait;
use flektor_contracts::ports::SecretRef;
use flektor_sdk::adapters::ResourceLifecycle;
#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
use flektor_sdk::client::{ExecutionRef, ExecutionResult, StartOptions};
#[cfg(feature = "postgres")]
use flektor_sdk::host::HostStorage;
#[cfg(not(feature = "postgres"))]
use flektor_sdk::host::native::configured_durability_adapters;
use flektor_sdk::host::ports::CoreError;
use flektor_sdk::host::{
    AdapterBundle, CapabilityBinding, FlektorBuilder, HostComposition, HostCompositionError,
    HostDurabilityOptions, HostExecutionOptions, HostWorkerOptions, WorkflowExtension,
};
#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
use flektor_sdk::plugins::api::SecretHandleResolver;
use flektor_sdk::plugins::api::{
    CAPABILITY_PROVIDER_FAILED, CapabilityInvoker, ConnectorPackage, ConnectorPackagePin,
    ConnectorProfile, EffectClass, EffectDeclaration, HTTP_REQUEST_CAPABILITY, Invocation,
    OperatorDescriptor, OperatorError, OperatorHandler, OperatorOutput, OperatorRegistration,
    StaticConnectorPackage,
};
use flektor_sdk::{
    Flektor, FlektorError, HostOptions, ListenerOptions, PluginOptions, Scope, StorageOptions,
};
use serde_json::{Value, json};
#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
use testcontainers_modules::testcontainers::core::{IntoContainerPort, WaitFor};
#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
use testcontainers_modules::testcontainers::{
    ContainerRequest, CopyTargetOptions, GenericImage, ImageExt, runners::AsyncRunner,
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
            vec![OperatorRegistration::new(descriptor, Arc::new(OrderTotal))],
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
        if handle == "postgres/test-host-dsn" {
            Ok(self.0.as_bytes().to_vec())
        } else {
            Err(OperatorError::new(
                "secret.not_found",
                "secret is unavailable",
            ))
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

#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
#[tokio::test]
async fn configured_postgres_host_migrates_and_recovers_interrupted_work() {
    // Arrange
    if env::var("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP PostgreSQL HostOptions: set FLEKTOR_TEST_SERVICES=1 to run services");
        return;
    }
    if !Command::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success())
    {
        eprintln!("SKIP PostgreSQL HostOptions: Docker is unavailable");
        return;
    }
    let container = postgres_tls_image()
        .start()
        .await
        .expect("start TLS PostgreSQL Host fixture");
    let port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("mapped PostgreSQL port");
    let certificate = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../connectors/sql/provider/tests/fixtures/postgres-tls/ca-cert.pem");
    let resolver: Arc<dyn SecretHandleResolver> = Arc::new(PostgresHostSecretResolver(format!(
        "postgres://postgres:postgres@127.0.0.1:{port}/postgres?sslmode=verify-full&sslrootcert={}",
        certificate.display()
    )));
    let durability = HostDurabilityOptions::Postgres {
        connection: SecretRef::new("postgres/test-host-dsn"),
        schema: Some("flektor_host_test".into()),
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
    assert_eq!(pending.version, 0);
    assert!(!pending.pending_versions.is_empty());
    assert_eq!(still_pending.version, 0);
    assert!(!migration.applied_versions.is_empty());
    assert!(installed.pending_versions.is_empty());
    assert!(installed.checksums_valid);
    assert_eq!(result.status.as_str(), "succeeded");
    assert_eq!(delayed.status.as_str(), "succeeded");
    assert_eq!(recovered.status.as_str(), "succeeded");
    assert_eq!(recovered.output, Some(json!({"answer": 42})));
    assert_eq!(continued.status.as_str(), "succeeded");
    assert_eq!(continued.output, Some(json!({"answer": 42})));
}

#[cfg(not(feature = "postgres"))]
#[tokio::test]
async fn postgres_host_options_return_capability_unavailable_without_feature() {
    // Arrange
    let durability = HostDurabilityOptions::Postgres {
        connection: SecretRef::new("env:PG_DSN"),
        schema: None,
    };

    // Act
    let result = configured_durability_adapters(&durability, None).await;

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
