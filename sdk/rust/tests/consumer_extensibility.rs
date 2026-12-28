//! Integration tests for public SDK consumer extensibility.
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use std::{env, process::Command};
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use tokio::time::timeout as TimeTimeout;

use async_trait::async_trait;
use flektor_contracts::domain::error::CoreError;
use flektor_host::storage_postgres_implementation::{
    PostgresDurableActivationStore, PostgresJobQueue, PostgresMembership, PostgresOptions,
    PostgresStateStore, PostgresStorage, PostgresTls, TlsMode,
};
use flektor_runtime::local::settle::Settle;
use flektor_sdk::ExecutionRef;
use flektor_sdk::adapters::{
    DURABLE_ACTIVATION_PORT_NAME, DurableActivationPort, EngineMembershipConfig,
    EngineMembershipPort, ExecutionStore, JobConsumer, JobQueue, ResourceLifecycle, StateStorePort,
};
use flektor_sdk::host::{AdapterBundle, HostBuilder, PersistenceBundle, QueueBundle};
use flektor_sdk::plugins::api::SecretHandleResolver;
use flektor_sdk::plugins::api::{
    CancellationContext, CapabilityInvoker, ConnectorErrorKind, ConnectorPackage,
    ConnectorServices, EffectClass, EffectDeclaration, Invocation, OperatorDescriptor,
    OperatorError, OperatorHandler, OperatorOutput, OperatorRegistration, StaticConnectorPackage,
};
use flektor_sdk::runtime::{FlektorRuntime, WorkflowSource};
use flektor_sdk::testing::{
    ExecutionView, WorkflowStatus, conformance::assert_durable_activation_conformance,
};
use serde_json::{Value, json};
use testcontainers_modules::postgres::Postgres;

const OPERATOR_KIND: &str = "ACME.ORDERS:TOTAL";

struct PostgresTestSecretResolver(String);

impl SecretHandleResolver for PostgresTestSecretResolver {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        if handle != "postgres/test-dsn" {
            return Err(OperatorError::new(
                "secret.not_found",
                "unknown test handle",
            ));
        }
        Ok(self.0.as_bytes().to_vec())
    }
}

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

struct TaxQuote;

#[async_trait]
impl OperatorHandler for TaxQuote {
    async fn invoke(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        invocation.services.check_cancelled()?;
        let credential = invocation.services.secrets.resolve("tax-provider-key")?;
        if credential.is_empty() {
            return Err(OperatorError::new(
                "TAX_CREDENTIAL_EMPTY",
                "the host returned an empty provider credential",
            ));
        }
        let amount = invocation
            .input
            .get("amount")
            .and_then(Value::as_i64)
            .ok_or_else(|| OperatorError::new("ORDER_AMOUNT_INVALID", "amount is required"))?;
        let quote = invocation
            .services
            .capabilities
            .invoke("ACME.TAX:QUOTE", json!({"amount": amount}))
            .await?;

        Ok(OperatorOutput {
            output: json!({"quote": quote}),
            ..OperatorOutput::default()
        })
    }
}

fn descriptor(kind: &str) -> OperatorDescriptor {
    OperatorDescriptor {
        kind: kind.into(),
        schema_version: 1,
        label: "Consumer example".into(),
        description: "Consumer-owned business behavior".into(),
        category: "business".into(),
        icon: "box".into(),
        config_schema: json!({"type":"object"})
            .as_object()
            .cloned()
            .unwrap_or_default(),
        output_schema: json!({"type":"object"})
            .as_object()
            .cloned()
            .unwrap_or_default(),
        graph_rules: json!({"type":"object"})
            .as_object()
            .cloned()
            .unwrap_or_default(),
        effect: Some(EffectDeclaration::fixed(EffectClass::Idempotent)),
        ..OperatorDescriptor::default()
    }
}

fn package(registrations: Vec<OperatorRegistration>) -> StaticConnectorPackage {
    StaticConnectorPackage::from_registrations("acme.orders", "acme.orders", "1.0.0", registrations)
}

fn workflow(id: &str, amount: i64) -> WorkflowSource {
    WorkflowSource::Json(
        json!({
            "api_version": "1.0.0",
            "workflow": {"id": id, "entry": ["total"]},
            "nodes": [{
                "id": "total",
                "operation": OPERATOR_KIND,
                "input": {"amount": amount}
            }]
        })
        .to_string(),
    )
}

struct CloseProbe(Arc<AtomicBool>);

#[async_trait]
impl ResourceLifecycle for CloseProbe {
    fn quiesce(&self) {}

    async fn shutdown(&self, _deadline: Duration) -> Result<(), CoreError> {
        self.0.store(true, Ordering::SeqCst);
        Ok(())
    }
}

async fn wait_for_execution(runtime: &FlektorRuntime, execution: &ExecutionRef) -> ExecutionView {
    TimeTimeout(Duration::from_secs(5), async {
        loop {
            if let Some(view) = runtime
                .read_handle()
                .load_execution(execution)
                .await
                .expect("read consumer execution")
                && matches!(
                    view.status,
                    WorkflowStatus::Succeeded | WorkflowStatus::Failed
                )
            {
                return view;
            }
            Settle::turns(1).await;
        }
    })
    .await
    .expect("consumer workflow reached a terminal result")
}

#[tokio::test]
async fn external_consumer_registers_invokes_fails_and_closes_its_operator() {
    // Arrange
    let package = package(vec![OperatorRegistration::new(
        descriptor(OPERATOR_KIND),
        Arc::new(OrderTotal),
    )]);
    let closed = Arc::new(AtomicBool::new(false));
    let host = HostBuilder::in_memory()
        .install(package)
        .resource(Arc::new(CloseProbe(Arc::clone(&closed))))
        .build()
        .expect("install consumer package without private Core access");
    let mut runtime = FlektorRuntime::from_host(host).expect("compose consumer runtime");
    assert!(runtime.host().registry().contains_kind(OPERATOR_KIND));
    runtime
        .register(workflow("consumer-order-ok", 4))
        .expect("register success workflow");
    runtime
        .register(workflow("consumer-order-invalid", -1))
        .expect("register failing workflow");

    // Act
    runtime.serve().expect("serve consumer runtime");
    let success = runtime
        .start_durable("consumer-order-ok", json!({}), json!({}))
        .await
        .expect("start success workflow");
    let failure = runtime
        .start_durable("consumer-order-invalid", json!({}), json!({}))
        .await
        .expect("start failing workflow");
    let success_view = wait_for_execution(
        &runtime,
        success.execution.as_ref().expect("execution reference"),
    )
    .await;
    let failure_view = wait_for_execution(
        &runtime,
        failure.execution.as_ref().expect("execution reference"),
    )
    .await;
    runtime
        .shutdown(Duration::from_secs(2))
        .await
        .expect("close consumer runtime");

    // Assert
    assert_eq!(success_view.nodes["total"].output["total"], json!(8));
    assert_eq!(
        failure_view.termination_error.as_deref(),
        Some("amount must be positive")
    );
    assert!(closed.load(Ordering::SeqCst));
}

struct ConsumerTaxSecretResolver;

impl SecretHandleResolver for ConsumerTaxSecretResolver {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        if handle == "tax-provider-key" {
            Ok(b"test-secret".to_vec())
        } else {
            Err(OperatorError::new(
                "SECRET_NOT_BOUND",
                "unknown test secret",
            ))
        }
    }
}

struct ConsumerTaxCapability {
    fail: bool,
}

#[async_trait]
impl CapabilityInvoker for ConsumerTaxCapability {
    async fn invoke(&self, capability: &str, input: Value) -> Result<Value, OperatorError> {
        if self.fail {
            return Err(
                OperatorError::new("TAX_PROVIDER_BUSY", "retry the provider call")
                    .with_kind(ConnectorErrorKind::Transient),
            );
        }
        assert_eq!(capability, "ACME.TAX:QUOTE");
        Ok(json!({"amount": input["amount"], "tax": 2}))
    }
}

fn provider_invocation(services: ConnectorServices) -> Invocation {
    Invocation {
        operation_kind: "ACME.ORDERS:TAX".into(),
        input: json!({"amount": 20}),
        services,
        ..Invocation::default()
    }
}

#[tokio::test]
async fn external_provider_uses_host_secret_deadline_and_typed_failure() {
    // Arrange
    let provider = TaxQuote;
    let registration = OperatorRegistration::new(descriptor("ACME.ORDERS:TAX"), Arc::new(TaxQuote));
    let package = package(vec![registration]);
    ConnectorPackage::validate(&package).expect("provider package validates");
    let services = ConnectorServices {
        secrets: Arc::new(ConsumerTaxSecretResolver),
        capabilities: Arc::new(ConsumerTaxCapability { fail: false }),
        deadline: Some(Instant::now() + Duration::from_secs(1)),
        ..ConnectorServices::default()
    };

    // Act
    let output = provider
        .invoke(provider_invocation(services.clone()))
        .await
        .expect("provider succeeds with host-bound secret and capability");
    let cancellation = Arc::new(CancellationContext::default());
    cancellation.cancel();
    let cancelled = provider
        .invoke(provider_invocation(ConnectorServices {
            cancellation,
            ..services.clone()
        }))
        .await
        .expect_err("cancelled provider invocation stops before I/O");
    let expired = provider
        .invoke(provider_invocation(ConnectorServices {
            deadline: Some(Instant::now() - Duration::from_millis(1)),
            ..services.clone()
        }))
        .await
        .expect_err("expired provider invocation stops before I/O");
    let transient = provider
        .invoke(provider_invocation(ConnectorServices {
            capabilities: Arc::new(ConsumerTaxCapability { fail: true }),
            ..services
        }))
        .await
        .expect_err("provider failure remains typed");

    // Assert
    assert_eq!(output.output, json!({"quote": {"amount": 20, "tax": 2}}));
    assert_eq!(cancelled.code, "FLEKTOR.OPERATOR.CANCELLED");
    assert_eq!(cancelled.kind, ConnectorErrorKind::Cancelled);
    assert_eq!(expired.code, "FLEKTOR.OPERATOR.TIMEOUT");
    assert_eq!(transient.code, "TAX_PROVIDER_BUSY");
    assert_eq!(transient.kind, ConnectorErrorKind::Transient);
}

#[tokio::test]
async fn external_consumer_composes_and_conforms_a_durable_activation_adapter() {
    if env::var("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP external consumer PostgreSQL conformance: set FLEKTOR_TEST_SERVICES=1");
        return;
    }
    if !Command::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success())
    {
        eprintln!("SKIP external consumer PostgreSQL conformance: Docker is unavailable");
        return;
    }
    // Arrange
    let container = Postgres::default().start().await.expect("start PostgreSQL");
    let host = container.get_host().await.expect("PostgreSQL host");
    let port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("mapped PostgreSQL port");
    let resolver = PostgresTestSecretResolver(format!(
        "postgres://postgres:postgres@{host}:{port}/postgres?sslmode=disable"
    ));
    let options = PostgresOptions::new("postgres/test-dsn")
        .with_tls(PostgresTls {
            mode: TlsMode::Disable,
            root_certificate: None,
            client_certificate: None,
            client_key: None,
        })
        .expect("configure PostgreSQL TLS");
    let storage = Arc::new(
        PostgresStorage::connect(options, &resolver)
            .await
            .expect("connect PostgreSQL storage"),
    );
    storage
        .migrate_schema()
        .await
        .expect("apply PostgreSQL migrations");
    let authority: Arc<dyn DurableActivationPort> = Arc::new(
        PostgresDurableActivationStore::new(storage.as_ref().clone())
            .expect("selected schema module"),
    );

    // Act
    assert_durable_activation_conformance(authority.as_ref()).await;
    let membership: Arc<dyn EngineMembershipPort> = Arc::new(
        PostgresMembership::new(storage.as_ref().clone(), EngineMembershipConfig::default())
            .expect("create membership adapter"),
    );
    let state_store: Arc<dyn StateStorePort> =
        Arc::new(PostgresStateStore::new(storage.as_ref().clone()));
    let persistence = PersistenceBundle::new(Arc::clone(&storage) as Arc<dyn ExecutionStore>)
        .with_state_store(state_store);
    let postgres_queue = Arc::new(PostgresJobQueue::new(storage.as_ref().clone()));
    let queue = QueueBundle::new(
        Arc::clone(&postgres_queue) as Arc<dyn JobQueue>,
        postgres_queue as Arc<dyn JobConsumer>,
    );
    let adapters = AdapterBundle::new()
        .persistence(persistence)
        .queue(queue)
        .port(DURABLE_ACTIVATION_PORT_NAME, authority)
        .port("engine_membership", membership);
    let mut host = HostBuilder::new()
        .extension("worker_activation")
        .adapters(adapters)
        .expect("install consumer adapters")
        .build()
        .expect("build durable consumer host");
    host.start().expect("start ready durable consumer host");
    let readiness = host.readiness().await;
    host.quiesce().expect("quiesce consumer host");
    host.shutdown(Duration::from_secs(2))
        .await
        .expect("close consumer host");

    // Assert
    assert!(
        readiness.ready,
        "consumer host is ready: {:?}",
        readiness.diagnostics
    );
}
