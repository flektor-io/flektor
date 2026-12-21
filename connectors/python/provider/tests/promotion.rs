use std::env::temp_dir as EnvTempDir;
use std::fs;
use std::path::PathBuf;
use std::process::id as ProcessId;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use flektor_connector_python_provider::PythonProvider;
use flektor_hosting_testkit::{MassCancellationHarness, RedactionProbe};
use flektor_plugin_sdk::{
    CancellationContext, ConnectorHostContext, ConnectorPackage, Invocation, InvocationReservation,
    InvocationReservationProvider, OperatorError, OperatorHandler, StaticConnectorPackage,
    sha256_hex,
};
use serde_json::{Value, json};

const SCOPE_KEY: &str = "org/python/promotion";
const PRIVATE_INPUT_SENTINEL: &str = "python-private-input-sentinel";

struct ModuleDirectory(PathBuf);

impl ModuleDirectory {
    #[expect(
        clippy::expect_used,
        reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
    )]
    fn new() -> Self {
        static NEXT_DIRECTORY: AtomicUsize = AtomicUsize::new(0);
        let path = EnvTempDir().join(format!(
            "flektor-python-promotion-{}-{}",
            ProcessId(),
            NEXT_DIRECTORY.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&path).expect("module directory");
        Self(path)
    }
    #[expect(
        clippy::expect_used,
        reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
    )]
    fn package(&self, name: &str, module: &[u8], limits: &Value) -> StaticConnectorPackage {
        fs::write(self.0.join(name), module).expect("module fixture");
        PythonProvider::configured_package(json!({
            "contractVersion": "1.0.0",
            "abiVersion": "flektor.python.abi/v1",
            "moduleRoot": self.0,
            "functions": [{
                "scopeKey": SCOPE_KEY,
                "functionId": "registered",
                "modulePath": name,
                "moduleDigest": format!("sha256:{}", sha256_hex(module)),
                "export": "run",
                "limits": limits
            }]
        }))
        .expect("preflighted Python package")
    }
    #[expect(
        clippy::expect_used,
        reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
    )]
    fn handler(package: &StaticConnectorPackage) -> Arc<dyn OperatorHandler> {
        package.operators()[0]
            .in_process
            .as_ref()
            .expect("in-process Python handler")
            .clone()
    }
}

impl Drop for ModuleDirectory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[derive(Default)]
struct ReservationCounts {
    acquired: AtomicUsize,
    released: AtomicUsize,
}

struct TestReservationProvider(Arc<ReservationCounts>);

struct TestReservation(Arc<ReservationCounts>);

#[async_trait]
impl InvocationReservationProvider for TestReservationProvider {
    async fn acquire(
        &self,
        connector: &str,
        resource_scope: &str,
        max_concurrent: u32,
    ) -> Result<Box<dyn InvocationReservation>, OperatorError> {
        if connector != "python" || resource_scope != "python" || max_concurrent != 1 {
            return Err(OperatorError::invalid("unexpected reservation request"));
        }
        self.0.acquired.fetch_add(1, Ordering::Relaxed);
        Ok(Box::new(TestReservation(Arc::clone(&self.0))))
    }
}

#[async_trait]
impl InvocationReservation for TestReservation {
    async fn release(self: Box<Self>) -> Result<(), OperatorError> {
        self.0.released.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    async fn retain_on_uncertain(self: Box<Self>) -> Result<(), OperatorError> {
        drop(self);
        Ok(())
    }
}

struct PythonPromotionFixture;

impl PythonPromotionFixture {
    fn invocation(
        input: Value,
        cancellation: CancellationContext,
        reservations: Arc<ReservationCounts>,
    ) -> Invocation {
        let mut invocation = Invocation {
            input,
            ..Invocation::default()
        };
        invocation
            .metadata
            .insert("flektor.scopeKey".into(), json!(SCOPE_KEY));
        invocation.services.cancellation = Arc::new(cancellation);
        invocation.services.host_context = Some(Arc::new(ConnectorHostContext::new(
            SCOPE_KEY,
            Some(Arc::new(TestReservationProvider(reservations))),
        )));
        invocation
    }

    fn input(context: &Value) -> Value {
        json!({"functionId": "registered", "context": context})
    }
}

#[tokio::test]
async fn registered_wasm_executes_and_limit_errors_are_typed_and_redacted() {
    // Arrange
    let directory = ModuleDirectory::new();
    let valid_package = directory.package(
        "identity.wasm",
        include_bytes!("fixtures/python_abi_identity.wasm"),
        &json!({}),
    );
    let valid_handler = ModuleDirectory::handler(&valid_package);
    let limited_package = directory.package(
        "limited.wasm",
        include_bytes!("fixtures/python_abi_identity.wasm"),
        &json!({"maxOutputBytes": 1}),
    );
    let limited_handler = ModuleDirectory::handler(&limited_package);
    let reservations = Arc::new(ReservationCounts::default());
    let probe = RedactionProbe::new([PRIVATE_INPUT_SENTINEL]);

    // Act
    let result = valid_handler
        .invoke(PythonPromotionFixture::invocation(
            PythonPromotionFixture::input(&json!({"answer": 42})),
            CancellationContext::default(),
            Arc::clone(&reservations),
        ))
        .await
        .expect("registered Wasm output");
    let error = limited_handler
        .invoke(PythonPromotionFixture::invocation(
            PythonPromotionFixture::input(&json!({"private": PRIVATE_INPUT_SENTINEL})),
            CancellationContext::default(),
            Arc::clone(&reservations),
        ))
        .await
        .expect_err("output limit");
    let redacted = probe.assert_absent(&error);

    // Assert
    assert_eq!(result.output["context"]["answer"], 42);
    assert_eq!(error.code, "EXTERNAL_LIMIT_EXCEEDED");
    assert!(redacted.is_ok());
    assert_eq!(reservations.acquired.load(Ordering::Relaxed), 2);
    assert_eq!(reservations.released.load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn running_wasm_is_cancelled_by_the_provider_fault_kit_and_releases_reservations() {
    // Arrange
    let directory = ModuleDirectory::new();
    let package = directory.package(
        "spin.wasm",
        include_bytes!("fixtures/python_abi_spin.wasm"),
        &json!({}),
    );
    let handler = ModuleDirectory::handler(&package);
    let reservations = Arc::new(ReservationCounts::default());
    let concurrent_handler = Arc::clone(&handler);
    let concurrent_reservations = Arc::clone(&reservations);
    let harness = MassCancellationHarness::new(16, 0x38_164).expect("cancellation harness");

    // Act
    let report = harness
        .run(move |_, cancellation| {
            let handler = Arc::clone(&concurrent_handler);
            let reservations = Arc::clone(&concurrent_reservations);
            async move {
                handler
                    .invoke(PythonPromotionFixture::invocation(
                        PythonPromotionFixture::input(&json!({})),
                        cancellation,
                        reservations,
                    ))
                    .await
                    .map(|_| ())
            }
        })
        .await;

    // Assert
    assert_eq!(report.started, 16);
    assert_eq!(report.cancelled, 16);
    assert_eq!(report.failed, 0);
    assert!(report.is_clean());
    assert_eq!(
        reservations.acquired.load(Ordering::Relaxed),
        reservations.released.load(Ordering::Relaxed)
    );
}

#[tokio::test]
async fn non_terminating_wasm_returns_typed_timeout() {
    // Arrange
    let directory = ModuleDirectory::new();
    let package = directory.package(
        "spin-timeout.wasm",
        include_bytes!("fixtures/python_abi_spin.wasm"),
        &json!({"executionTimeoutMs": 1}),
    );
    let handler = ModuleDirectory::handler(&package);
    let reservations = Arc::new(ReservationCounts::default());

    // Act
    let error = handler
        .invoke(PythonPromotionFixture::invocation(
            PythonPromotionFixture::input(&json!({})),
            CancellationContext::default(),
            Arc::clone(&reservations),
        ))
        .await
        .expect_err("non-terminating function deadline");

    // Assert
    assert_eq!(error.code, "EXTERNAL_TIMEOUT");
    assert_eq!(reservations.acquired.load(Ordering::Relaxed), 1);
    assert_eq!(reservations.released.load(Ordering::Relaxed), 1);
}
