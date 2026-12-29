use std::sync::Arc;

use async_trait::async_trait;
use flektor_plugin_sdk::{
    ConnectorErrorKind, ConnectorHostContext, Invocation, OperatorError, OperatorHandler,
    OperatorOutput, OperatorRegistration, StaticConnectorPackage,
};
use serde_json::Value;

use super::definition::KIND;
use crate::provider_python::config::PythonConfig;
use crate::provider_python::definition::{
    OWNER, capability_requirement, descriptor, manifest, validator,
};
use crate::provider_python::registry::{PythonFunctionRegistry, PythonProviderProfile};
use crate::provider_python::wasm::WasmError;

struct PythonHandler {
    registry: Option<Arc<PythonFunctionRegistry>>,
}

#[async_trait]
impl OperatorHandler for PythonHandler {
    async fn invoke(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        invocation.services.check_cancelled()?;
        let input = invocation
            .input
            .as_object()
            .ok_or_else(|| OperatorError::invalid("Python input must be an object"))?;
        let config: PythonConfig =
            serde_json::from_value(Value::Object(input.clone())).map_err(|_error| {
                OperatorError::invalid(format!("{} config: {error}", KIND, error = "<redacted>"))
            })?;
        config.validate()?;
        let mut request = Value::Object(input.clone());
        if let Some(resource) = &config.resource {
            request = merge_resource(request, invocation.services.resources.resolve(resource)?);
        }
        let (output, metadata) = if let Some(registry) = &self.registry {
            let metadata_scope = invocation
                .metadata
                .get("flektor.scopeKey")
                .and_then(Value::as_str);
            let host_context = invocation
                .services
                .host_context
                .as_ref()
                .and_then(|context| context.downcast_ref::<ConnectorHostContext>())
                .ok_or_else(Self::reservation_unavailable)?;
            let scope_key = host_context.scope_key();
            if metadata_scope.is_some_and(|metadata_scope| metadata_scope != scope_key) {
                return Err(OperatorError::new(
                    "EXTERNAL_POLICY_DENIED",
                    "Python invocation scope does not match the Host context",
                ));
            }
            let function = registry.resolve(scope_key, &config.function_id)?;
            let reservation_provider = host_context
                .reservation_provider()
                .ok_or_else(Self::reservation_unavailable)?;
            let reservation = reservation_provider.acquire("python", "python", 1).await?;
            let execution = Arc::clone(&function.pool)
                .execute_json(
                    Arc::clone(&function.module_bytes),
                    request,
                    function.export.clone(),
                    function.limits.clone(),
                    Arc::clone(&invocation.services.cancellation),
                    invocation.services.deadline,
                )
                .await;
            reservation.release().await?;
            let output = execution.map_err(|error| Self::map_wasm_error(&error))?;
            if !output.is_object() {
                return Err(OperatorError::new(
                    "PYTHON_OUTPUT_SCHEMA_INVALID",
                    "Python function output must be a JSON object",
                ));
            }
            let metadata = [
                ("connector".into(), Value::String(OWNER.into())),
                (
                    "functionId".into(),
                    Value::String(function.function_id.clone()),
                ),
                (
                    "moduleDigest".into(),
                    Value::String(function.module_digest.clone()),
                ),
                (
                    "abiVersion".into(),
                    Value::String("flektor.python.abi/v1".into()),
                ),
            ]
            .into_iter()
            .collect();
            (output, metadata)
        } else {
            let output = invocation
                .services
                .capabilities
                .invoke_required(&capability_requirement(), request)
                .await?;
            (
                output,
                [("connector".into(), Value::String(OWNER.into()))]
                    .into_iter()
                    .collect(),
            )
        };
        invocation.services.check_cancelled()?;
        Ok(OperatorOutput {
            output,
            metadata,
            ..Default::default()
        })
    }
}

impl PythonHandler {
    fn reservation_unavailable() -> OperatorError {
        OperatorError::new(
            "EXTERNAL_RESERVATION_UNAVAILABLE",
            "Host external execution reservation is unavailable",
        )
        .with_kind(ConnectorErrorKind::Transient)
    }

    fn map_wasm_error(error: &WasmError) -> OperatorError {
        match error {
            WasmError::Cancelled => OperatorError::cancelled(),
            WasmError::Timeout => OperatorError::new(
                "EXTERNAL_TIMEOUT",
                "Python function exceeded its execution deadline",
            )
            .with_kind(ConnectorErrorKind::Timeout),
            WasmError::SecurityViolation(_) => OperatorError::new(
                "EXTERNAL_LIMIT_EXCEEDED",
                "Python function exceeded a configured execution limit",
            )
            .with_kind(ConnectorErrorKind::Transient),
            WasmError::Compile(_) | WasmError::MissingExport(_) => OperatorError::new(
                "PYTHON_WASM_ABI_INVALID",
                "registered Python module does not satisfy the configured ABI",
            ),
            WasmError::WasmTrap(_) => OperatorError::new(
                "PYTHON_WASM_EXECUTION_FAILED",
                "registered Python function failed during execution",
            ),
        }
    }
}

fn merge_resource(mut request: Value, resource: Value) -> Value {
    if let (Value::Object(request), Value::Object(resource)) = (&mut request, resource) {
        for (key, value) in resource {
            request.entry(key).or_insert(value);
        }
    }
    request
}

pub struct PythonProvider {
    registry: Option<Arc<PythonFunctionRegistry>>,
}

impl PythonProvider {
    pub fn registration() -> OperatorRegistration {
        registration(None)
    }

    pub fn package() -> StaticConnectorPackage {
        package(None)
    }

    pub fn from_profile(profile: Value) -> Result<Self, OperatorError> {
        let profile =
            serde_json::from_value::<PythonProviderProfile>(profile).map_err(|_error| {
                OperatorError::new(
                    "PYTHON_FUNCTION_REGISTRY_INVALID",
                    "Python function profile is invalid",
                )
            })?;
        Ok(Self {
            registry: Some(Arc::new(profile.build()?)),
        })
    }

    pub fn configured_package(profile: Value) -> Result<StaticConnectorPackage, OperatorError> {
        Ok(Self::from_profile(profile)?.configured_package_inner())
    }

    fn configured_package_inner(self) -> StaticConnectorPackage {
        package(self.registry)
    }
}

fn registration(registry: Option<Arc<PythonFunctionRegistry>>) -> OperatorRegistration {
    let mut descriptor = descriptor();
    if registry.is_some() {
        descriptor.capabilities.clear();
        descriptor.capability_requirements.clear();
        descriptor
            .required_ports
            .push("external_execution_reservation".into());
        descriptor.description =
            "Executes Host-registered JSON functions with the versioned Wasm ABI.".into();
    }
    OperatorRegistration::new(descriptor, Arc::new(PythonHandler { registry }))
        .with_validator(Arc::new(validator))
}

fn package(registry: Option<Arc<PythonFunctionRegistry>>) -> StaticConnectorPackage {
    StaticConnectorPackage::from_registrations_with_manifest(
        manifest(),
        vec![registration(registry)],
        Arc::new(validator),
    )
}

#[cfg(test)]
mod tests {

    use super::PythonHandler;
    use crate::provider_python::PythonProvider;
    use crate::provider_python::provider::{OWNER, package};
    use crate::provider_python::wasm::IDENTITY_ABI_MODULE;
    use async_trait::async_trait;
    use flektor_plugin_sdk::ConnectorPackage;
    use flektor_plugin_sdk::{
        ConnectorHostContext, Invocation, InvocationReservation, InvocationReservationProvider,
        OperatorError, OperatorHandler, sha256_hex,
    };
    use serde_json::json;
    use std::env::temp_dir as EnvTempDir;
    use std::fs;
    use std::path::PathBuf;
    use std::process::id as ProcessId;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn provider_package_exposes_one_python_operation() {
        let package = package(None);

        assert!(package.validate().is_ok());
        assert_eq!(package.operators().len(), 1);
        assert_eq!(package.manifest().package_id, OWNER);
    }

    #[test]
    fn configured_wasm_profile_rejects_empty_registration() {
        // Arrange
        let profile = serde_json::json!({
            "contractVersion": "1.0.0",
            "abiVersion": "flektor.python.abi/v1",
            "moduleRoot": "/missing",
            "functions": []
        });

        // Act
        let result = PythonProvider::from_profile(profile);

        // Assert
        let error = result.err().expect("empty registration rejected");
        assert_eq!(error.code, "PYTHON_FUNCTION_REGISTRY_INVALID");
    }

    struct ReservationCounts {
        acquired: AtomicUsize,
        released: AtomicUsize,
    }

    struct CountingReservationProvider(Arc<ReservationCounts>);

    struct CountingReservation(Arc<ReservationCounts>);

    #[async_trait]
    impl InvocationReservationProvider for CountingReservationProvider {
        async fn acquire(
            &self,
            connector: &str,
            resource_scope: &str,
            max_concurrent: u32,
        ) -> Result<Box<dyn InvocationReservation>, OperatorError> {
            assert_eq!(connector, "python");
            assert_eq!(resource_scope, "python");
            assert_eq!(max_concurrent, 1);
            self.0.acquired.fetch_add(1, Ordering::Relaxed);
            Ok(Box::new(CountingReservation(Arc::clone(&self.0))))
        }
    }

    #[async_trait]
    impl InvocationReservation for CountingReservation {
        async fn release(self: Box<Self>) -> Result<(), OperatorError> {
            self.0.released.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }

        async fn retain_on_uncertain(self: Box<Self>) -> Result<(), OperatorError> {
            drop(self);
            Ok(())
        }
    }

    struct TestModuleDirectory(PathBuf);

    impl TestModuleDirectory {
        fn new() -> Self {
            static NEXT_DIRECTORY: AtomicUsize = AtomicUsize::new(0);
            let path = EnvTempDir().join(format!(
                "flektor-python-handler-{}-{}",
                ProcessId(),
                NEXT_DIRECTORY.fetch_add(1, Ordering::Relaxed)
            ));
            let _ = fs::remove_dir_all(&path);
            fs::create_dir_all(&path).expect("module directory");
            fs::write(path.join("identity.wasm"), IDENTITY_ABI_MODULE).expect("module fixture");
            Self(path)
        }

        fn profile(&self, fuel: Option<u64>) -> serde_json::Value {
            let mut function = json!({
                "scopeKey": "org/project/prod",
                "functionId": "identity",
                "modulePath": "identity.wasm",
                "moduleDigest": format!(
                    "sha256:{}",
                    sha256_hex(IDENTITY_ABI_MODULE)
                ),
                "export": "run"
            });
            if let Some(fuel) = fuel {
                function["limits"]["fuelPerExecution"] = json!(fuel);
            }
            json!({
                "contractVersion": "1.0.0",
                "abiVersion": "flektor.python.abi/v1",
                "moduleRoot": self.0,
                "functions": [function]
            })
        }
    }

    impl Drop for TestModuleDirectory {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn invocation(reservations: Arc<ReservationCounts>) -> Invocation {
        let mut invocation = Invocation {
            input: json!({"functionId": "identity", "context": {"answer": 42}}),
            ..Invocation::default()
        };
        invocation
            .metadata
            .insert("flektor.scopeKey".into(), json!("org/project/prod"));
        invocation.services.host_context = Some(Arc::new(ConnectorHostContext::new(
            "org/project/prod",
            Some(Arc::new(CountingReservationProvider(reservations))),
        )));
        invocation
    }

    #[tokio::test]
    async fn handler_runs_registered_wasm_and_releases_reservation() {
        // Arrange
        let directory = TestModuleDirectory::new();
        let provider = PythonProvider::from_profile(directory.profile(None)).expect("registry");
        let handler = PythonHandler {
            registry: provider.registry,
        };
        let reservations = Arc::new(ReservationCounts {
            acquired: AtomicUsize::new(0),
            released: AtomicUsize::new(0),
        });
        let invocation = invocation(Arc::clone(&reservations));

        // Act
        let output = handler
            .invoke(invocation)
            .await
            .expect("registered function");

        // Assert
        assert_eq!(output.output["context"]["answer"], 42);
        assert_eq!(output.metadata["abiVersion"], "flektor.python.abi/v1");
        assert_eq!(reservations.acquired.load(Ordering::Relaxed), 1);
        assert_eq!(reservations.released.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn handler_releases_reservation_after_fuel_exhaustion() {
        // Arrange
        let directory = TestModuleDirectory::new();
        let provider = PythonProvider::from_profile(directory.profile(Some(1))).expect("registry");
        let handler = PythonHandler {
            registry: provider.registry,
        };
        let reservations = Arc::new(ReservationCounts {
            acquired: AtomicUsize::new(0),
            released: AtomicUsize::new(0),
        });
        let invocation = invocation(Arc::clone(&reservations));

        // Act
        let error = handler
            .invoke(invocation)
            .await
            .expect_err("fuel exhausted");

        // Assert
        assert_eq!(error.code, "EXTERNAL_TIMEOUT");
        assert_eq!(reservations.acquired.load(Ordering::Relaxed), 1);
        assert_eq!(reservations.released.load(Ordering::Relaxed), 1);
    }
}
