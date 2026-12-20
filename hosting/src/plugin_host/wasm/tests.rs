use std::collections::BTreeSet;
use std::env;
use std::fs;
use std::future::pending as FuturePending;
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};
use tokio::task::JoinSet as TaskJoinSet;

use async_trait::async_trait;
use flektor_plugin_sdk::{
    CancellationContext, CapabilityInvoker, ConnectorServices, Invocation, OperatorError,
    SecretHandleResolver,
};
use serde_json::{Value, json};
use tokio::sync::Notify;

use super::{
    ACTIVE_COMPONENT_COMPILES, CLOCK, ComponentCache, FILESYSTEM, HTTP_CAPABILITY_ID, HostState,
    MAX_ACTIVE_COMPONENT_COMPILES, MAX_COMPONENT_COMPILE_PERMITS, SECRETS,
};
use crate::plugin_host::wasm::bindings::flektor::node::capabilities::{HeaderValue, HttpHeader};
use crate::plugin_host::wasm::{
    AsyncMemoryLimiter, CapabilitiesHost, CapabilityBindings, CapabilityPolicy, ClockCapability,
    ComponentExecutor, ComponentHost, EpochTicker, FilesystemCapability, NETWORK,
    NetworkCapability, SecretCapability, WIT_PACKAGE, WIT_VERSION, WasmComponentError,
    WasmComponentLimits, WasmComponentManifest, canonical_capability,
};
use crate::plugin_runtime::WasmExecutor;
use sha2::{Digest, Sha256};
use wasmtime::ResourceLimiterAsync;
use wasmtime::{Engine, Error as WasmtimeError, Trap};

struct TestNetwork;

impl NetworkCapability for TestNetwork {
    fn authorize(&self, _method: &str, _url: &str, _body: &str) -> Result<(), String> {
        Ok(())
    }

    fn request(&self, _method: &str, _url: &str, _body: &str) -> Result<String, String> {
        Ok("response".into())
    }
}

struct TestClock;

impl ClockCapability for TestClock {
    fn now(&self) -> String {
        "2026-09-13T00:00:00Z".into()
    }
}

struct TestSecrets;

impl SecretCapability for TestSecrets {
    fn get(&self, name: &str) -> Result<String, String> {
        Ok(format!("value:{name}"))
    }

    fn get_for_organization(&self, organization: &str, name: &str) -> Result<String, String> {
        if organization == "test-org" {
            self.get(name)
        } else {
            Err("secret access is denied".into())
        }
    }
}

struct TestFilesystem;

impl FilesystemCapability for TestFilesystem {
    fn read(&self, path: &str) -> Result<String, String> {
        Ok(format!("file:{path}"))
    }
}

struct TestSecretResolver;

impl SecretHandleResolver for TestSecretResolver {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        if handle == "authorization" {
            Ok(b"Bearer secret-value".to_vec())
        } else {
            Err(OperatorError::new(
                "FLEKTOR.SECRET.UNAVAILABLE",
                "requested secret is unavailable",
            ))
        }
    }

    fn resolve_for_organization(
        &self,
        organization: &str,
        handle: &str,
    ) -> Result<Vec<u8>, OperatorError> {
        if organization == "test-org" {
            self.resolve(handle)
        } else {
            Err(OperatorError::capability_unauthorized("secret handle"))
        }
    }
}

#[derive(Default)]
struct CapturingCapabilityInvoker {
    input: Mutex<Option<Value>>,
    called: Notify,
    wait_for_cancellation: bool,
}

#[async_trait]
impl CapabilityInvoker for CapturingCapabilityInvoker {
    async fn invoke(&self, _capability: &str, input: Value) -> Result<Value, OperatorError> {
        *self.input.lock().expect("capability input lock") = Some(input);
        self.called.notify_one();
        if self.wait_for_cancellation {
            FuturePending().await
        } else {
            Ok(json!({"status": 200}))
        }
    }
}

struct WasmTestData;

impl WasmTestData {
    fn network_state(hermetic: bool) -> HostState {
        HostState {
            limiter: AsyncMemoryLimiter {
                max_memory_bytes: 1024,
                max_table_elements: 128,
                memory_limit_exceeded: false,
            },
            capabilities: CapabilityBindings::default().with_network(Arc::new(TestNetwork)),
            remaining_capability_input_bytes: 1024,
            remaining_capability_output_bytes: 1024,
            hermetic,
            capability_invoker: None,
            secret_resolver: None,
            secret_organization: None,
            secrets: Default::default(),
            granted: BTreeSet::from([canonical_capability(NETWORK)]),
        }
    }

    fn manifest(hash: &str) -> WasmComponentManifest {
        WasmComponentManifest {
            package_id: "acme.wasm".into(),
            package_version: "1.0.0".into(),
            capabilities: Vec::new(),
            permissions: Vec::new(),
            sha256: hash.into(),
            wit_package: WIT_PACKAGE.into(),
            wit_version: WIT_VERSION.into(),
        }
    }

    fn append_nonce_section(component: &[u8], nonce: u64) -> Vec<u8> {
        let name = b"flektor.benchmark";
        let mut payload = Vec::with_capacity(name.len() + 16);
        Self::append_leb128(name.len(), &mut payload);
        payload.extend_from_slice(name);
        payload.extend_from_slice(&nonce.to_le_bytes());

        let mut component_with_nonce = Vec::with_capacity(component.len() + payload.len() + 8);
        component_with_nonce.extend_from_slice(component);
        component_with_nonce.push(0);
        Self::append_leb128(payload.len(), &mut component_with_nonce);
        component_with_nonce.extend_from_slice(&payload);
        component_with_nonce
    }

    fn append_leb128(mut value: usize, output: &mut Vec<u8>) {
        loop {
            let mut byte = (value & 0x7f) as u8;
            value >>= 7;
            if value != 0 {
                byte |= 0x80;
            }
            output.push(byte);
            if value == 0 {
                return;
            }
        }
    }
}

#[test]
fn contract_identity_and_checksum_are_validated_before_compilation() {
    // Arrange
    let host = ComponentHost::new(WasmComponentLimits::default()).unwrap();
    let manifest = WasmTestData::manifest(&"a".repeat(64));

    // Act
    let result = host.load(b"not a component", manifest);

    // Assert
    assert!(matches!(result, Err(WasmComponentError::ChecksumMismatch)));
    assert_eq!(WIT_PACKAGE, "flektor:node");
    assert_eq!(WIT_VERSION, "1.0.0");
}

#[tokio::test]
async fn hermetic_wasm_network_capability_is_denied_before_host_provider() {
    // Arrange
    let mut state = WasmTestData::network_state(true);

    // Act
    let result = CapabilitiesHost::network_request(
        &mut state,
        "GET".into(),
        "https://public.example/resource".into(),
        Vec::new(),
        String::new(),
    )
    .await;

    // Assert
    assert_eq!(
        result,
        Err("capability `network` is denied for hermetic invocation".into())
    );
}

#[tokio::test]
async fn non_hermetic_wasm_network_capability_uses_host_provider() {
    // Arrange
    let mut state = WasmTestData::network_state(false);

    // Act
    let result = CapabilitiesHost::network_request(
        &mut state,
        "GET".into(),
        "https://public.example/resource".into(),
        Vec::new(),
        String::new(),
    )
    .await;

    // Assert
    assert_eq!(result, Ok("response".into()));
}

#[test]
fn manifest_limits_policy_and_bindings_cover_configuration_contracts() {
    // Arrange
    let mut valid_manifest = WasmTestData::manifest(&"a".repeat(64));
    valid_manifest.capabilities = vec!["network".into()];
    valid_manifest.permissions = vec!["network".into()];
    let mut invalid_manifest = valid_manifest.clone();
    invalid_manifest.wit_version = "2.0.0".into();
    let mut missing_permission = valid_manifest.clone();
    missing_permission.permissions.clear();
    let policy = CapabilityPolicy::allow([" NETWORK ", "clock", " "]);
    let bindings = CapabilityBindings::default()
        .with_clock(Arc::new(TestClock))
        .with_secrets(Arc::new(TestSecrets))
        .with_network(Arc::new(TestNetwork))
        .with_filesystem(Arc::new(TestFilesystem));
    let limits = WasmComponentLimits {
        execution_timeout: Duration::from_millis(17),
        ..Default::default()
    };

    // Act
    let manifest_result = valid_manifest.validate();
    let invalid_result = invalid_manifest.validate();
    let missing_permission_result = missing_permission.validate();
    let policy_result = policy.validates(&valid_manifest);
    let encoded_limits = serde_json::to_value(&limits).expect("limits JSON");
    let decoded_limits: WasmComponentLimits =
        serde_json::from_value(encoded_limits).expect("limits decode");
    let canonical_network = canonical_capability(" Network ");
    let denied_policy = CapabilityPolicy::deny_all().validates(&valid_manifest);

    // Assert
    assert!(manifest_result.is_ok());
    assert!(invalid_result.is_err());
    assert!(missing_permission_result.is_err());
    assert!(policy_result.is_ok());
    assert_eq!(canonical_network, HTTP_CAPABILITY_ID);
    assert_eq!(decoded_limits.execution_timeout, limits.execution_timeout);
    assert!(denied_policy.is_err());
    assert!(bindings.clock.is_some());
    assert!(bindings.secrets.is_some());
    assert!(bindings.network.is_some());
    assert!(bindings.filesystem.is_some());
}

#[test]
fn limits_reject_each_zero_boundary_and_timeout() {
    // Arrange
    let mut limits = WasmComponentLimits::default();
    let mut invalid_limits = Vec::new();
    let updates: [fn(&mut WasmComponentLimits); 8] = [
        |value: &mut WasmComponentLimits| value.max_memory_bytes = 0,
        |value: &mut WasmComponentLimits| value.fuel_per_execution = 0,
        |value: &mut WasmComponentLimits| value.max_component_bytes = 0,
        |value: &mut WasmComponentLimits| value.max_input_bytes = 0,
        |value: &mut WasmComponentLimits| value.max_output_bytes = 0,
        |value: &mut WasmComponentLimits| value.max_wasm_stack = 0,
        |value: &mut WasmComponentLimits| value.max_cache_components = 0,
        |value: &mut WasmComponentLimits| value.max_cache_bytes = 0,
    ];
    for update in updates {
        let mut candidate = limits.clone();
        update(&mut candidate);
        invalid_limits.push(candidate);
    }
    limits.execution_timeout = Duration::ZERO;

    // Act
    let results = invalid_limits
        .iter()
        .map(WasmComponentLimits::validate)
        .collect::<Vec<_>>();
    let timeout_result = limits.validate();

    // Assert
    assert!(results.into_iter().all(|result| result.is_err()));
    assert!(timeout_result.is_err());
}

#[tokio::test]
async fn host_capabilities_cover_success_denial_and_budget_paths() {
    // Arrange
    let mut state = HostState {
        limiter: AsyncMemoryLimiter {
            max_memory_bytes: 1024,
            max_table_elements: 128,
            memory_limit_exceeded: false,
        },
        capabilities: CapabilityBindings::default()
            .with_clock(Arc::new(TestClock))
            .with_secrets(Arc::new(TestSecrets))
            .with_network(Arc::new(TestNetwork))
            .with_filesystem(Arc::new(TestFilesystem)),
        remaining_capability_input_bytes: 1024,
        remaining_capability_output_bytes: 1024,
        hermetic: false,
        capability_invoker: None,
        secret_resolver: None,
        secret_organization: Some("test-org".into()),
        secrets: Default::default(),
        granted: BTreeSet::from([
            CLOCK.into(),
            SECRETS.into(),
            canonical_capability(NETWORK),
            FILESYSTEM.into(),
        ]),
    };

    // Act
    let clock = CapabilitiesHost::clock_now(&mut state).await;
    let secret = CapabilitiesHost::secret_get(&mut state, "token".into()).await;
    let network = CapabilitiesHost::network_request(
        &mut state,
        "GET".into(),
        "https://public.example/resource".into(),
        Vec::new(),
        "body".into(),
    )
    .await;
    let filesystem = CapabilitiesHost::filesystem_read(&mut state, "/tmp/input".into()).await;
    let invalid_url = CapabilitiesHost::network_request(
        &mut state,
        "GET".into(),
        "file:///tmp/input".into(),
        Vec::new(),
        String::new(),
    )
    .await;
    let mut denied = WasmTestData::network_state(false);
    let denied_clock = CapabilitiesHost::clock_now(&mut denied).await;
    let mut input_limited = WasmTestData::network_state(false);
    input_limited.remaining_capability_input_bytes = 1;
    let input_result = CapabilitiesHost::network_request(
        &mut input_limited,
        "GET".into(),
        "https://public.example/resource".into(),
        Vec::new(),
        String::new(),
    )
    .await;
    let mut output_limited = WasmTestData::network_state(false);
    output_limited.remaining_capability_output_bytes = 1;
    let output_result = CapabilitiesHost::network_request(
        &mut output_limited,
        "GET".into(),
        "https://public.example/resource".into(),
        Vec::new(),
        String::new(),
    )
    .await;

    // Assert
    assert_eq!(clock, Ok("2026-09-13T00:00:00Z".into()));
    let secret_handle = secret.expect("opaque secret handle");
    assert_ne!(secret_handle, "value:token");
    assert_eq!(
        state
            .secrets
            .get(&secret_handle)
            .map(|value| value.as_slice()),
        Some(b"value:token".as_slice())
    );
    assert_eq!(network, Ok("response".into()));
    assert_eq!(filesystem, Ok("file:/tmp/input".into()));
    assert!(invalid_url.is_err());
    assert!(denied_clock.is_err());
    assert!(input_result.is_err());
    assert!(output_result.is_err());
}

#[tokio::test]
async fn wasm_secret_headers_reach_only_the_mediated_host_callback() {
    // Arrange
    let invoker = Arc::new(CapturingCapabilityInvoker::default());
    let mut state = HostState {
        limiter: AsyncMemoryLimiter {
            max_memory_bytes: 1024,
            max_table_elements: 128,
            memory_limit_exceeded: false,
        },
        capabilities: CapabilityBindings::default(),
        remaining_capability_input_bytes: 4096,
        remaining_capability_output_bytes: 4096,
        hermetic: false,
        capability_invoker: Some(invoker.clone()),
        secret_resolver: Some(Arc::new(TestSecretResolver)),
        secret_organization: Some("test-org".into()),
        secrets: Default::default(),
        granted: BTreeSet::from([SECRETS.into(), canonical_capability(NETWORK)]),
    };

    // Act
    let secret_handle = CapabilitiesHost::secret_get(&mut state, "authorization".into())
        .await
        .expect("secret handle resolves");
    let result = CapabilitiesHost::network_request(
        &mut state,
        "GET".into(),
        "https://example.test/resource".into(),
        vec![HttpHeader {
            name: "Authorization".into(),
            value: HeaderValue::Secret(secret_handle.clone()),
        }],
        String::new(),
    )
    .await;
    let request = invoker.input.lock().expect("capability input lock").clone();

    // Assert
    assert_ne!(secret_handle, "Bearer secret-value");
    assert!(result.is_ok());
    assert_eq!(
        request.expect("network callback request")["headers"]["Authorization"],
        "Bearer secret-value"
    );
}

#[tokio::test]
#[ignore = "run through scripts/tests/test_wasm_guest_fixture.sh"]
#[expect(
    clippy::disallowed_methods,
    reason = "The fixture script passes the guest component path through the environment."
)]
async fn cancellation_drops_the_guest_and_releases_its_instance_permit() {
    // Arrange
    let fixture_path: PathBuf = env::var_os("FLEKTOR_WASM_FIXTURE_COMPONENT")
        .expect("run scripts/tests/test_wasm_guest_fixture.sh")
        .into();
    let bytes = fs::read(fixture_path).expect("read Wasm component fixture");
    let limits = WasmComponentLimits {
        max_instances: 1,
        max_component_bytes: bytes.len(),
        ..WasmComponentLimits::default()
    };
    let host = Arc::new(
        ComponentHost::new_with_policy_and_bindings(
            limits,
            CapabilityPolicy::allow([NETWORK]),
            CapabilityBindings::default(),
        )
        .expect("construct component host"),
    );
    let mut manifest = WasmTestData::manifest(&hex::encode(Sha256::digest(&bytes)));
    manifest.capabilities = vec![NETWORK.into()];
    manifest.permissions = vec![NETWORK.into()];
    let component = host
        .load_async(bytes, manifest)
        .await
        .expect("load verified component");
    let invoker = Arc::new(CapturingCapabilityInvoker {
        input: Mutex::new(None),
        called: Notify::new(),
        wait_for_cancellation: true,
    });
    let cancellation = Arc::new(CancellationContext::default());
    let services = ConnectorServices {
        cancellation: Arc::clone(&cancellation),
        capabilities: invoker.clone(),
        ..ConnectorServices::default()
    };
    let mut invocation = Invocation {
        operation_kind: "ACME:CALL".into(),
        input: json!({"networkCall": true}),
        services,
        ..Invocation::default()
    };
    let executor = Arc::new(ComponentExecutor::new(Arc::clone(&host), component.clone()));

    // Act
    let executing = {
        let executor = Arc::clone(&executor);
        tokio::spawn(async move { executor.execute(invocation).await })
    };
    invoker.called.notified().await;
    cancellation.cancel();
    let cancelled = executing.await.expect("cancelled invocation task joins");
    invocation = Invocation {
        operation_kind: "ACME:CALL".into(),
        input: json!({"value": 42}),
        ..Invocation::default()
    };
    let recovered = executor.execute(invocation).await;

    // Assert
    assert!(matches!(cancelled, Err(error) if error.code == "FLEKTOR.OPERATOR.CANCELLED"));
    assert!(recovered.is_ok());
}

#[tokio::test]
async fn limiter_and_component_host_validate_runtime_boundaries() {
    // Arrange
    let mut limiter = AsyncMemoryLimiter {
        max_memory_bytes: 1024,
        max_table_elements: 128,
        memory_limit_exceeded: false,
    };
    let host = ComponentHost::new(WasmComponentLimits::default()).expect("host");
    let valid_hash = hex::encode(Sha256::digest(b"not a component"));
    let manifest = WasmTestData::manifest(&valid_hash);
    let too_large = WasmComponentLimits {
        max_component_bytes: 1,
        ..Default::default()
    };
    let limited_host = ComponentHost::new(too_large).expect("limited host");
    let policy_host = ComponentHost::new_with_policy_and_bindings(
        WasmComponentLimits::default(),
        CapabilityPolicy::allow(["clock"]),
        CapabilityBindings::default(),
    )
    .expect("policy host");
    let mut capability_manifest = manifest.clone();
    capability_manifest.capabilities = vec!["network".into()];

    // Act
    let memory_allowed = limiter.memory_growing(0, 512, Some(1024)).await;
    let memory_denied = limiter.memory_growing(0, 2048, Some(4096)).await;
    let table_allowed = limiter.table_growing(0, 64, Some(128)).await;
    let table_denied = limiter.table_growing(0, 256, Some(512)).await;
    let compile_error = host.load(b"not a component", manifest.clone());
    let size_error = limited_host.load(b"not a component", manifest.clone());
    let policy_error = policy_host.load(b"not a component", capability_manifest);
    let async_error = host.load_async(b"not a component".to_vec(), manifest).await;
    let invalid_manifest = WasmComponentManifest {
        package_id: String::new(),
        ..WasmTestData::manifest(&valid_hash)
    };
    let invalid_result = host.load(b"x", invalid_manifest);

    // Assert
    assert!(matches!(memory_allowed, Ok(true)));
    assert!(matches!(memory_denied, Ok(false)));
    assert!(limiter.memory_limit_exceeded);
    assert!(matches!(table_allowed, Ok(true)));
    assert!(matches!(table_denied, Ok(false)));
    assert!(matches!(compile_error, Err(WasmComponentError::Compile(_))));
    assert!(matches!(
        size_error,
        Err(WasmComponentError::ComponentTooLarge)
    ));
    assert!(matches!(
        policy_error,
        Err(WasmComponentError::CapabilityDenied(_))
    ));
    assert!(matches!(async_error, Err(WasmComponentError::Compile(_))));
    assert!(matches!(
        invalid_result,
        Err(WasmComponentError::InvalidManifest(_))
    ));
}

#[tokio::test]
#[ignore = "run through scripts/tests/test_wasm_guest_fixture.sh"]
#[expect(
    clippy::disallowed_methods,
    reason = "The fixture script passes the guest component path through the environment."
)]
async fn concurrent_compilation_of_distinct_components_respects_the_permits() {
    // Arrange
    let fixture_path: PathBuf = env::var_os("FLEKTOR_WASM_FIXTURE_COMPONENT")
        .expect("run scripts/tests/test_wasm_guest_fixture.sh")
        .into();
    let fixture = fs::read(fixture_path).expect("read Wasm component fixture");
    let variants = (0..12)
        .map(|nonce| WasmTestData::append_nonce_section(&fixture, nonce))
        .collect::<Vec<_>>();
    let limits = WasmComponentLimits {
        max_cache_components: 3,
        max_cache_bytes: variants[0].len() * 3,
        ..WasmComponentLimits::default()
    };
    let host = Arc::new(ComponentHost::new(limits.clone()).expect("construct component host"));
    ACTIVE_COMPONENT_COMPILES.store(0, Ordering::SeqCst);
    MAX_ACTIVE_COMPONENT_COMPILES.store(0, Ordering::SeqCst);
    let mut tasks = TaskJoinSet::new();

    // Act
    for bytes in variants {
        let host = Arc::clone(&host);
        tasks.spawn(async move {
            let component_manifest = WasmTestData::manifest(&hex::encode(Sha256::digest(&bytes)));
            host.load_async(bytes, component_manifest).await
        });
    }
    while let Some(result) = tasks.join_next().await {
        result
            .expect("compilation task joins")
            .expect("distinct component compiles");
    }
    let cached = host.cache.lock().expect("component cache lock");
    let maximum_active = MAX_ACTIVE_COMPONENT_COMPILES.load(Ordering::SeqCst);
    let cache_entries = cached.entries.len();
    let cache_bytes = cached.bytes;

    // Assert
    assert!(maximum_active > 0);
    assert!(maximum_active <= MAX_COMPONENT_COMPILE_PERMITS);
    assert_eq!(ACTIVE_COMPONENT_COMPILES.load(Ordering::SeqCst), 0);
    assert!(cache_entries <= limits.max_cache_components);
    assert!(cache_bytes <= limits.max_cache_bytes);
}

#[test]
fn epoch_ticker_uses_rounded_deadlines_and_stops_when_dropped() {
    // Arrange
    let ticker = EpochTicker::start(Engine::default()).expect("start epoch ticker");
    let ticks = Arc::clone(&ticker.ticks);
    let deadline = Instant::now() + Duration::from_secs(1);

    // Act
    while ticks.load(Ordering::Relaxed) == 0 {
        assert!(Instant::now() < deadline, "epoch ticker did not advance");
        thread::yield_now();
    }
    drop(ticker);
    let stopped_at = ticks.load(Ordering::Relaxed);
    for _ in 0..64 {
        thread::yield_now();
    }

    // Assert
    assert_eq!(EpochTicker::deadline_ticks(Duration::from_millis(1)), 1);
    assert_eq!(EpochTicker::deadline_ticks(Duration::from_millis(20)), 2);
    assert_eq!(EpochTicker::deadline_ticks(Duration::from_millis(21)), 3);
    assert!(stopped_at > 0);
    assert_eq!(ticks.load(Ordering::Relaxed), stopped_at);
}

#[test]
fn wasmtime_fuel_epoch_memory_and_stack_traps_keep_typed_categories() {
    // Arrange
    let fuel_error: WasmtimeError = Trap::OutOfFuel.into();
    let epoch_error: WasmtimeError = Trap::Interrupt.into();
    let memory_error: WasmtimeError = Trap::MemoryOutOfBounds.into();
    let stack_error: WasmtimeError = Trap::StackOverflow.into();

    // Act
    let fuel = WasmComponentError::from(fuel_error);
    let epoch = WasmComponentError::from(epoch_error);
    let memory = WasmComponentError::from(memory_error);
    let stack = WasmComponentError::from(stack_error);

    // Assert
    assert!(matches!(fuel, WasmComponentError::FuelExhausted));
    assert!(matches!(epoch, WasmComponentError::Timeout));
    assert!(matches!(memory, WasmComponentError::Trap(category) if category == "memory_limit"));
    assert!(matches!(stack, WasmComponentError::Trap(category) if category == "stack_limit"));
}

#[test]
fn compiled_cache_key_separates_component_bytes_and_effective_permissions() {
    // Arrange
    let cache_namespace = "wasmtime=48.0.8;target=aarch64-apple-darwin;compile=abc";

    // Act
    let original = ComponentCache::cache_key(cache_namespace, "component-a", "permissions-a");
    let different_component =
        ComponentCache::cache_key(cache_namespace, "component-b", "permissions-a");
    let different_permissions =
        ComponentCache::cache_key(cache_namespace, "component-a", "permissions-b");

    // Assert
    assert_ne!(original, different_component);
    assert_ne!(original, different_permissions);
}

#[test]
fn compiled_cache_namespace_binds_toolchain_target_and_compile_configuration() {
    // Arrange
    let limits = WasmComponentLimits::default();
    let host = ComponentHost::new(limits.clone()).expect("default Wasm host");
    let expected_prefix = format!(
        "wasmtime={};target={};compile=",
        env!("FLEKTOR_WASMTIME_VERSION"),
        env!("FLEKTOR_BUILD_TARGET")
    );
    let changed_limits = WasmComponentLimits {
        max_wasm_stack: limits.max_wasm_stack + 1,
        ..limits
    };

    // Act
    let changed_host =
        ComponentHost::new(changed_limits).expect("host with a different stack limit");

    // Assert
    assert!(host.cache_namespace.starts_with(&expected_prefix));
    assert_ne!(host.cache_namespace, changed_host.cache_namespace);
}
