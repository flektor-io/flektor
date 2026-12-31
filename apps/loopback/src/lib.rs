//! Private, opt-in loopback host ABI.
//!
//! This ABI is intentionally separate from `flektor-sdk`'s shared-core ABI. Every returned
//! buffer is owned by the caller after `*_endpoint`/`*_token` and must be released with
//! `flektor_loopback_host_buffer_free`. Handles are opaque and must be released with
//! `flektor_loopback_host_free`. Pointers may be null only where documented below; strings are
//! UTF-8; calls are thread-safe at the handle boundary; `stop` is idempotent. Rust panics are
//! contained at every exported entry point and become a non-zero status plus an error buffer.

#[cfg(feature = "service")]
use crate::bundled_connectors::BundledConnector;
#[cfg(feature = "service")]
use crate::connector_profile::FirstPartyProviders;
#[cfg(feature = "graph-code")]
use async_trait::async_trait;
use chrono::Utc;
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::error::{ErrorPhase, FlektorError};
use flektor_contracts::port_bridge::PortBridgeTransport;
#[cfg(feature = "graph-code")]
use flektor_contracts::ports::{
    ActivationIntent, DURABLE_ACTIVATION_PORT_NAME, DurableActivationConnectorKey,
    WorkerActivationPort, WorkerActivationResult,
};
use flektor_contracts::ports::{AdminRole, EgressAuthorizer, EgressPolicyControlPort, ScopeGrant};
#[cfg(feature = "components")]
use flektor_host::plugin_host::ActivatedPluginSet;
use flektor_host::plugin_manager::ComponentBootstrapOptions;
#[cfg(feature = "graph-code")]
use flektor_host::protocol_impl::WorkerActivationBroker;
use flektor_host::protocol_impl::embedded_host::ScopedControlCredential;
use flektor_host::protocol_impl::port_bridge::{ConnectPortBridgeClient, JsonPortBridgeClient};
use flektor_host::protocol_impl::{CONTRACT_VERSION, SystemEgressResolver};
use flektor_host::protocol_impl::{
    EmbeddedControlHost, EmbeddedControlOptions, ResultReservationWindow, ServerTransportLimits,
};
#[cfg(feature = "secret-env")]
use flektor_runtime::operational_limits::CloseTimeout;
#[cfg(not(feature = "service"))]
use flektor_sdk::PolicyEgressAuthorizer;
use flektor_sdk::Scope;
#[cfg(feature = "service")]
use flektor_sdk::SwappableEgressAuthorizer;
#[cfg(feature = "graph-code")]
use flektor_sdk::code::host;
#[cfg(feature = "graph-code")]
use flektor_sdk::code::host::CodeWorkerRegistry;
use flektor_sdk::host::native::{
    HostAdminServerOptions, HostServer, HostServerOptions, SecretRefreshResource,
};
use flektor_sdk::host::{
    CapacityFinding, HostDurabilityOptions, HostProfile, HostProfileSelection, OtlpExportProfile,
    OtlpSignalKind, PortBridgeProtocol,
};
use flektor_sdk::runtime::RuntimeBuilder;
use flektor_sdk::runtime::{RemoteAuxiliaryPort, RemotePortBridgeConfig, RuntimeProfile};
use rand::random;
use serde::Deserialize;
use serde_json::Value;
use std::collections::HashMap;
use std::fmt::{self, Formatter};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, SyncSender, sync_channel};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::{self, JoinHandle};
use std::time::Duration;
#[cfg(all(feature = "alloc-jemalloc", target_os = "linux"))]
use tikv_jemallocator::Jemalloc;
use tokio::runtime::Builder;
use tokio::runtime::Handle as TokioRuntimeHandle;
use tokio::sync::{oneshot, watch};
use tokio::time::Instant as TokioInstant;
use tokio::time::timeout;

// A private native Host owns its allocator; Linux service artifacts share this choice.
#[cfg(all(feature = "alloc-jemalloc", target_os = "linux"))]
#[global_allocator]
static GLOBAL_ALLOCATOR: Jemalloc = Jemalloc;

pub const FLEKTOR_LOOPBACK_HOST_ABI_VERSION: u32 = 2;
pub const FLEKTOR_LOOPBACK_HOST_ABI_MINOR: u32 = 4;
pub const FLEKTOR_CORE_BRIDGE_ID: &str = "flektor.core-bridge";
mod admin;
#[cfg(feature = "service")]
mod bundled_connectors;
mod config;
#[cfg(feature = "conformance")]
pub mod conformance;
mod connector_profile;
mod host_operators;
#[cfg(feature = "service")]
mod otlp;
use host_operators::parse_host_operators;
mod process_host;
pub use process_host::run_process_host;
#[allow(unsafe_code)]
mod ffi;
pub use ffi::{
    BridgeFailure, BridgeInfo, BridgeSession, FlektorLoopbackBuffer, FlektorLoopbackHost,
    flektor_loopback_host_abi_version, flektor_loopback_host_admin_endpoint,
    flektor_loopback_host_admin_token, flektor_loopback_host_buffer_free,
    flektor_loopback_host_cancel_start, flektor_loopback_host_endpoint, flektor_loopback_host_free,
    flektor_loopback_host_info, flektor_loopback_host_start, flektor_loopback_host_stop,
    flektor_loopback_host_token, flektor_loopback_host_workflow_circuit_breaker,
    flektor_loopback_process_host_run,
};
#[cfg(feature = "test-session")]
pub use ffi::{
    FlektorTestSession, flektor_loopback_test_session_create,
    flektor_loopback_test_session_dispatch, flektor_loopback_test_session_free,
};
const MAX_OPTIONS_BYTES: usize = 64 * 1024;
const STATUS_OK: i32 = 0;
const STATUS_INVALID_ARGUMENT: i32 = 1;
const STATUS_START_FAILED: i32 = 2;
const STATUS_STOP_FAILED: i32 = 3;
const STATUS_PANIC: i32 = 4;
const STATUS_TIMEOUT: i32 = 5;
#[cfg(test)]
const DEFAULT_STOP_DEADLINE_MS: u64 = 30_000;
const MAX_STOP_DEADLINE_MS: u64 = 300_000;
/// Stack size used by native Host threads, including conformance hosts.
pub const HOST_THREAD_STACK_BYTES: usize = 64 * 1024 * 1024;
const MAX_CONCURRENT_HOSTS: usize = 4;
const DEFAULT_STARTUP_TIMEOUT_MS: u64 = 30_000;
const MAX_STARTUP_TIMEOUT_MS: u64 = 300_000;

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "lowercase")]
enum NativeRuntimeProfile {
    #[default]
    Runtime,
    Service,
}

static STARTUP_CANCELLATIONS: OnceLock<Mutex<HashMap<String, watch::Sender<bool>>>> =
    OnceLock::new();
static ACTIVE_HOSTS: ActiveHostCounter = ActiveHostCounter::new();

#[cfg(feature = "graph-code")]
#[derive(Default)]
struct DeferredWorkerActivationPort {
    broker: OnceLock<Arc<WorkerActivationBroker>>,
}

#[cfg(feature = "graph-code")]
impl DeferredWorkerActivationPort {
    fn bind(&self, broker: Arc<WorkerActivationBroker>) -> Result<(), String> {
        self.broker
            .set(broker)
            .map_err(|_| "worker activation broker was already bound".to_owned())
    }
}

#[cfg(feature = "graph-code")]
#[async_trait]
impl WorkerActivationPort for DeferredWorkerActivationPort {
    async fn activate(
        &self,
        intent: ActivationIntent,
    ) -> Result<WorkerActivationResult, CoreError> {
        let broker = self
            .broker
            .get()
            .ok_or_else(|| CoreError::CapabilityUnavailable {
                capability: "Code worker activation broker".into(),
            })?;
        broker.activate(intent).await
    }
}

struct ActiveHostCounter(AtomicUsize);

impl ActiveHostCounter {
    const fn new() -> Self {
        Self(AtomicUsize::new(0))
    }

    fn reserve(&self) -> Option<ActiveHostRegistration<'_>> {
        let mut active = self.0.load(Ordering::Acquire);
        loop {
            if active >= MAX_CONCURRENT_HOSTS {
                return None;
            }
            match self.0.compare_exchange_weak(
                active,
                active + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Some(ActiveHostRegistration { counter: self }),
                Err(actual) => active = actual,
            }
        }
    }
}

struct ActiveHostRegistration<'a> {
    counter: &'a ActiveHostCounter,
}

impl Drop for ActiveHostRegistration<'_> {
    fn drop(&mut self) {
        self.counter.0.fetch_sub(1, Ordering::AcqRel);
    }
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct LoopbackOptions {
    #[serde(default)]
    native_profile: NativeRuntimeProfile,
    #[serde(default)]
    bootstrap: ComponentBootstrapOptions,
    #[serde(default)]
    egress_origins: Vec<String>,
    #[serde(default)]
    allow_private_networks: bool,
    #[serde(default)]
    token: Option<String>,
    /// Internal scope for the managed SDK session credential; never used for remote callers.
    #[serde(default)]
    managed_scope: Option<Scope>,
    /// Versioned host composition payload. The loopback ABI accepts this envelope so SDKs can
    /// evolve their typed HostOptions without adding a second native entry point.
    #[serde(default)]
    host_config: Option<Value>,
    /// Connectors that ship inside this Host and that the application selected by name.
    #[cfg(feature = "service")]
    #[serde(default)]
    bundled_connectors: Vec<BundledConnector>,
    #[cfg(not(feature = "service"))]
    #[serde(default)]
    bundled_connectors: Vec<Value>,
    #[serde(default)]
    port_bridge_endpoint: Option<String>,
    #[serde(default)]
    port_bridge_token: Option<String>,
    #[serde(default)]
    port_bridge_protocol: Option<String>,
    #[serde(default)]
    startup_timeout_ms: Option<u64>,
    #[serde(default)]
    startup_id: Option<String>,
    #[serde(default)]
    result_reservation_ms: Option<u64>,
    #[serde(default)]
    response_max_bytes: Option<u64>,
    #[serde(default)]
    error_response_max_bytes: Option<u64>,
    #[serde(default)]
    close_timeout_ms: Option<u64>,
}

impl fmt::Debug for LoopbackOptions {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LoopbackOptions")
            .field("token", &self.token.as_ref().map(|_| "<redacted>"))
            .field(
                "port_bridge_token",
                &self.port_bridge_token.as_ref().map(|_| "<redacted>"),
            )
            .field("has_host_config", &self.host_config.is_some())
            .field(
                "has_bootstrap_config",
                &(self.bootstrap != ComponentBootstrapOptions::default()),
            )
            .finish_non_exhaustive()
    }
}

struct ReadyData {
    endpoint: String,
    token: String,
    admin_endpoint: Option<String>,
    admin_token: Option<String>,
    control: Arc<EmbeddedControlHost>,
    runtime_handle: TokioRuntimeHandle,
}

struct ReadyHost {
    endpoint: String,
    token: String,
    admin_endpoint: Option<String>,
    admin_token: Option<String>,
    control: Arc<EmbeddedControlHost>,
    runtime_handle: TokioRuntimeHandle,
    stop: oneshot::Sender<()>,
    thread: JoinHandle<()>,
    close_timeout_ms: u64,
}

fn start_thread(options: LoopbackOptions) -> Result<ReadyHost, (i32, String)> {
    let active_host_registration = ACTIVE_HOSTS.reserve().ok_or((
        STATUS_INVALID_ARGUMENT,
        "maximum number of concurrent loopback Hosts reached".into(),
    ))?;
    let token = options
        .token
        .clone()
        .filter(|token| !token.is_empty())
        .unwrap_or_else(generate_token);
    let close_timeout_ms = CloseTimeout::from_optional_millis(options.close_timeout_ms)
        .map_err(|error| (STATUS_INVALID_ARGUMENT, error.to_string()))?
        .as_millis();
    let (ready_tx, ready_rx): (SyncSender<Result<ReadyData, String>>, Receiver<_>) =
        sync_channel(1);
    let (stop_tx, stop_rx) = oneshot::channel();
    let (startup_cancel_tx, mut startup_cancel_rx) = watch::channel(false);
    let startup_registration = options
        .startup_id
        .as_deref()
        .map(|id| register_startup(id, startup_cancel_tx.clone()))
        .transpose()?;
    let timeout = Duration::from_millis(
        options
            .startup_timeout_ms
            .unwrap_or(DEFAULT_STARTUP_TIMEOUT_MS),
    );
    let startup_deadline = TokioInstant::now() + timeout;
    let error_tx = ready_tx.clone();
    let startup_options = options;
    let thread = thread::Builder::new()
        // Conformance composes the full Rust Host (DataFrame capability/WASM/plugin/Data Plane providers).
        // Registration and durable execution traverse deeply nested typed documents; the
        // default platform thread stack is insufficient for that composition on macOS.
        .stack_size(HOST_THREAD_STACK_BYTES)
        .name("flektor-loopback-host".into())
        .spawn(move || {
            let _active_host_registration = active_host_registration;
            let result = catch_unwind(AssertUnwindSafe(|| {
                let runtime = Builder::new_multi_thread()
                    // Tokio uses its own threads; keep the same stack headroom as the host thread.
                    .thread_stack_size(HOST_THREAD_STACK_BYTES)
                    .enable_all()
                    .build()
                    .map_err(|error| error.to_string())?;
                runtime.block_on(async move {
                    let startup = async {
                        let (
                            control,
                            server_options,
                            transport_limits,
                            admin_options,
                            egress_control,
                            caller_identities,
                        ) = build_control(&startup_options, token.clone(), startup_deadline)
                            .await?;
                        let mut server = HostServer::from_embedded_control(control, token.clone())
                            .map_err(|error| error.to_string())?
                            .with_options(server_options)
                            .with_transport_limits(transport_limits);
                        if caller_identities {
                            server = server.with_caller_identities();
                        }
                        if let Some(admin_options) = admin_options {
                            server = server.with_admin_server(admin_options);
                        }
                        if let Some(egress_control) = egress_control {
                            server = server.with_egress_control(egress_control);
                        }
                        server.start().await.map_err(|error| error.to_string())
                    };
                    tokio::pin!(startup);
                    let started = tokio::select! {
                        biased;
                        _ = startup_cancel_rx.changed() => {
                            return Err("loopback host startup cancelled".to_owned());
                        }
                        result = &mut startup => result?,
                    };
                    ready_tx
                        .send(Ok(ReadyData {
                            endpoint: started.connect_endpoint().to_owned(),
                            token: started.token().to_owned(),
                            admin_endpoint: started.admin_endpoint().map(str::to_owned),
                            admin_token: started.admin_token().map(str::to_owned),
                            control: started.embedded_control_host(),
                            runtime_handle: TokioRuntimeHandle::current(),
                        }))
                        .map_err(|_| "loopback startup receiver dropped".to_string())?;
                    // The cancellation registry is removed as soon as readiness is returned.
                    // After that point only the owning handle may stop the Host.
                    let _ = stop_rx.await;
                    started.stop().await.map_err(|error| error.to_string())
                })
            }));
            if let Err(error) = result {
                let message = error.downcast_ref::<&str>().map_or_else(
                    || "loopback host panicked".to_owned(),
                    |value| (*value).to_owned(),
                );
                let _ = error_tx.send(Err(message));
            } else if let Ok(Err(error)) = result {
                let _ = error_tx.send(Err(error));
            }
        })
        .map_err(|error| {
            (
                STATUS_START_FAILED,
                format!("could not spawn loopback host: {error}"),
            )
        })?;
    let ready = match ready_rx.recv_timeout(timeout) {
        Ok(Ok(ready)) => ready,
        Ok(Err(error)) => {
            let _ = thread.join();
            return Err((STATUS_START_FAILED, error));
        }
        Err(RecvTimeoutError::Timeout) => {
            signal_startup_abort(&startup_cancel_tx, stop_tx);
            let _ = thread.join();
            return Err((
                STATUS_START_FAILED,
                format!("loopback host startup exceeded {} ms", timeout.as_millis()),
            ));
        }
        Err(RecvTimeoutError::Disconnected) => {
            let _ = thread.join();
            return Err((
                STATUS_START_FAILED,
                "loopback host exited before readiness".into(),
            ));
        }
    };
    drop(startup_registration);
    Ok(ReadyHost {
        endpoint: ready.endpoint,
        token: ready.token,
        admin_endpoint: ready.admin_endpoint,
        admin_token: ready.admin_token,
        control: ready.control,
        runtime_handle: ready.runtime_handle,
        stop: stop_tx,
        thread,
        close_timeout_ms,
    })
}

struct StartupRegistration(String);

impl Drop for StartupRegistration {
    fn drop(&mut self) {
        if let Some(cancellations) = STARTUP_CANCELLATIONS.get()
            && let Ok(mut cancellations) = cancellations.lock()
        {
            cancellations.remove(&self.0);
        }
    }
}

fn register_startup(
    id: &str,
    cancellation: watch::Sender<bool>,
) -> Result<StartupRegistration, (i32, String)> {
    let mut cancellations = STARTUP_CANCELLATIONS
        .get_or_init(Default::default)
        .lock()
        .map_err(|_| {
            (
                STATUS_START_FAILED,
                "startup registry is unavailable".into(),
            )
        })?;
    if cancellations.contains_key(id) {
        return Err((
            STATUS_INVALID_ARGUMENT,
            "startupId is already active".into(),
        ));
    }
    cancellations.insert(id.to_owned(), cancellation);
    Ok(StartupRegistration(id.to_owned()))
}

fn signal_startup_abort(startup_cancel_tx: &watch::Sender<bool>, stop_tx: oneshot::Sender<()>) {
    signal_startup_cancellation(startup_cancel_tx);
    // Startup may cross the readiness boundary just as the receiver times out. Wake the serving
    // phase too, so the owning thread cannot remain blocked after `join`.
    let _ = stop_tx.send(());
}

fn signal_startup_cancellation(cancellation: &watch::Sender<bool>) {
    cancellation.send_if_modified(|cancelled| {
        if *cancelled {
            false
        } else {
            *cancelled = true;
            true
        }
    });
}

pub(crate) fn cancel_startup(id: &str) -> Result<(), (i32, String)> {
    let cancellations = STARTUP_CANCELLATIONS
        .get_or_init(Default::default)
        .lock()
        .map_err(|_| {
            (
                STATUS_START_FAILED,
                "startup registry is unavailable".into(),
            )
        })?;
    if let Some(cancellation) = cancellations.get(id) {
        signal_startup_cancellation(cancellation);
    }
    Ok(())
}

async fn build_control(
    options: &LoopbackOptions,
    token: String,
    startup_deadline: TokioInstant,
) -> Result<
    (
        Arc<EmbeddedControlHost>,
        HostServerOptions,
        ServerTransportLimits,
        Option<HostAdminServerOptions>,
        Option<Arc<dyn EgressPolicyControlPort>>,
        bool,
    ),
    String,
> {
    let normalized = options
        .normalized_host_config()
        .map_err(|(_, message)| message)?;
    let service_profile = options.native_profile == NativeRuntimeProfile::Service;
    validate_native_profile_capabilities(
        service_profile,
        normalized.otlp.is_some(),
        normalized
            .connector_profile
            .as_ref()
            .is_some_and(connector_profile::requires_service_profile),
    )
    .map_err(profile_startup_error)?;
    let durability_profile = match &normalized.durability {
        HostDurabilityOptions::Stateless => HostProfile::Stateless,
        HostDurabilityOptions::Postgres { .. } => HostProfile::DurableProduction,
        _ => return Err("unsupported host durability mode".into()),
    };
    let selected_profile = normalized
        .host_profile
        .map(HostProfileSelection::validate)
        .transpose()
        .map_err(|error| error.to_string())?
        .unwrap_or(durability_profile);
    if selected_profile != durability_profile {
        return Err(profile_startup_error(CoreError::InvalidCommand {
            reason: "hostProfile does not match the selected durability backend".into(),
        }));
    }
    let caller_identity = normalized
        .configured_caller_identity()
        .await
        .map_err(profile_startup_error)?;
    let host_secrets = normalized
        .configured_secret_resolver()
        .await
        .map_err(profile_startup_error)?;
    let host_adapters = normalized
        .configured_host_adapters(host_secrets.clone())
        .await
        .map_err(profile_startup_error)?;
    let durability = normalized.durability;
    let runtime_config = normalized.runtime;
    let bridge = normalized.port_bridge;
    let host_operator_configs = normalized.host_operators;
    let host_operator_callback_only = durability.is_stateless()
        && host_operator_bridge_is_callback_only(
            host_operator_configs
                .as_deref()
                .is_some_and(|operators| !operators.is_empty()),
            options.host_config.as_ref(),
        );
    let egress_policy = normalized.egress;
    let listener = normalized.listener;
    let server_limits = normalized.server;
    let session_limits = normalized.sessions;
    let summary_export_enabled = normalized.otlp.as_ref().is_some_and(|options| {
        options.export_profile == Some(OtlpExportProfile::Summary)
            && options
                .signals
                .as_ref()
                .is_none_or(|signals| signals.contains(&OtlpSignalKind::Logs))
    });
    let mut engine_config = normalized.engine_runtime;
    #[cfg(feature = "service")]
    let metric_views = engine_config.observability.metrics.clone();
    let mut host_options_paths = normalized.host_options_paths;
    if summary_export_enabled {
        engine_config.observability.summary_events_enabled = true;
        host_options_paths.push("observability.summaryEventsEnabled");
    }
    let default_derived_config_paths = normalized.default_derived_config_paths;
    let worker_concurrency_host_option = normalized.worker_concurrency_host_option;
    let worker_concurrency_environment = normalized.worker_concurrency_environment;
    let transport_limits = normalized.transport_limits;
    let admin_config = normalized.admin;
    let engine_membership_adapter_configured = normalized.engine_membership_adapter_configured;
    let capacity_findings = normalized
        .capacity_findings
        .iter()
        .map(CapacityFinding::as_json)
        .collect();
    let conformance = runtime_config.profile == RuntimeProfile::Conformance;
    #[cfg(feature = "graph-code")]
    let activation_port = Arc::new(DeferredWorkerActivationPort::default());
    let mut builder = RuntimeBuilder::new()
        .with_config(runtime_config)
        .with_decimal_expressions(service_profile)
        .with_host_options_engine_config(
            engine_config,
            &host_options_paths,
            &default_derived_config_paths,
            worker_concurrency_host_option,
            worker_concurrency_environment,
        )
        .with_remote_engine_membership(engine_membership_adapter_configured);
    if let Some(scope) = options.managed_scope.as_ref() {
        builder = builder.with_default_organization(scope.organization.clone());
    }
    #[cfg(feature = "service")]
    if let Some(options) = normalized.otlp {
        builder = otlp::install(builder, options, metric_views, host_secrets.as_ref())
            .map_err(profile_startup_error)?;
    }
    #[cfg(feature = "graph-code")]
    let mut accepts_remote_workers = true;
    if let Some(refresh) = SecretRefreshResource::for_resolver(&host_secrets) {
        builder = builder.with_resource(Arc::new(refresh));
    }
    if let Some(adapters) = host_adapters {
        #[cfg(feature = "graph-code")]
        {
            accepts_remote_workers = adapters.profile_has_port(DURABLE_ACTIVATION_PORT_NAME);
        }
        builder = builder.with_in_process_adapters(adapters);
    }
    // A schema without the `cluster` module cannot store the activations of remote workers.
    #[cfg(feature = "graph-code")]
    if accepts_remote_workers {
        builder = builder.worker_activation_port(activation_port.clone());
    }
    #[cfg(feature = "service")]
    let (authorizer, egress_control) = {
        let authorizer = Arc::new(SwappableEgressAuthorizer::new(
            egress_policy,
            SystemEgressResolver,
        ));
        let control: Arc<dyn EgressPolicyControlPort> = authorizer.clone();
        (authorizer as Arc<dyn EgressAuthorizer>, Some(control))
    };
    #[cfg(not(feature = "service"))]
    let (authorizer, egress_control) = (
        Arc::new(PolicyEgressAuthorizer::new(
            egress_policy,
            SystemEgressResolver,
        )) as Arc<dyn EgressAuthorizer>,
        None,
    );
    builder = builder.egress_authorizer(Arc::clone(&authorizer));
    let connector_profile = normalized.connector_profile;
    let require_graph_admission = connector_profile.is_some();
    if let Some(profile) = connector_profile {
        #[cfg(feature = "secret-env")]
        {
            builder = connector_profile::install(
                builder,
                profile,
                Arc::clone(&host_secrets) as _,
                Some(Arc::clone(&authorizer)),
            )
            .map_err(profile_startup_error)?;
        }
        #[cfg(not(feature = "secret-env"))]
        {
            let _ = profile;
            return Err(profile_startup_error(CoreError::CapabilityUnavailable {
                capability: "environment secret resolver".into(),
            }));
        }
    } else if conformance {
        #[cfg(feature = "conformance")]
        {
            builder = conformance::install(builder).map_err(profile_startup_error)?;
        }
        #[cfg(not(feature = "conformance"))]
        {
            return Err(profile_startup_error(CoreError::CapabilityUnavailable {
                capability: "conformance profile".into(),
            }));
        }
    }
    // Startup owns these processes: when it fails, dropping the Host runtime ends them.
    #[cfg(feature = "components")]
    if let Some(plugins) =
        ActivatedPluginSet::start_components(&options.bootstrap, startup_deadline)
            .await
            .map_err(|error| error.to_string())?
    {
        #[cfg(feature = "service")]
        let providers = FirstPartyProviders {
            secrets: Some(Arc::clone(&host_secrets) as _),
            egress: Some(Arc::clone(&authorizer) as _),
        }
        .for_activated(&plugins)
        .map_err(profile_startup_error)?;
        #[cfg(not(feature = "service"))]
        let providers = Vec::new();
        builder = builder.with_activated_plugins(plugins, providers);
    }
    if let Some(bridge) = bridge {
        builder = RemoteBridgeEndpoint {
            endpoint: bridge.endpoint,
            token: bridge.token,
            protocol: bridge.protocol,
        }
        .install(
            builder,
            host_operator_configs,
            durability.is_stateless(),
            host_operator_callback_only,
            options.host_config.as_ref(),
            server_limits.max_request_bytes,
        )
        .await?;
    }
    let mut runtime = builder.build().await.map_err(|error| {
        if require_graph_admission {
            profile_startup_error(error)
        } else {
            error.to_string()
        }
    })?;
    #[cfg(feature = "graph-code")]
    let worker_broker;
    #[cfg(not(feature = "graph-code"))]
    let worker_broker = None;
    #[cfg(feature = "graph-code")]
    {
        let broker = if durability.is_stateless() {
            Arc::new(WorkerActivationBroker::volatile())
        } else {
            let authority = runtime
                .host()
                .ports()
                .connector::<DurableActivationConnectorKey>()
                .map_err(|_| "durable worker activation authority is unavailable".to_owned())?;
            Arc::new(WorkerActivationBroker::with_port(authority))
        };
        activation_port.bind(Arc::clone(&broker))?;
        let extension = host::workflow_extension(Arc::new(CodeWorkerRegistry::default()))
            .map_err(profile_startup_error)?;
        runtime
            .mount_workflow_extension(extension)
            .map_err(profile_startup_error)?;
        worker_broker = Some(broker);
    }
    runtime.serve().map_err(|error| error.to_string())?;
    let admin_options = admin_config
        .map(|config| {
            admin::NativeAdminServer::new(&config, token.as_str(), Utc::now())
                .map(|server| server.options)
        })
        .transpose()?;
    let result_reservation =
        ResultReservationWindow::from_optional_millis(options.result_reservation_ms)
            .map_err(|error| error.to_string())?;
    let control = EmbeddedControlHost::from_runtime_with_profile(
        token.clone(),
        runtime,
        worker_broker,
        EmbeddedControlOptions {
            require_graph_admission,
            disable_failed_attempt_input_capture: false,
            result_reservation,
            server: server_limits,
            sessions: session_limits,
            capacity_findings,
        },
        Some((selected_profile.id().to_owned(), selected_profile.version())),
    )?;
    let caller_identities = caller_identity.is_some();
    let mut credentials = Vec::new();
    if let Some(identity) = caller_identity {
        control
            .configure_control_identity_verifier(identity.verifier)
            .map_err(|_| "identity verifier could not be installed".to_owned())?;
        credentials = identity.credentials;
    }
    if let Some(scope) = options.managed_scope.as_ref() {
        let credential = ScopedControlCredential::static_token(
            token,
            vec![
                ScopeGrant {
                    organization: scope.organization.clone(),
                    project: None,
                    environment: None,
                    role: AdminRole::WorkflowUser,
                },
                ScopeGrant {
                    organization: scope.organization.clone(),
                    project: None,
                    environment: None,
                    role: AdminRole::HostAdministrator,
                },
            ],
        )
        .map_err(|_| "managed session credential is invalid".to_owned())?;
        credentials.push(credential);
    }
    if !credentials.is_empty() {
        control
            .configure_scope_credentials(credentials)
            .map_err(|_| "session credentials could not be installed".to_owned())?;
    }
    Ok((
        control,
        listener,
        transport_limits,
        admin_options,
        egress_control,
        caller_identities,
    ))
}

struct RemoteBridgeEndpoint {
    endpoint: String,
    token: Option<String>,
    protocol: PortBridgeProtocol,
}

impl RemoteBridgeEndpoint {
    async fn install(
        self,
        mut builder: RuntimeBuilder,
        host_operator_configs: Option<Vec<Value>>,
        durability_is_stateless: bool,
        host_operator_callback_only: bool,
        host_config: Option<&Value>,
        max_request_bytes: u64,
    ) -> Result<RuntimeBuilder, String> {
        let RemoteBridgeEndpoint {
            endpoint,
            token,
            protocol,
        } = self;
        let transport: Arc<dyn PortBridgeTransport> = match protocol {
            PortBridgeProtocol::Json => Arc::new(
                JsonPortBridgeClient::connect(endpoint.clone())
                    .map_err(|error| {
                        format!("JSON port bridge client construction failed: {error}")
                    })?
                    .with_max_body_bytes(max_request_bytes)
                    .with_optional_authorization(token.clone()),
            ),
            PortBridgeProtocol::Connect => Arc::new(
                ConnectPortBridgeClient::connect(endpoint.clone())
                    .map_err(|_| "port bridge client construction failed".to_owned())?
                    .with_optional_authorization(token.clone()),
            ),
            _ => return Err("unsupported port bridge protocol".into()),
        };
        for package in parse_host_operators(host_operator_configs, &Arc::clone(&transport))? {
            builder = builder.install_connector(package);
        }
        if host_operator_callback_only {
            return Ok(builder);
        }
        let auxiliary_ports = declared_auxiliary_ports(host_config);
        if !durability_is_stateless && auxiliary_ports.as_ref().is_none_or(Vec::is_empty) {
            return Ok(builder);
        }
        let capabilities = timeout(Duration::from_secs(10), transport.capabilities_detailed())
            .await
            .map_err(|_| "port bridge capability check timed out".to_owned())?
            .map_err(|_| "port bridge capabilities could not be read".to_owned())?;
        let offers = |name: &str| capabilities.iter().any(|capability| capability == name);
        if let Some(ports) = auxiliary_ports {
            if offers("expressionFunctions") {
                builder = builder.with_remote_expression_functions(Arc::clone(&transport));
            }
            if !ports.is_empty() {
                builder = builder.with_remote_auxiliary_ports(transport, ports);
            }
            return Ok(builder);
        }
        let config = RemotePortBridgeConfig::new(endpoint, 10_000)
            .with_optional_authorization(token)
            .with_deployment_registry_enabled(offers("deploymentRegistry"))
            .with_transport(transport);
        Ok(builder.with_remote_ports(config))
    }
}

fn validate_native_profile_capabilities(
    service_profile: bool,
    has_otlp: bool,
    has_service_connectors: bool,
) -> Result<(), CoreError> {
    if service_profile && !cfg!(feature = "service") {
        return Err(CoreError::CapabilityUnavailable {
            capability: "service profile".into(),
        });
    }
    if !service_profile && has_otlp {
        return Err(CoreError::CapabilityUnavailable {
            capability: "OTLP telemetry profile".into(),
        });
    }
    if !service_profile && has_service_connectors {
        return Err(CoreError::OperatorUnavailable {
            kind: "service connector profile".into(),
        });
    }
    Ok(())
}

/// The declared adapters, when every one of them works without the durable set.
///
/// The set is empty when the configuration declares no adapter. `None` means that at least one
/// adapter needs the Host to move its persistence and queues to the bridge.
fn declared_auxiliary_ports(host_config: Option<&Value>) -> Option<Vec<RemoteAuxiliaryPort>> {
    host_config
        .and_then(|config| config.get("adapters"))
        .and_then(Value::as_object)
        .map_or_else(
            || Some(Vec::new()),
            |adapters| RemoteAuxiliaryPort::from_wire_names(adapters.keys().map(String::as_str)),
        )
}

fn host_operator_bridge_is_callback_only(
    host_operators_configured: bool,
    host_config: Option<&Value>,
) -> bool {
    host_operators_configured
        && host_config.is_some_and(|config| {
            !config
                .get("adapters")
                .and_then(Value::as_object)
                .is_some_and(|adapters| !adapters.is_empty())
        })
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "Error adapters are passed directly to map_err"
)]
fn profile_startup_error(error: CoreError) -> String {
    let envelope = FlektorError::from_core(&error, ErrorPhase::Planning);
    // The existing ABI error buffer carries UTF-8; preserve the neutral envelope at this boundary.
    serde_json::to_string(&envelope).unwrap_or_else(|_| "connector profile startup failed".into())
}

/// Verifiable identity of this bridge library, returned by `flektor_loopback_host_info`.
pub(crate) fn bridge_info() -> serde_json::Value {
    let info = serde_json::json!({
        "bridge": FLEKTOR_CORE_BRIDGE_ID,
        "abiVersion": FLEKTOR_LOOPBACK_HOST_ABI_VERSION,
        "abiMinor": FLEKTOR_LOOPBACK_HOST_ABI_MINOR,
        "contractVersion": CONTRACT_VERSION,
        "profile": bridge_profile(),
        "capabilities": bridge_capabilities(),
        "sdkVersion": env!("CARGO_PKG_VERSION"),
        "hostVersion": env!("CARGO_PKG_VERSION"),
        "sourceRevision": option_env!("FLEKTOR_SOURCE_REVISION").unwrap_or("unknown"),
        "targetTriple": env!("FLEKTOR_HOST_TARGET"),
        "maxOptionsBytes": MAX_OPTIONS_BYTES,
    });
    #[cfg(feature = "service")]
    {
        let mut info = info;
        if let Some(object) = info.as_object_mut() {
            object.insert("allocator".into(), allocator_name().into());
        }
        info
    }
    #[cfg(not(feature = "service"))]
    {
        info
    }
}

#[cfg(feature = "service")]
fn allocator_name() -> &'static str {
    if cfg!(all(feature = "alloc-jemalloc", target_os = "linux")) {
        "jemalloc"
    } else {
        "system"
    }
}

fn bridge_profile() -> &'static str {
    if cfg!(all(feature = "service", feature = "test-session")) {
        "universal"
    } else if cfg!(feature = "conformance") {
        "conformance"
    } else if cfg!(feature = "test-session") {
        "testing"
    } else if cfg!(feature = "service") {
        "service"
    } else if cfg!(feature = "runtime") {
        "runtime"
    } else if cfg!(feature = "graph-code") {
        "graph-code"
    } else {
        "graph"
    }
}

fn bridge_capabilities() -> Vec<&'static str> {
    let mut capabilities = vec!["graph"];
    if cfg!(feature = "graph-code") {
        capabilities.push("code");
    }
    if cfg!(feature = "components") {
        capabilities.push("component-manager");
    }
    if cfg!(feature = "runtime") {
        capabilities.extend(["postgres", "workflow-circuit-breaker-control"]);
    }
    if cfg!(feature = "conformance") {
        capabilities.push("conformance");
    }
    if cfg!(feature = "service") {
        capabilities.extend([
            "http",
            "adapter-http-ingress",
            "cache-redis",
            "data-validation",
            "decision-table",
            "decimal",
            "telemetry-otlp",
            "adapter-audit",
            "adapter-vault",
            "adapter-oidc",
            "adapter-s3",
            "adapter-redis",
        ]);
    }
    if cfg!(feature = "kafka") {
        capabilities.push("adapter-kafka");
    }
    if cfg!(feature = "test-session") {
        capabilities.push("testing-session");
    }
    capabilities
}

fn generate_token() -> String {
    hex::encode(random::<[u8; 64]>())
}

#[cfg(test)]
#[path = "lib_tests.rs"]
mod tests;
