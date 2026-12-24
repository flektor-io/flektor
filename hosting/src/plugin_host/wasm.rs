use tokio::task::spawn_blocking as TaskSpawnBlocking;
mod configuration;
mod runner;
use configuration::run_blocking_capability;
pub use configuration::*;
pub(crate) use runner::run_wasm_component_from_env;

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::io;
use std::str;
use std::sync::atomic::{AtomicBool, Ordering};
#[cfg(test)]
use std::sync::atomic::{AtomicU64, AtomicUsize};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::plugin_runtime::WasmExecutor;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use flektor_plugin_sdk::{
    CapabilityInvoker, ConnectorErrorKind, ConnectorServices, Invocation, OperatorError,
    OperatorOutput, SecretHandleResolver,
};
use serde_json::{Map as JsonMap, Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::{OnceCell, Semaphore};
use tokio::time::timeout;
use wasmtime::component::{Component, HasSelf, Linker};
use wasmtime::{Config, Engine, Store};
use zeroize::Zeroizing;

pub mod bindings {
    #[cfg(flektor_embedded)]
    wasmtime::component::bindgen!({
        path: "wit",
        world: "extension",
        imports: { default: async },
        exports: { default: async },
    });

    #[cfg(not(flektor_embedded))]
    wasmtime::component::bindgen!({
        path: "wit",
        world: "extension",
        imports: { default: async },
        exports: { default: async },
    });
}

use bindings::flektor::node::capabilities::{HeaderValue, Host as CapabilitiesHost, HttpHeader};

pub const WIT_PACKAGE: &str = "flektor:node";
pub const WIT_VERSION: &str = "1.0.0";
pub const CLOCK: &str = "clock";
pub const SECRETS: &str = "secrets";
pub const NETWORK: &str = "network";
pub const FILESYSTEM: &str = "filesystem";
pub const HTTP_CAPABILITY_ID: &str = "flektor.http.request.v1";
const MAX_COMPONENT_COMPILE_PERMITS: usize = 4;
const MAX_HTTP_HEADERS: usize = 64;
const MAX_HTTP_HEADER_BYTES: usize = 16 * 1024;
const EPOCH_FALLBACK_MARGIN: Duration = Duration::from_millis(20);
static BLOCKING_CAPABILITY_PERMITS: OnceCell<Arc<Semaphore>> = OnceCell::const_new();

#[cfg(test)]
static ACTIVE_COMPONENT_COMPILES: AtomicUsize = AtomicUsize::new(0);
#[cfg(test)]
static MAX_ACTIVE_COMPONENT_COMPILES: AtomicUsize = AtomicUsize::new(0);

#[cfg(test)]
struct ComponentCompileGuard;

#[cfg(test)]
impl ComponentCompileGuard {
    fn enter() -> Self {
        let active = ACTIVE_COMPONENT_COMPILES.fetch_add(1, Ordering::SeqCst) + 1;
        MAX_ACTIVE_COMPONENT_COMPILES.fetch_max(active, Ordering::SeqCst);
        Self
    }
}

#[cfg(test)]
impl Drop for ComponentCompileGuard {
    fn drop(&mut self) {
        ACTIVE_COMPONENT_COMPILES.fetch_sub(1, Ordering::SeqCst);
    }
}

struct EpochTicker {
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
    #[cfg(test)]
    ticks: Arc<AtomicU64>,
}

impl EpochTicker {
    const TICK: Duration = Duration::from_millis(10);

    fn start(engine: Engine) -> io::Result<Self> {
        let stop = Arc::new(AtomicBool::new(false));
        let thread_stop = Arc::clone(&stop);
        #[cfg(test)]
        let ticks = Arc::new(AtomicU64::new(0));
        #[cfg(test)]
        let thread_ticks = Arc::clone(&ticks);
        let handle = thread::Builder::new()
            .name("flektor-wasm-epoch".into())
            .spawn(move || {
                while !thread_stop.load(Ordering::Acquire) {
                    thread::park_timeout(Self::TICK);
                    if thread_stop.load(Ordering::Acquire) {
                        break;
                    }
                    engine.increment_epoch();
                    #[cfg(test)]
                    thread_ticks.fetch_add(1, Ordering::Relaxed);
                }
            })?;
        Ok(Self {
            stop,
            handle: Some(handle),
            #[cfg(test)]
            ticks,
        })
    }

    fn deadline_ticks(timeout: Duration) -> u64 {
        let ticks = timeout.as_nanos().div_ceil(Self::TICK.as_nanos()).max(1);
        u64::try_from(ticks).unwrap_or(u64::MAX)
    }
}

impl Drop for EpochTicker {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(handle) = self.handle.take() {
            handle.thread().unpark();
            let _ = handle.join();
        }
    }
}

#[derive(Clone)]
pub struct LoadedComponent {
    manifest: WasmComponentManifest,
    component: Arc<Component>,
}

impl LoadedComponent {
    pub fn manifest(&self) -> &WasmComponentManifest {
        &self.manifest
    }

    pub fn sha256(&self) -> &str {
        &self.manifest.sha256
    }
}

pub struct ComponentHost {
    engine: Engine,
    _epoch_ticker: EpochTicker,
    limits: WasmComponentLimits,
    capability_policy: CapabilityPolicy,
    capability_bindings: CapabilityBindings,
    cache: Arc<Mutex<ComponentCache>>,
    compile_permits: Arc<Semaphore>,
    execution_permits: Arc<Semaphore>,
    cache_namespace: String,
}

struct CachedComponent {
    component: Arc<Component>,
    weight: usize,
}

struct ComponentCache {
    entries: HashMap<String, CachedComponent>,
    lru: VecDeque<String>,
    bytes: usize,
}

impl ComponentCache {
    fn cache_key(cache_namespace: &str, wasm_digest: &str, permissions_digest: &str) -> String {
        format!("{cache_namespace}:wasm={wasm_digest}:permissions={permissions_digest}")
    }

    fn new() -> Self {
        Self {
            entries: HashMap::new(),
            lru: VecDeque::new(),
            bytes: 0,
        }
    }

    fn touch(&mut self, key: &str) {
        self.lru.retain(|candidate| candidate != key);
        self.lru.push_back(key.to_owned());
    }

    fn get(&mut self, key: &str) -> Option<Arc<Component>> {
        let component = self.entries.get(key)?.component.clone();
        self.touch(key);
        Some(component)
    }

    fn insert(
        &mut self,
        key: String,
        component: Arc<Component>,
        weight: usize,
        limits: &WasmComponentLimits,
    ) {
        if weight > limits.max_cache_bytes {
            return;
        }
        if let Some(previous) = self.entries.remove(&key) {
            self.bytes = self.bytes.saturating_sub(previous.weight);
            self.lru.retain(|candidate| candidate != &key);
        }
        while self.entries.len() >= limits.max_cache_components
            || self.bytes.saturating_add(weight) > limits.max_cache_bytes
        {
            let Some(oldest) = self.lru.pop_front() else {
                break;
            };
            if let Some(removed) = self.entries.remove(&oldest) {
                self.bytes = self.bytes.saturating_sub(removed.weight);
            }
        }
        self.bytes = self.bytes.saturating_add(weight);
        self.entries
            .insert(key.clone(), CachedComponent { component, weight });
        self.lru.push_back(key);
    }
}

impl ComponentHost {
    pub fn new(limits: WasmComponentLimits) -> Result<Self, WasmComponentError> {
        Self::new_with_policy_and_bindings(
            limits,
            CapabilityPolicy::deny_all(),
            CapabilityBindings::default(),
        )
    }

    pub fn new_with_policy_and_bindings(
        limits: WasmComponentLimits,
        capability_policy: CapabilityPolicy,
        capability_bindings: CapabilityBindings,
    ) -> Result<Self, WasmComponentError> {
        limits
            .validate()
            .map_err(WasmComponentError::InvalidManifest)?;
        let mut config = Config::new();
        config
            .consume_fuel(true)
            .epoch_interruption(true)
            .wasm_component_model(true)
            .max_wasm_stack(limits.max_wasm_stack)
            .wasm_multi_memory(false);
        let engine =
            Engine::new(&config).map_err(|error| WasmComponentError::Compile(error.to_string()))?;
        let compile_config = format!(
            "component-model=1;async=1;fuel=1;epoch=1;multi-memory=0;stack={}",
            limits.max_wasm_stack
        );
        let compile_config_digest = hex::encode(Sha256::digest(compile_config.as_bytes()));
        let cache_namespace = format!(
            "wasmtime={};target={};compile={compile_config_digest}",
            env!("FLEKTOR_WASMTIME_VERSION"),
            env!("FLEKTOR_BUILD_TARGET")
        );
        let epoch_ticker = EpochTicker::start(engine.clone())
            .map_err(|error| WasmComponentError::Host(error.to_string()))?;
        let max_instances = limits.max_instances;
        Ok(Self {
            engine,
            _epoch_ticker: epoch_ticker,
            limits,
            capability_policy,
            capability_bindings,
            cache: Arc::new(Mutex::new(ComponentCache::new())),
            compile_permits: Arc::new(Semaphore::new(MAX_COMPONENT_COMPILE_PERMITS)),
            execution_permits: Arc::new(Semaphore::new(max_instances)),
            cache_namespace,
        })
    }

    pub fn limits(&self) -> &WasmComponentLimits {
        &self.limits
    }

    pub fn load(
        &self,
        bytes: &[u8],
        manifest: WasmComponentManifest,
    ) -> Result<LoadedComponent, WasmComponentError> {
        self.capability_policy
            .validates(&manifest)
            .map_err(WasmComponentError::CapabilityDenied)?;
        load_component(
            &self.engine,
            &self.limits,
            &self.cache,
            &self.cache_namespace,
            bytes,
            manifest,
        )
    }

    pub async fn load_async(
        &self,
        bytes: Vec<u8>,
        manifest: WasmComponentManifest,
    ) -> Result<LoadedComponent, WasmComponentError> {
        self.capability_policy
            .validates(&manifest)
            .map_err(WasmComponentError::CapabilityDenied)?;
        let engine = self.engine.clone();
        let limits = self.limits.clone();
        let cache = Arc::clone(&self.cache);
        let cache_namespace = self.cache_namespace.clone();
        let permit = Arc::clone(&self.compile_permits)
            .acquire_owned()
            .await
            .map_err(|_| WasmComponentError::Host("Wasm compile limiter is closed".into()))?;
        TaskSpawnBlocking(move || {
            let _permit = permit;
            load_component(&engine, &limits, &cache, &cache_namespace, &bytes, manifest)
        })
        .await
        .map_err(|_| {
            WasmComponentError::Host(format!(
                "Wasm compile task failed: {error}",
                error = "<redacted>"
            ))
        })?
    }

    pub async fn execute(
        &self,
        loaded: &LoadedComponent,
        input: impl Into<String>,
        context: InvocationContext,
    ) -> Result<String, WasmComponentError> {
        self.execute_with_posture(loaded, input, context, false)
            .await
    }

    pub async fn execute_with_posture(
        &self,
        loaded: &LoadedComponent,
        input: impl Into<String>,
        context: InvocationContext,
        hermetic: bool,
    ) -> Result<String, WasmComponentError> {
        self.execute_inner(loaded, input.into(), context, hermetic, None, None)
            .await
    }

    pub(crate) async fn execute_with_services(
        &self,
        loaded: &LoadedComponent,
        input: String,
        context: InvocationContext,
        hermetic: bool,
        services: ConnectorServices,
        organization_id: Option<String>,
    ) -> Result<String, WasmComponentError> {
        self.execute_inner(
            loaded,
            input,
            context,
            hermetic,
            Some(services),
            organization_id,
        )
        .await
    }

    async fn execute_inner(
        &self,
        loaded: &LoadedComponent,
        input: String,
        context: InvocationContext,
        hermetic: bool,
        services: Option<ConnectorServices>,
        organization_id: Option<String>,
    ) -> Result<String, WasmComponentError> {
        if input.len() > self.limits.max_input_bytes {
            return Err(WasmComponentError::InputTooLarge);
        }
        let _instance_permit = Arc::clone(&self.execution_permits)
            .try_acquire_owned()
            .map_err(|_| WasmComponentError::InstanceLimit)?;
        let execution_timeout = context
            .deadline_at
            .as_deref()
            .map(|deadline| {
                DateTime::parse_from_rfc3339(deadline)
                    .map_err(|error| WasmComponentError::InvalidDeadline(error.to_string()))
            })
            .transpose()?
            .map(|deadline| {
                deadline
                    .signed_duration_since(Utc::now())
                    .to_std()
                    .unwrap_or_default()
            })
            .map_or(self.limits.execution_timeout, |deadline| {
                self.limits.execution_timeout.min(deadline)
            });
        if execution_timeout.is_zero() {
            return Err(WasmComponentError::Timeout);
        }
        let state = HostState {
            limiter: AsyncMemoryLimiter {
                max_memory_bytes: self.limits.max_memory_bytes,
                max_table_elements: self.limits.max_table_elements(),
                memory_limit_exceeded: false,
            },
            capabilities: self.capability_bindings.clone(),
            remaining_capability_input_bytes: self.limits.max_input_bytes,
            remaining_capability_output_bytes: self.limits.max_output_bytes,
            hermetic,
            capability_invoker: services
                .as_ref()
                .map(|services| Arc::clone(&services.capabilities)),
            secret_resolver: services
                .as_ref()
                .map(|services| Arc::clone(&services.secrets)),
            secret_organization: organization_id,
            secrets: HashMap::new(),
            granted: loaded
                .manifest
                .capabilities
                .iter()
                .map(|capability| canonical_capability(capability))
                .collect(),
        };
        let mut store = Store::new(&self.engine, state);
        store.limiter_async(|state| &mut state.limiter);
        store
            .set_fuel(self.limits.fuel_per_execution)
            .map_err(|error| WasmComponentError::Host(error.to_string()))?;
        store.set_epoch_deadline(EpochTicker::deadline_ticks(execution_timeout));
        let mut linker: Linker<HostState> = Linker::new(&self.engine);
        bindings::Extension::add_to_linker::<_, HasSelf<_>>(&mut linker, |state| state)
            .map_err(|error| WasmComponentError::Host(error.to_string()))?;
        let result = timeout(
            execution_timeout.saturating_add(EPOCH_FALLBACK_MARGIN),
            async {
                let extension = bindings::Extension::instantiate_async(
                    &mut store,
                    loaded.component.as_ref(),
                    &linker,
                )
                .await
                .map_err(WasmComponentError::from)?;
                extension
                    .flektor_node_node()
                    .call_run(&mut store, &input, &context)
                    .await
                    .map_err(WasmComponentError::from)?
                    .map_err(WasmComponentError::GuestFailure)
            },
        )
        .await;
        let result = match result {
            Ok(Ok(output)) => output,
            Ok(Err(error)) => return Err(store.data().limiter.classify_error(error)),
            Err(_) => {
                return Err(WasmComponentError::Timeout);
            }
        };
        if result.len() > self.limits.max_output_bytes {
            return Err(WasmComponentError::OutputTooLarge);
        }
        Ok(result)
    }
}

fn load_component(
    engine: &Engine,
    limits: &WasmComponentLimits,
    cache: &Arc<Mutex<ComponentCache>>,
    cache_namespace: &str,
    bytes: &[u8],
    manifest: WasmComponentManifest,
) -> Result<LoadedComponent, WasmComponentError> {
    manifest
        .validate()
        .map_err(WasmComponentError::InvalidManifest)?;
    if bytes.len() > limits.max_component_bytes {
        return Err(WasmComponentError::ComponentTooLarge);
    }
    let actual = hex::encode(Sha256::digest(bytes));
    if actual != manifest.sha256.to_ascii_lowercase() {
        return Err(WasmComponentError::ChecksumMismatch);
    }
    let permissions = manifest.permissions.iter().collect::<BTreeSet<_>>();
    let permissions_digest = serde_json::to_vec(&permissions)
        .map(|permissions| hex::encode(Sha256::digest(permissions)))
        .map_err(|error| WasmComponentError::Host(error.to_string()))?;
    let cache_key = ComponentCache::cache_key(cache_namespace, &actual, &permissions_digest);
    if let Some(component) = cache
        .lock()
        .map_err(|_| WasmComponentError::Host("component cache poisoned".into()))?
        .get(&cache_key)
    {
        return Ok(LoadedComponent {
            manifest,
            component,
        });
    }

    #[cfg(test)]
    let _compile_guard = ComponentCompileGuard::enter();
    let component = Arc::new(
        Component::from_binary(engine, bytes)
            .map_err(|error| WasmComponentError::Compile(error.to_string()))?,
    );
    let mut cache = cache
        .lock()
        .map_err(|_| WasmComponentError::Host("component cache poisoned".into()))?;
    cache.insert(cache_key, Arc::clone(&component), bytes.len(), limits);
    Ok(LoadedComponent {
        manifest,
        component,
    })
}

struct HostState {
    limiter: AsyncMemoryLimiter,
    capabilities: CapabilityBindings,
    remaining_capability_input_bytes: usize,
    remaining_capability_output_bytes: usize,
    hermetic: bool,
    capability_invoker: Option<Arc<dyn CapabilityInvoker>>,
    secret_resolver: Option<Arc<dyn SecretHandleResolver>>,
    secret_organization: Option<String>,
    secrets: HashMap<String, Zeroizing<Vec<u8>>>,
    granted: BTreeSet<String>,
}

impl HostState {
    fn resolve_headers(
        headers: Vec<HttpHeader>,
        secrets: &mut HashMap<String, Zeroizing<Vec<u8>>>,
    ) -> Result<Vec<(String, String)>, String> {
        if headers.len() > MAX_HTTP_HEADERS {
            return Err("network headers exceed the configured limit".into());
        }
        let mut resolved = Vec::with_capacity(headers.len());
        let mut names = BTreeSet::new();
        for header in headers {
            let name = header.name;
            if !Self::valid_header_name(&name) || !names.insert(name.to_ascii_lowercase()) {
                return Err("network header name is invalid or duplicated".into());
            }
            let value = match header.value {
                HeaderValue::Literal(value) => value,
                HeaderValue::Secret(handle) => {
                    let secret = secrets
                        .get(&handle)
                        .ok_or_else(|| "secret handle is unavailable".to_string())?;
                    str::from_utf8(secret.as_slice())
                        .map_err(|_| "secret header is not valid UTF-8".to_string())?
                        .to_owned()
                }
            };
            if value
                .bytes()
                .any(|byte| byte == b'\r' || byte == b'\n' || byte == 0)
            {
                return Err("network header value is invalid".into());
            }
            resolved.push((name, value));
        }
        Ok(resolved)
    }

    fn valid_header_name(name: &str) -> bool {
        !name.is_empty()
            && name.bytes().all(|byte| {
                byte.is_ascii_alphanumeric()
                    || matches!(
                        byte,
                        b'!' | b'#'
                            | b'$'
                            | b'%'
                            | b'&'
                            | b'\''
                            | b'*'
                            | b'+'
                            | b'-'
                            | b'.'
                            | b'^'
                            | b'_'
                            | b'`'
                            | b'|'
                            | b'~'
                    )
            })
    }
}

impl CapabilitiesHost for HostState {
    async fn clock_now(&mut self) -> Result<String, String> {
        if !self.granted.contains(CLOCK) {
            return Err("capability `clock` is denied".into());
        }
        let value = self
            .capabilities
            .clock
            .as_ref()
            .ok_or_else(|| "capability `clock` has no host binding".to_string())?
            .now();
        if value.len() > self.remaining_capability_output_bytes {
            return Err("capability output budget exceeded".into());
        }
        self.remaining_capability_output_bytes -= value.len();
        Ok(value)
    }

    async fn secret_get(&mut self, handle: String) -> Result<String, String> {
        if !self.granted.contains(SECRETS) {
            return Err("capability `secrets` is denied".into());
        }
        if handle.len() > self.remaining_capability_input_bytes {
            return Err("capability input budget exceeded".into());
        }
        self.remaining_capability_input_bytes -= handle.len();
        let organization = self
            .secret_organization
            .as_deref()
            .filter(|organization| !organization.is_empty())
            .ok_or_else(|| "secret access is denied".to_string())?;
        let value = if let Some(resolver) = &self.secret_resolver {
            resolver
                .resolve_for_organization(organization, &handle)
                .map_err(|_| "secret handle is unavailable".to_string())?
        } else {
            let provider = self
                .capabilities
                .secrets
                .as_ref()
                .ok_or_else(|| "capability `secrets` has no host binding".to_string())?
                .clone();
            let organization = organization.to_owned();
            run_blocking_capability(move || provider.get_for_organization(&organization, &handle))
                .await?
                .into_bytes()
        };
        if value.len() > self.remaining_capability_output_bytes {
            return Err("capability output budget exceeded".into());
        }
        self.remaining_capability_output_bytes -= value.len();
        let secret_handle = uuid::Uuid::new_v4().to_string();
        self.secrets
            .insert(secret_handle.clone(), Zeroizing::new(value));
        Ok(secret_handle)
    }

    async fn network_request(
        &mut self,
        method: String,
        url: String,
        headers: Vec<HttpHeader>,
        body: String,
    ) -> Result<String, String> {
        if !self.granted.contains(&canonical_capability(NETWORK)) {
            return Err("capability `network` is denied".into());
        }
        if self.hermetic {
            return Err("capability `network` is denied for hermetic invocation".into());
        }
        let input_bytes = method
            .len()
            .saturating_add(url.len())
            .saturating_add(body.len());
        if input_bytes > self.remaining_capability_input_bytes {
            return Err("capability input budget exceeded".into());
        }
        let parsed = url::Url::parse(&url).map_err(|_| "network URL is invalid".to_string())?;
        if !matches!(parsed.scheme(), "http" | "https")
            || parsed.host_str().is_none_or(str::is_empty)
            || !parsed.username().is_empty()
            || parsed.password().is_some()
        {
            return Err("network URL is not an authorized HTTP destination".into());
        }
        let headers = Self::resolve_headers(headers, &mut self.secrets)?;
        let header_bytes = headers.iter().fold(0_usize, |total, (name, value)| {
            total.saturating_add(name.len()).saturating_add(value.len())
        });
        if headers.len() > MAX_HTTP_HEADERS || header_bytes > MAX_HTTP_HEADER_BYTES {
            return Err("network headers exceed the configured limit".into());
        }
        let input_bytes = input_bytes.saturating_add(header_bytes);
        if input_bytes > self.remaining_capability_input_bytes {
            return Err("capability input budget exceeded".into());
        }
        if let Some(invoker) = &self.capability_invoker {
            let mut encoded_headers = JsonMap::new();
            for (name, value) in headers {
                encoded_headers.insert(name, Value::String(value));
            }
            let response = invoker
                .invoke(
                    HTTP_CAPABILITY_ID,
                    json!({
                        "method": method,
                        "url": url,
                        "headers": encoded_headers,
                        "body": body,
                    }),
                )
                .await
                .map_err(|_| "host network capability failed".to_string())?;
            self.remaining_capability_input_bytes -= input_bytes;
            let value = serde_json::to_string(&response)
                .map_err(|_| "host network capability returned invalid data".to_string())?;
            if value.len() > self.remaining_capability_output_bytes {
                return Err("capability output budget exceeded".into());
            }
            self.remaining_capability_output_bytes -= value.len();
            return Ok(value);
        }
        let provider = self
            .capabilities
            .network
            .as_ref()
            .ok_or_else(|| "capability `network` has no host binding".to_string())?;
        let request_provider = Arc::clone(provider);
        let authorization_method = method.clone();
        let authorization_url = url.clone();
        let authorization_body = body.clone();
        let value = run_blocking_capability(move || {
            request_provider.authorize_with_headers(
                &authorization_method,
                &authorization_url,
                &headers,
                &authorization_body,
            )?;
            request_provider.request_with_headers(&method, &url, &headers, &body)
        })
        .await?;
        self.remaining_capability_input_bytes -= input_bytes;
        if value.len() > self.remaining_capability_output_bytes {
            return Err("capability output budget exceeded".into());
        }
        self.remaining_capability_output_bytes -= value.len();
        Ok(value)
    }

    async fn filesystem_read(&mut self, path: String) -> Result<String, String> {
        if !self.granted.contains(FILESYSTEM) {
            return Err("capability `filesystem` is denied".into());
        }
        if path.len() > self.remaining_capability_input_bytes {
            return Err("capability input budget exceeded".into());
        }
        self.remaining_capability_input_bytes -= path.len();
        let provider = self
            .capabilities
            .filesystem
            .as_ref()
            .ok_or_else(|| "capability `filesystem` has no host binding".to_string())?
            .clone();
        let value = run_blocking_capability(move || provider.read(&path)).await?;
        if value.len() > self.remaining_capability_output_bytes {
            return Err("capability output budget exceeded".into());
        }
        self.remaining_capability_output_bytes -= value.len();
        Ok(value)
    }
}

struct AsyncMemoryLimiter {
    max_memory_bytes: usize,
    max_table_elements: usize,
    memory_limit_exceeded: bool,
}

impl AsyncMemoryLimiter {
    fn classify_error(&self, error: WasmComponentError) -> WasmComponentError {
        if self.memory_limit_exceeded && matches!(error, WasmComponentError::Trap(_)) {
            return WasmComponentError::Trap("memory_limit".into());
        }
        error
    }
}

#[async_trait]
impl wasmtime::ResourceLimiterAsync for AsyncMemoryLimiter {
    async fn memory_growing(
        &mut self,
        _current: usize,
        desired: usize,
        maximum: Option<usize>,
    ) -> wasmtime::Result<bool> {
        let allowed =
            desired <= self.max_memory_bytes && maximum.is_none_or(|maximum| desired <= maximum);
        self.memory_limit_exceeded |= !allowed;
        Ok(allowed)
    }

    async fn table_growing(
        &mut self,
        _current: usize,
        desired: usize,
        maximum: Option<usize>,
    ) -> wasmtime::Result<bool> {
        Ok(desired <= self.max_table_elements && maximum.is_none_or(|maximum| desired <= maximum))
    }
}

pub struct ComponentExecutor {
    host: Arc<ComponentHost>,
    component: LoadedComponent,
}

impl ComponentExecutor {
    pub fn new(host: Arc<ComponentHost>, component: LoadedComponent) -> Self {
        Self { host, component }
    }

    fn map_error(error: &WasmComponentError) -> OperatorError {
        match error {
            WasmComponentError::Timeout => OperatorError::deadline_exceeded(),
            WasmComponentError::FuelExhausted => OperatorError::new(
                "FLEKTOR.WASM.FUEL_EXHAUSTED",
                "Wasm component exhausted its fuel budget",
            )
            .with_kind(ConnectorErrorKind::Terminal),
            WasmComponentError::InstanceLimit => OperatorError::new(
                "FLEKTOR.WASM.INSTANCE_LIMIT",
                "Wasm runner reached its configured instance limit",
            )
            .with_kind(ConnectorErrorKind::Transient),
            WasmComponentError::CapabilityDenied(_) => {
                OperatorError::capability_unauthorized("host")
            }
            WasmComponentError::InputTooLarge | WasmComponentError::OutputTooLarge => {
                OperatorError::new(
                    "FLEKTOR.WASM.PAYLOAD_LIMIT",
                    "Wasm payload exceeds its limit",
                )
                .with_kind(ConnectorErrorKind::Validation)
            }
            WasmComponentError::ComponentTooLarge => OperatorError::new(
                "FLEKTOR.WASM.COMPONENT_LIMIT",
                "Wasm component exceeds its configured size limit",
            )
            .with_kind(ConnectorErrorKind::Validation),
            WasmComponentError::GuestFailure(_) | WasmComponentError::Trap(_) => {
                OperatorError::new(
                    "FLEKTOR.WASM.GUEST_FAILED",
                    "Wasm component execution failed",
                )
                .with_kind(ConnectorErrorKind::Terminal)
            }
            WasmComponentError::InvalidManifest(_)
            | WasmComponentError::InvalidDeadline(_)
            | WasmComponentError::ChecksumMismatch
            | WasmComponentError::InvalidResult(_) => OperatorError::new(
                "FLEKTOR.WASM.INVALID_COMPONENT",
                "Wasm component metadata or result is invalid",
            )
            .with_kind(ConnectorErrorKind::Validation),
            WasmComponentError::Compile(_) | WasmComponentError::Host(_) => OperatorError::new(
                "FLEKTOR.WASM.RUNNER_FAILED",
                "Wasm runner could not complete the invocation",
            )
            .with_kind(ConnectorErrorKind::Transient),
        }
    }
}

#[async_trait]
impl WasmExecutor for ComponentExecutor {
    async fn execute(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        invocation.services.check_cancelled()?;
        let organization_id = invocation.organization_id().map(ToOwned::to_owned);
        let deadline_at = invocation.services.deadline.map(|deadline| {
            let remaining = deadline.saturating_duration_since(Instant::now());
            Utc::now()
                + chrono::Duration::from_std(remaining).unwrap_or_else(|_| chrono::Duration::zero())
        });
        let context = InvocationContext {
            execution_id: invocation.execution_id,
            invocation_id: invocation.invocation_id,
            workflow_id: invocation
                .metadata
                .get("workflowId")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned(),
            version: invocation
                .metadata
                .get("version")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned(),
            namespace: invocation
                .metadata
                .get("namespace")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned(),
            environment: invocation
                .metadata
                .get("environment")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned(),
            idempotency_key: invocation.idempotency_key,
            deadline_at: deadline_at.map(|deadline| deadline.to_rfc3339()),
            extension_state: serde_json::to_string(&invocation.state)
                .map_err(|error| OperatorError::invalid(error.to_string()))?,
            traceparent: invocation.traceparent,
            tracestate: invocation.tracestate,
            baggage: invocation.baggage,
            operator_kind: invocation.operation_kind,
            secret_handles: invocation.secret_handles,
        };
        let input = serde_json::to_string(&invocation.input)
            .map_err(|error| OperatorError::invalid(error.to_string()))?;
        let cancellation = Arc::clone(&invocation.services.cancellation);
        let services = invocation.services;
        let execution = self.host.execute_with_services(
            &self.component,
            input,
            context,
            invocation.hermetic,
            services,
            organization_id,
        );
        let encoded = tokio::select! {
            _ = cancellation.cancelled() => return Err(OperatorError::cancelled()),
            result = execution => result.map_err(|error| Self::map_error(&error))?,
        };
        let output = serde_json::from_str(&encoded).map_err(|error| {
            OperatorError::new("FLEKTOR.WASM.INVALID_RESULT", error.to_string())
        })?;
        Ok(OperatorOutput {
            output,
            ..Default::default()
        })
    }
}

#[cfg(test)]
mod tests;
