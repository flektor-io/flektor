//! Wasm manifest, capability, and execution-limit contracts.

use crate::plugin_host::wasm::bindings::exports::flektor::node::node::InvocationContext as WasmInvocationContext;
use crate::plugin_host::wasm::{
    BLOCKING_CAPABILITY_PERMITS, HTTP_CAPABILITY_ID, NETWORK, WIT_PACKAGE, WIT_VERSION,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::sync::Semaphore;
use tokio::task::spawn_blocking as TaskSpawnBlocking;
use wasmtime::Trap;

#[derive(Debug, Error)]
pub enum WasmComponentError {
    #[error("invalid Wasm component manifest: <redacted>")]
    InvalidManifest(String),
    #[error("Wasm component exceeds the configured size limit")]
    ComponentTooLarge,
    #[error("Wasm component checksum does not match its manifest")]
    ChecksumMismatch,
    #[error("Wasm component could not be compiled: <redacted>")]
    Compile(String),
    #[error("Wasm component execution timed out")]
    Timeout,
    #[error("Wasm invocation deadline is invalid: <redacted>")]
    InvalidDeadline(String),
    #[error("Wasm component exhausted its fuel budget")]
    FuelExhausted,
    #[error("Wasm component trapped: <redacted>")]
    Trap(String),
    #[error("Wasm component returned a guest failure: <redacted>")]
    GuestFailure(String),
    #[error("Wasm component input exceeds the configured size limit")]
    InputTooLarge,
    #[error("Wasm component output exceeds the configured size limit")]
    OutputTooLarge,
    #[error("Wasm runner reached its configured instance limit")]
    InstanceLimit,
    #[error("Wasm component returned an invalid result: <redacted>")]
    InvalidResult(String),
    #[error("Wasm component capability denied: <redacted>")]
    CapabilityDenied(String),
    #[error("Wasm component host error: <redacted>")]
    Host(String),
}

impl From<wasmtime::Error> for WasmComponentError {
    fn from(error: wasmtime::Error) -> Self {
        match error.downcast_ref::<Trap>() {
            Some(Trap::OutOfFuel) => Self::FuelExhausted,
            Some(Trap::Interrupt) => Self::Timeout,
            Some(Trap::StackOverflow) => Self::Trap("stack_limit".into()),
            Some(Trap::MemoryOutOfBounds | Trap::AllocationTooLarge) => {
                Self::Trap("memory_limit".into())
            }
            _ => Self::Trap(error.to_string().replace(['\n', '\r'], " ")),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WasmComponentManifest {
    pub package_id: String,
    pub package_version: String,
    #[serde(default)]
    pub capabilities: Vec<String>,
    #[serde(default)]
    pub permissions: Vec<String>,
    pub sha256: String,
    #[serde(default = "default_wit_package")]
    pub wit_package: String,
    #[serde(default = "default_wit_version")]
    pub wit_version: String,
}

fn default_wit_package() -> String {
    WIT_PACKAGE.into()
}

fn default_wit_version() -> String {
    WIT_VERSION.into()
}

impl WasmComponentManifest {
    pub fn validate(&self) -> Result<(), String> {
        if self.package_id.trim().is_empty() || self.package_version.trim().is_empty() {
            return Err("package identity is required".into());
        }
        if self.wit_package != WIT_PACKAGE || self.wit_version != WIT_VERSION {
            return Err(format!(
                "unsupported WIT contract {}@{}",
                self.wit_package, self.wit_version
            ));
        }
        if self.sha256.len() != 64 || !self.sha256.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err("sha256 must be a 64-character hexadecimal digest".into());
        }
        if self.capabilities.iter().any(|capability| {
            !self
                .permissions
                .iter()
                .any(|permission| permission == capability)
        }) {
            return Err("every capability must be granted by the manifest permissions".into());
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[serde(default)]
pub struct WasmComponentLimits {
    pub max_memory_bytes: usize,
    pub fuel_per_execution: u64,
    pub max_instances: usize,
    pub max_component_bytes: usize,
    pub max_input_bytes: usize,
    pub max_output_bytes: usize,
    pub max_wasm_stack: usize,
    #[serde(default = "default_max_cache_components")]
    pub max_cache_components: usize,
    #[serde(default = "default_max_cache_bytes")]
    pub max_cache_bytes: usize,
    #[serde(with = "duration_millis")]
    pub execution_timeout: Duration,
}

impl Default for WasmComponentLimits {
    fn default() -> Self {
        Self {
            max_memory_bytes: 64 * 1024 * 1024,
            fuel_per_execution: 10_000_000,
            max_instances: 8,
            max_component_bytes: 16 * 1024 * 1024,
            max_input_bytes: 2 * 1024 * 1024,
            max_output_bytes: 2 * 1024 * 1024,
            max_wasm_stack: 512 * 1024,
            max_cache_components: default_max_cache_components(),
            max_cache_bytes: default_max_cache_bytes(),
            execution_timeout: Duration::from_secs(30),
        }
    }
}

impl WasmComponentLimits {
    pub(super) fn max_table_elements(&self) -> usize {
        self.max_memory_bytes / 8
    }

    pub fn validate(&self) -> Result<(), String> {
        let values = [
            ("max_memory_bytes", self.max_memory_bytes),
            ("fuel_per_execution", self.fuel_per_execution as usize),
            ("max_instances", self.max_instances),
            ("max_component_bytes", self.max_component_bytes),
            ("max_input_bytes", self.max_input_bytes),
            ("max_output_bytes", self.max_output_bytes),
            ("max_wasm_stack", self.max_wasm_stack),
            ("max_cache_components", self.max_cache_components),
            ("max_cache_bytes", self.max_cache_bytes),
        ];
        if let Some((name, _)) = values.into_iter().find(|(_, value)| *value == 0) {
            return Err(format!("{name} must be greater than zero"));
        }
        if self.execution_timeout.is_zero() {
            return Err("execution_timeout must be greater than zero".into());
        }
        Ok(())
    }
}

fn default_max_cache_components() -> usize {
    64
}

fn default_max_cache_bytes() -> usize {
    128 * 1024 * 1024
}

mod duration_millis {
    use serde::{Deserialize, Deserializer, Serializer};
    use std::time::Duration;

    pub fn serialize<S>(value: &Duration, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_u64(value.as_millis() as u64)
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Duration, D::Error>
    where
        D: Deserializer<'de>,
    {
        Ok(Duration::from_millis(u64::deserialize(deserializer)?))
    }
}

pub trait ClockCapability: Send + Sync {
    fn now(&self) -> String;
}

pub trait SecretCapability: Send + Sync {
    fn get(&self, name: &str) -> Result<String, String>;

    fn get_for_organization(&self, organization: &str, _name: &str) -> Result<String, String> {
        if organization.is_empty() {
            return Err("secret access is denied".into());
        }
        Err("secret access is denied".into())
    }
}

pub trait NetworkCapability: Send + Sync {
    fn authorize(&self, method: &str, url: &str, body: &str) -> Result<(), String>;
    fn request(&self, method: &str, url: &str, body: &str) -> Result<String, String>;

    fn authorize_with_headers(
        &self,
        method: &str,
        url: &str,
        _headers: &[(String, String)],
        body: &str,
    ) -> Result<(), String> {
        self.authorize(method, url, body)
    }

    fn request_with_headers(
        &self,
        method: &str,
        url: &str,
        headers: &[(String, String)],
        body: &str,
    ) -> Result<String, String> {
        if headers.is_empty() {
            self.request(method, url, body)
        } else {
            Err("network provider does not support request headers".into())
        }
    }
}

pub trait FilesystemCapability: Send + Sync {
    fn read(&self, path: &str) -> Result<String, String>;
}

#[derive(Clone, Default)]
pub struct CapabilityBindings {
    pub clock: Option<Arc<dyn ClockCapability>>,
    pub secrets: Option<Arc<dyn SecretCapability>>,
    pub network: Option<Arc<dyn NetworkCapability>>,
    pub filesystem: Option<Arc<dyn FilesystemCapability>>,
}

pub(super) async fn run_blocking_capability<T, F>(operation: F) -> Result<T, String>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, String> + Send + 'static,
{
    let semaphore = BLOCKING_CAPABILITY_PERMITS
        .get_or_init(|| async { Arc::new(Semaphore::new(16)) })
        .await
        .clone();
    let permit = semaphore
        .acquire_owned()
        .await
        .map_err(|_| "blocking capability executor is closed".to_string())?;
    let result = TaskSpawnBlocking(operation).await.map_err(|_| {
        format!(
            "blocking capability task failed: {error}",
            error = "<redacted>"
        )
    })?;
    drop(permit);
    result
}

impl CapabilityBindings {
    pub fn with_clock(mut self, provider: Arc<dyn ClockCapability>) -> Self {
        self.clock = Some(provider);
        self
    }

    pub fn with_secrets(mut self, provider: Arc<dyn SecretCapability>) -> Self {
        self.secrets = Some(provider);
        self
    }

    pub fn with_network(mut self, provider: Arc<dyn NetworkCapability>) -> Self {
        self.network = Some(provider);
        self
    }

    pub fn with_filesystem(mut self, provider: Arc<dyn FilesystemCapability>) -> Self {
        self.filesystem = Some(provider);
        self
    }
}

pub fn canonical_capability(value: &str) -> String {
    let value = value.trim().to_ascii_lowercase();
    if value == NETWORK {
        HTTP_CAPABILITY_ID.into()
    } else {
        value
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CapabilityPolicy {
    #[serde(default)]
    pub allowed: BTreeSet<String>,
}

impl CapabilityPolicy {
    pub fn deny_all() -> Self {
        Self::default()
    }

    pub fn allow<I, S>(capabilities: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self {
            allowed: capabilities
                .into_iter()
                .map(Into::into)
                .map(|value: String| canonical_capability(&value))
                .filter(|value| !value.is_empty())
                .collect(),
        }
    }

    pub(super) fn validates(&self, manifest: &WasmComponentManifest) -> Result<(), String> {
        manifest
            .capabilities
            .iter()
            .find(|capability| !self.allowed.contains(&canonical_capability(capability)))
            .map_or(Ok(()), |capability| {
                Err(format!("capability `{capability}` is denied by the host"))
            })
    }
}

pub type InvocationContext = WasmInvocationContext;
