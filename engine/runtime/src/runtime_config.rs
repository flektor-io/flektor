//! Reloadable runtime configuration with atomic application and restart-pending reporting.
//!
//! [`RuntimeConfigManager`] validates every snapshot completely before applying it. Keys that the
//! [`RuntimeConfigRegistry`] marks as startup-only keep their active value on reload; a requested
//! change to them is reported through [`RuntimeConfigStatus::pending_restart`] instead of
//! rejecting the snapshot. Each exposable key also carries a [`ConfigOrigin`] updated in the same
//! write as the snapshot.

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, RwLock as StdRwLock};
use std::time::Duration;

use chrono::{DateTime, Utc};
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::Value;
#[cfg(test)]
use tokio::sync::Mutex;
use tokio::sync::{RwLock, watch};
use tokio::task::{JoinHandle, spawn};
use tokio::time::interval;

use crate::config::{DependencyConcurrencyConfig, EngineRuntimeConfig, RuntimeConfigError};
use crate::contracts::configuration::{
    DEFAULT_RUNTIME_CONFIG_POLL_INTERVAL_MS, RuntimeConfigContext, RuntimeConfigContractError,
    RuntimeConfigProvider, RuntimeConfigSnapshot, RuntimeConfigValues,
};
use crate::domain::error::CoreError;
use crate::domain::runtime::{ChangeClass, RuntimeConfigRejection};
use crate::runtime_config_registry::RuntimeConfigRegistry;
use crate::telemetry::Metrics;
use crate::worker::Orchestrator;

const OBSERVATION_CAPACITY: usize = 32;
const RETAINED_REVISION_CAPACITY: usize = 8;

#[cfg(test)]
pub(crate) static RUNTIME_CONFIG_APPLY_TEST_LOCK: Mutex<()> = Mutex::const_new(());

/// Where the effective value of a runtime configuration key came from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum ConfigOrigin {
    Default,
    #[serde(rename = "default-derived")]
    DefaultDerived,
    Option,
    HostOptions,
    File,
    Environment,
    Provider,
    Reload,
}

impl ConfigOrigin {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Default => "default",
            Self::DefaultDerived => "default-derived",
            Self::Option => "option",
            Self::HostOptions => "hostOptions",
            Self::File => "file",
            Self::Environment => "environment",
            Self::Provider => "provider",
            Self::Reload => "reload",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedConfigValue<T> {
    pub value: T,
    pub origin: ConfigOrigin,
}

pub struct ConfigValueSources<T> {
    host_options: Option<T>,
    file: Option<T>,
    environment: Option<T>,
    default: T,
    default_origin: ConfigOrigin,
}

impl<T> ConfigValueSources<T> {
    #[must_use]
    pub fn new(default: T) -> Self {
        Self {
            host_options: None,
            file: None,
            environment: None,
            default,
            default_origin: ConfigOrigin::Default,
        }
    }

    #[must_use]
    pub fn with_host_options(mut self, value: T) -> Self {
        self.host_options = Some(value);
        self
    }

    #[must_use]
    pub fn with_file(mut self, value: T) -> Self {
        self.file = Some(value);
        self
    }

    #[must_use]
    pub fn with_environment(mut self, value: T) -> Self {
        self.environment = Some(value);
        self
    }

    #[must_use]
    pub fn with_default_origin(mut self, origin: ConfigOrigin) -> Self {
        self.default_origin = origin;
        self
    }

    #[must_use]
    pub fn resolve(self) -> ResolvedConfigValue<T> {
        if let Some(value) = self.host_options {
            return ResolvedConfigValue {
                value,
                origin: ConfigOrigin::HostOptions,
            };
        }
        if let Some(value) = self.file {
            return ResolvedConfigValue {
                value,
                origin: ConfigOrigin::File,
            };
        }
        if let Some(value) = self.environment {
            return ResolvedConfigValue {
                value,
                origin: ConfigOrigin::Environment,
            };
        }
        ResolvedConfigValue {
            value: self.default,
            origin: self.default_origin,
        }
    }
}

/// One exposable key in the read-only effective configuration view.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EffectiveConfigEntry {
    pub path: String,
    pub value: Value,
    pub origin: ConfigOrigin,
    pub mutability: &'static str,
    pub pending_restart: bool,
    pub desired_value: Option<Value>,
}

/// Read-only view of the effective runtime configuration.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EffectiveConfigView {
    pub revision: String,
    pub fingerprint: String,
    pub entries: Vec<EffectiveConfigEntry>,
    pub pending_restart_paths: Vec<String>,
    pub desired_revision: Option<String>,
    pub reloads_applied: u64,
    pub reloads_rejected: u64,
    pub last_rejection: Option<RuntimeConfigRejection>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RuntimeConfigRevision {
    pub revision: String,
    pub fingerprint: String,
    pub loaded_at: Option<DateTime<Utc>>,
}

impl RuntimeConfigRevision {
    fn from_snapshot(snapshot: &RuntimeConfigSnapshot) -> Self {
        Self {
            revision: snapshot.revision.clone(),
            fingerprint: snapshot.fingerprint.clone(),
            loaded_at: snapshot.loaded_at,
        }
    }
}

/// Value-free record of an applied or rejected runtime configuration reload.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RuntimeConfigObservation {
    pub name: &'static str,
    pub revision: String,
    pub fingerprint: String,
    pub changed_key_count: usize,
    pub pending_restart_paths: Vec<String>,
    pub error_code: Option<String>,
    pub error_field: Option<String>,
    pub error_keys: Vec<String>,
}

#[derive(Clone, Debug)]
pub struct RuntimeConfigReloadOptions {
    pub enabled: bool,
    pub poll_interval: Duration,
}

impl Default for RuntimeConfigReloadOptions {
    fn default() -> Self {
        Self {
            enabled: true,
            poll_interval: Duration::from_millis(DEFAULT_RUNTIME_CONFIG_POLL_INTERVAL_MS),
        }
    }
}

/// Reload counters and restart-pending state of a [`RuntimeConfigManager`].
///
/// `pending_restart` lists, in registry order, the startup-only paths whose requested value
/// differs from the active one, and `desired_revision` names the snapshot that requested them.
/// Both clear as soon as an applied snapshot matches the active startup values again.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RuntimeConfigStatus {
    pub successful_reloads: u64,
    pub rejected_reloads: u64,
    pub unchanged_reloads: u64,
    pub apply_failed_reloads: u64,
    pub last_rejection: Option<RuntimeConfigRejection>,
    pub pending_restart: Vec<&'static str>,
    pub desired_revision: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RuntimeConfigStatusView {
    pub revision: String,
    pub fingerprint: String,
    pub loaded_at: Option<DateTime<Utc>>,
    pub desired_revision: Option<String>,
    pub pending_restart_paths: Vec<String>,
    pub dynamic_paths: Vec<String>,
    pub after_drain_paths: Vec<String>,
    pub restart_paths: Vec<String>,
    pub reloads_applied: u64,
    pub reloads_rejected: u64,
    pub apply_failed_reloads: u64,
    pub configuration_revision: u64,
    pub last_rejection: Option<RuntimeConfigRejection>,
}

impl RuntimeConfigStatus {
    fn record_rejection(&mut self, code: &str, keys: Vec<String>) {
        self.rejected_reloads += 1;
        self.last_rejection = Some(RuntimeConfigRejection::new(code, keys));
    }
}

/// Applies a fully validated effective runtime configuration to its execution owner.
pub trait RuntimeConfigApplier: Send + Sync {
    fn apply_runtime_config(&self, config: &EngineRuntimeConfig) -> Result<(), CoreError>;
}

struct NoopRuntimeConfigApplier;

impl RuntimeConfigApplier for NoopRuntimeConfigApplier {
    fn apply_runtime_config(&self, _config: &EngineRuntimeConfig) -> Result<(), CoreError> {
        Ok(())
    }
}

impl RuntimeConfigApplier for Orchestrator {
    fn apply_runtime_config(&self, config: &EngineRuntimeConfig) -> Result<(), CoreError> {
        Orchestrator::apply_runtime_config(self, config)
    }
}

#[derive(Clone, Debug)]
struct RuntimeConfigState {
    snapshot: RuntimeConfigSnapshot,
    config: EngineRuntimeConfig,
    status: RuntimeConfigStatus,
    origins: BTreeMap<String, ConfigOrigin>,
    requested_values: RuntimeConfigValues,
    observations: Vec<RuntimeConfigObservation>,
    retained_revisions: VecDeque<RuntimeConfigSnapshot>,
    configuration_revision: u64,
}

impl RuntimeConfigState {
    fn new(resolved: ResolvedSnapshot, initial: ConfigOrigin) -> Self {
        let origins = classify_origins(&resolved.snapshot.values, initial);
        let retained_revisions = VecDeque::from([resolved.snapshot.clone()]);
        Self {
            snapshot: resolved.snapshot,
            config: resolved.config,
            status: RuntimeConfigStatus::default(),
            origins,
            requested_values: resolved.requested_values,
            observations: Vec::new(),
            retained_revisions,
            configuration_revision: 0,
        }
    }

    /// Installs `resolved` with a single state update and publishes it only when the effective
    /// values changed.
    fn install(
        &mut self,
        resolved: ResolvedSnapshot,
        updates: &watch::Sender<RuntimeConfigSnapshot>,
    ) -> Result<bool, CoreError> {
        let ResolvedSnapshot {
            snapshot,
            config,
            pending_restart,
            requested_values,
        } = resolved;
        self.requested_values = requested_values;
        self.status.desired_revision =
            (!pending_restart.is_empty()).then(|| snapshot.revision.clone());
        self.status.pending_restart = pending_restart;
        if snapshot.fingerprint == self.snapshot.fingerprint {
            self.status.unchanged_reloads += 1;
            self.observe_reload_metric("unchanged");
            return Ok(false);
        }
        let next_revision = self.configuration_revision.checked_add(1).ok_or_else(|| {
            CoreError::InvalidCommand {
                reason: "runtime configuration revision is exhausted".into(),
            }
        })?;
        let changed_key_count = changed_key_count(&self.snapshot.values, &snapshot.values);
        advance_origins(&mut self.origins, &self.snapshot.values, &snapshot.values);
        self.retained_revisions.push_back(snapshot.clone());
        if self.retained_revisions.len() > RETAINED_REVISION_CAPACITY {
            self.retained_revisions.pop_front();
        }
        self.snapshot = snapshot;
        self.config = config;
        self.configuration_revision = next_revision;
        self.status.successful_reloads += 1;
        self.status.last_rejection = None;
        self.push_observation(RuntimeConfigObservation {
            name: "runtime_config.reloaded",
            revision: self.snapshot.revision.clone(),
            fingerprint: self.snapshot.fingerprint.clone(),
            changed_key_count,
            pending_restart_paths: self.pending_paths(),
            error_code: None,
            error_field: None,
            error_keys: Vec::new(),
        });
        self.observe_reload_metric("applied");
        let _ = updates.send(self.snapshot.clone());
        Ok(true)
    }

    fn reject(&mut self, code: &'static str, field: String) {
        let keys: Vec<String> = (!field.is_empty())
            .then(|| field.clone())
            .into_iter()
            .collect();
        self.status.record_rejection(code, keys.clone());
        self.push_observation(RuntimeConfigObservation {
            name: "runtime_config.rejected",
            revision: self.snapshot.revision.clone(),
            fingerprint: self.snapshot.fingerprint.clone(),
            changed_key_count: 0,
            pending_restart_paths: self.pending_paths(),
            error_code: Some(code.to_owned()),
            error_field: (!field.is_empty()).then_some(field),
            error_keys: keys,
        });
        self.observe_reload_metric("rejected");
    }

    fn reject_application(&mut self, resolved: ResolvedSnapshot) {
        let ResolvedSnapshot {
            snapshot,
            pending_restart,
            requested_values,
            ..
        } = resolved;
        let keys = self.changed_keys(&snapshot.values);
        self.requested_values = requested_values;
        self.status.pending_restart = pending_restart;
        self.status.desired_revision = Some(snapshot.revision);
        self.status.record_rejection("APPLY_FAILED", keys.clone());
        self.status.apply_failed_reloads += 1;
        self.push_observation(RuntimeConfigObservation {
            name: "runtime_config.apply_failed",
            revision: self.snapshot.revision.clone(),
            fingerprint: self.snapshot.fingerprint.clone(),
            changed_key_count: keys.len(),
            pending_restart_paths: self.pending_paths(),
            error_code: Some("APPLY_FAILED".into()),
            error_field: None,
            error_keys: keys,
        });
        self.observe_reload_metric("rejected");
    }

    fn pending_paths(&self) -> Vec<String> {
        self.status
            .pending_restart
            .iter()
            .map(|path| (*path).to_owned())
            .collect()
    }

    fn push_observation(&mut self, observation: RuntimeConfigObservation) {
        if self.observations.len() == OBSERVATION_CAPACITY {
            self.observations.remove(0);
        }
        self.observations.push(observation);
    }

    fn observe_reload_metric(&self, outcome: &str) {
        Metrics::runtime_config_reload(outcome);
        Metrics::runtime_config_pending_restart(self.status.pending_restart.len());
    }

    fn effective_config(&self) -> EffectiveConfigView {
        let entries = RuntimeConfigRegistry::keys()
            .iter()
            .filter(|key| key.exposable)
            .map(|key| {
                let path = ConfigPath(key.path);
                let pending_restart = self.status.pending_restart.contains(&key.path);
                EffectiveConfigEntry {
                    path: key.path.to_owned(),
                    value: path
                        .read(&self.snapshot.values)
                        .cloned()
                        .unwrap_or(Value::Null),
                    origin: self
                        .origins
                        .get(key.path)
                        .copied()
                        .unwrap_or(ConfigOrigin::Default),
                    mutability: key.mutability.schema_annotation(),
                    pending_restart,
                    desired_value: pending_restart.then(|| {
                        path.read(&self.requested_values)
                            .cloned()
                            .unwrap_or(Value::Null)
                    }),
                }
            })
            .collect();
        EffectiveConfigView {
            revision: self.snapshot.revision.clone(),
            fingerprint: self.snapshot.fingerprint.clone(),
            entries,
            pending_restart_paths: self.pending_paths(),
            desired_revision: self.status.desired_revision.clone(),
            reloads_applied: self.status.successful_reloads,
            reloads_rejected: self.status.rejected_reloads,
            last_rejection: self.status.last_rejection.clone(),
        }
    }

    fn status_view(&self) -> RuntimeConfigStatusView {
        RuntimeConfigStatusView {
            revision: self.snapshot.revision.clone(),
            fingerprint: self.snapshot.fingerprint.clone(),
            loaded_at: self.snapshot.loaded_at,
            desired_revision: self.status.desired_revision.clone(),
            pending_restart_paths: self.pending_paths(),
            dynamic_paths: RuntimeConfigRegistry::keys()
                .iter()
                .filter(|key| {
                    matches!(
                        key.change_class(),
                        ChangeClass::Immediate | ChangeClass::NewStarts
                    )
                })
                .map(|key| key.path.to_owned())
                .collect(),
            after_drain_paths: RuntimeConfigRegistry::keys()
                .iter()
                .filter(|key| key.change_class() == ChangeClass::AfterDrain)
                .map(|key| key.path.to_owned())
                .collect(),
            restart_paths: RuntimeConfigRegistry::keys()
                .iter()
                .filter(|key| {
                    matches!(
                        key.change_class(),
                        ChangeClass::Rolling | ChangeClass::Restart
                    )
                })
                .map(|key| key.path.to_owned())
                .collect(),
            reloads_applied: self.status.successful_reloads,
            reloads_rejected: self.status.rejected_reloads,
            apply_failed_reloads: self.status.apply_failed_reloads,
            configuration_revision: self.configuration_revision,
            last_rejection: self.status.last_rejection.clone(),
        }
    }

    fn retained_revisions(&self) -> Vec<RuntimeConfigRevision> {
        self.retained_revisions
            .iter()
            .map(RuntimeConfigRevision::from_snapshot)
            .collect()
    }

    fn revision(&self, revision: &str) -> Option<RuntimeConfigSnapshot> {
        self.retained_revisions
            .iter()
            .find(|snapshot| snapshot.revision == revision)
            .cloned()
    }

    fn changed_keys(&self, next: &RuntimeConfigValues) -> Vec<String> {
        RuntimeConfigRegistry::keys()
            .iter()
            .filter(|key| {
                let path = ConfigPath(key.path);
                path.read(&self.snapshot.values) != path.read(next)
            })
            .map(|key| key.path.to_owned())
            .collect()
    }
}

/// Effective configuration derived from a requested snapshot.
///
/// Startup-only values come from the active snapshot, so the fingerprint covers the values that
/// are actually in force; the startup-only paths whose change was deferred are kept in
/// `pending_restart`.
struct ResolvedSnapshot {
    snapshot: RuntimeConfigSnapshot,
    config: EngineRuntimeConfig,
    pending_restart: Vec<&'static str>,
    requested_values: RuntimeConfigValues,
}

impl ResolvedSnapshot {
    fn from_config(revision: &str, config: EngineRuntimeConfig) -> Result<Self, CoreError> {
        Self::validate(&config).map_err(|_error| CoreError::Message {
            message: "runtime config validation failed: <redacted>".into(),
        })?;
        let values = Self::encode(&config)?;
        let requested_values = values.clone();
        let snapshot = RuntimeConfigSnapshot::new(revision, values)
            .normalized()
            .map_err(Self::contract_error)?;
        Ok(Self {
            snapshot,
            config,
            pending_restart: Vec::new(),
            requested_values,
        })
    }

    #[expect(
        clippy::result_large_err,
        reason = "Keep the typed configuration diagnostics intact without boxing or adding allocations."
    )]
    fn resolve(
        source: RuntimeConfigSnapshot,
        active: Option<&RuntimeConfigValues>,
    ) -> Result<Self, ConfigResolutionError> {
        let source = source
            .normalized()
            .map_err(|error| ConfigResolutionError::contract(Self::contract_error(error)))?;
        let requested =
            Self::decode(&Value::Object(source.values)).map_err(ConfigResolutionError::schema)?;
        Self::validate(&requested).map_err(|error| ConfigResolutionError::validation(&error))?;
        let mut values = Self::encode(&requested)?;
        let requested_values = values.clone();
        let pending_restart = active.map_or_else(Vec::new, |active| {
            Self::keep_startup_values(&mut values, active)
        });
        let config = if pending_restart.is_empty() {
            requested
        } else {
            let effective = Self::decode(&Value::Object(values.clone()))
                .map_err(ConfigResolutionError::schema)?;
            Self::validate(&effective)
                .map_err(|error| ConfigResolutionError::validation(&error))?;
            effective
        };
        Ok(Self {
            snapshot: RuntimeConfigSnapshot::new(source.revision, values),
            config,
            pending_restart,
            requested_values,
        })
    }

    fn keep_startup_values(
        values: &mut RuntimeConfigValues,
        active: &RuntimeConfigValues,
    ) -> Vec<&'static str> {
        let mut pending_restart = Vec::new();
        for path in RuntimeConfigRegistry::startup_only().map(ConfigPath) {
            let current = path.read(active);
            if path.read(values) != current {
                path.replace(values, current.cloned());
                pending_restart.push(path.0);
            }
        }
        pending_restart
    }

    fn validate(config: &EngineRuntimeConfig) -> Result<(), RuntimeConfigError> {
        config.validate()
    }

    fn decode(values: &Value) -> Result<EngineRuntimeConfig, CoreError> {
        EngineRuntimeConfig::deserialize(values).map_err(|_error| CoreError::Message {
            message: format!(
                "runtime config schema validation failed: {error}",
                error = "<redacted>"
            ),
        })
    }

    fn encode(config: &EngineRuntimeConfig) -> Result<RuntimeConfigValues, CoreError> {
        match serde_json::to_value(config) {
            Ok(Value::Object(values)) => Ok(values),
            Ok(_) => Err(CoreError::Message {
                message: "runtime config must serialize as an object".into(),
            }),
            Err(_error) => Err(CoreError::Message {
                message: format!(
                    "runtime config serialization failed: {error}",
                    error = "<redacted>"
                ),
            }),
        }
    }

    fn contract_error(_error: RuntimeConfigContractError) -> CoreError {
        CoreError::Message {
            message: format!(
                "runtime config contract error: {error}",
                error = "<redacted>"
            ),
        }
    }
}

/// Dotted registry path inside serialized runtime configuration values.
#[derive(Clone, Copy)]
struct ConfigPath(&'static str);

impl ConfigPath {
    fn read(self, values: &RuntimeConfigValues) -> Option<&Value> {
        let mut segments = self.0.split('.');
        let root = values.get(segments.next()?)?;
        segments.try_fold(root, |current, segment| current.get(segment))
    }

    fn replace(self, values: &mut RuntimeConfigValues, value: Option<Value>) {
        let (parent, leaf) = self
            .0
            .rsplit_once('.')
            .map_or((None, self.0), |(parent, leaf)| (Some(parent), leaf));
        let target = match parent {
            None => Some(values),
            Some(parent) => {
                let mut segments = parent.split('.');
                segments
                    .next()
                    .and_then(|root| values.get_mut(root))
                    .and_then(|root| {
                        segments.try_fold(root, |current, segment| current.get_mut(segment))
                    })
                    .and_then(Value::as_object_mut)
            }
        };
        if let Some(target) = target {
            match value {
                Some(value) => {
                    target.insert(leaf.to_owned(), value);
                }
                None => {
                    target.remove(leaf);
                }
            }
        }
    }
}

fn default_values() -> RuntimeConfigValues {
    let Ok(encoded) = ResolvedSnapshot::encode(&EngineRuntimeConfig::default()) else {
        return RuntimeConfigValues::new();
    };
    RuntimeConfigSnapshot::new("default", encoded)
        .normalized()
        .map(|snapshot| snapshot.values)
        .unwrap_or_default()
}

fn classify_origins(
    values: &RuntimeConfigValues,
    different: ConfigOrigin,
) -> BTreeMap<String, ConfigOrigin> {
    let defaults = default_values();
    RuntimeConfigRegistry::keys()
        .iter()
        .map(|key| {
            let path = ConfigPath(key.path);
            let origin = if path.read(values) == path.read(&defaults) {
                ConfigOrigin::Default
            } else {
                different
            };
            (key.path.to_owned(), origin)
        })
        .collect()
}

fn advance_origins(
    origins: &mut BTreeMap<String, ConfigOrigin>,
    previous: &RuntimeConfigValues,
    next: &RuntimeConfigValues,
) {
    for key in RuntimeConfigRegistry::keys() {
        let path = ConfigPath(key.path);
        if path.read(previous) != path.read(next) {
            origins.insert(key.path.to_owned(), ConfigOrigin::Reload);
        }
    }
}

fn changed_key_count(previous: &RuntimeConfigValues, next: &RuntimeConfigValues) -> usize {
    RuntimeConfigRegistry::keys()
        .iter()
        .filter(|key| {
            let path = ConfigPath(key.path);
            path.read(previous) != path.read(next)
        })
        .count()
}

struct ConfigResolutionError {
    error: CoreError,
    code: &'static str,
    field: String,
}

impl ConfigResolutionError {
    fn validation(error: &RuntimeConfigError) -> Self {
        let code = if matches!(&error, RuntimeConfigError::OutOfRange { .. }) {
            "OUT_OF_RANGE"
        } else {
            "INVALID"
        };
        let field = error.field().unwrap_or_default().to_owned();
        Self {
            error: CoreError::Message {
                message: "runtime config validation failed: <redacted>".into(),
            },
            code,
            field,
        }
    }

    fn schema(error: CoreError) -> Self {
        Self {
            error,
            code: "SCHEMA",
            field: String::new(),
        }
    }

    fn contract(error: CoreError) -> Self {
        Self {
            error,
            code: "CONTRACT",
            field: String::new(),
        }
    }
}

impl From<CoreError> for ConfigResolutionError {
    fn from(error: CoreError) -> Self {
        Self {
            error,
            code: "PROVIDER",
            field: String::new(),
        }
    }
}

pub struct RuntimeConfigManager {
    state: RwLock<RuntimeConfigState>,
    updates: watch::Sender<RuntimeConfigSnapshot>,
    provider: Option<Arc<dyn RuntimeConfigProvider>>,
    context: RuntimeConfigContext,
    reload_options: RuntimeConfigReloadOptions,
    dependency_capacities: StdRwLock<BTreeMap<String, usize>>,
}

impl RuntimeConfigManager {
    pub fn from_config(config: EngineRuntimeConfig) -> Result<Arc<Self>, CoreError> {
        Self::from_config_with_origins(config, ConfigOrigin::Option, &[])
    }

    pub fn from_config_with_origins(
        config: EngineRuntimeConfig,
        initial_origin: ConfigOrigin,
        origin_overrides: &[(&'static str, ConfigOrigin)],
    ) -> Result<Arc<Self>, CoreError> {
        let resolved = ResolvedSnapshot::from_config("static", config)?;
        let (updates, _) = watch::channel(resolved.snapshot.clone());
        let mut state = RuntimeConfigState::new(resolved, initial_origin);
        for (path, origin) in origin_overrides {
            if RuntimeConfigRegistry::get(path).is_none() {
                return Err(CoreError::InvalidCommand {
                    reason: "runtime config origin names an unknown key".into(),
                });
            }
            state.origins.insert((*path).to_owned(), *origin);
        }
        Ok(Arc::new(Self {
            state: RwLock::new(state),
            provider: None,
            context: RuntimeConfigContext::default(),
            reload_options: RuntimeConfigReloadOptions {
                enabled: false,
                ..RuntimeConfigReloadOptions::default()
            },
            dependency_capacities: StdRwLock::new(BTreeMap::new()),
            updates,
        }))
    }

    pub async fn from_provider(
        provider: Arc<dyn RuntimeConfigProvider>,
        context: RuntimeConfigContext,
        reload_options: RuntimeConfigReloadOptions,
    ) -> Result<Arc<Self>, CoreError> {
        let source = provider
            .load(&context)
            .await
            .map_err(|_error| CoreError::Message {
                message: format!("runtime config load failed: {error}", error = "<redacted>"),
            })?;
        let resolved = ResolvedSnapshot::resolve(source, None).map_err(|failure| failure.error)?;
        let (updates, _) = watch::channel(resolved.snapshot.clone());
        Ok(Arc::new(Self {
            state: RwLock::new(RuntimeConfigState::new(resolved, ConfigOrigin::Provider)),
            provider: Some(provider),
            context,
            reload_options,
            dependency_capacities: StdRwLock::new(BTreeMap::new()),
            updates,
        }))
    }

    pub fn subscribe(&self) -> watch::Receiver<RuntimeConfigSnapshot> {
        self.updates.subscribe()
    }

    pub async fn snapshot(&self) -> RuntimeConfigSnapshot {
        self.state.read().await.snapshot.clone()
    }

    pub async fn config(&self) -> EngineRuntimeConfig {
        self.state.read().await.config.clone()
    }

    /// Reads settings for one dependency without cloning the complete configuration map.
    pub async fn dependency_config(&self, binding: &str) -> Option<DependencyConcurrencyConfig> {
        self.state
            .read()
            .await
            .config
            .dependencies
            .get(binding)
            .copied()
    }

    /// Registers the active provider's concurrency ceilings and validates the current settings.
    pub fn register_dependency_capacities(
        &self,
        capacities: BTreeMap<String, usize>,
    ) -> Result<(), CoreError> {
        let config = self.state.try_read().map_err(|_| CoreError::Message {
            message: "runtime config is busy".into(),
        })?;
        Self::validate_dependency_capacities(&config.config, &capacities)?;
        drop(config);
        let mut registered =
            self.dependency_capacities
                .write()
                .map_err(|_| CoreError::Message {
                    message: "dependency capacity registry is unavailable".into(),
                })?;
        *registered = capacities;
        Ok(())
    }

    fn validate_dependency_capacities(
        config: &EngineRuntimeConfig,
        capacities: &BTreeMap<String, usize>,
    ) -> Result<(), CoreError> {
        for (binding, limits) in &config.dependencies {
            let Some(capacity) = capacities.get(binding) else {
                return Err(CoreError::InvalidCommand {
                    reason: "runtime config names an unbound dependency".into(),
                });
            };
            if limits.max_in_flight.is_some_and(|limit| limit > *capacity) {
                return Err(CoreError::InvalidCommand {
                    reason: "dependency limit exceeds the provider capacity".into(),
                });
            }
        }
        Ok(())
    }

    /// Reads one integer key of the active configuration without cloning the whole snapshot.
    pub async fn integer_at(&self, path: &str) -> Option<u64> {
        self.state.read().await.config.integer_at(path)
    }

    /// Non-blocking variant of [`Self::integer_at`]; `None` when the key is unknown or a reload
    /// currently holds the state.
    #[must_use]
    pub fn try_integer_at(&self, path: &str) -> Option<u64> {
        self.state.try_read().ok()?.config.integer_at(path)
    }

    pub fn try_config(&self) -> Result<EngineRuntimeConfig, CoreError> {
        self.state
            .try_read()
            .map(|state| state.config.clone())
            .map_err(|_| CoreError::Message {
                message: "runtime config is busy".into(),
            })
    }

    pub async fn status(&self) -> RuntimeConfigStatus {
        self.state.read().await.status.clone()
    }

    pub async fn status_view(&self) -> RuntimeConfigStatusView {
        self.state.read().await.status_view()
    }

    pub async fn retained_revisions(&self) -> Vec<RuntimeConfigRevision> {
        self.state.read().await.retained_revisions()
    }

    /// Returns the exposable effective configuration without changing manager state.
    pub async fn effective_config(&self) -> EffectiveConfigView {
        self.state.read().await.effective_config()
    }

    /// Returns the value-free reload observations recorded by this manager.
    pub async fn reload_observations(&self) -> Vec<RuntimeConfigObservation> {
        self.state.read().await.observations.clone()
    }

    pub async fn reload(&self) -> Result<bool, CoreError> {
        self.reload_with(&NoopRuntimeConfigApplier).await
    }

    pub async fn reload_with(&self, applier: &dyn RuntimeConfigApplier) -> Result<bool, CoreError> {
        let Some(provider) = &self.provider else {
            return Ok(false);
        };
        let source = provider
            .load(&self.context)
            .await
            .map_err(|_error| CoreError::Message {
                message: format!(
                    "runtime config reload failed: {error}",
                    error = "<redacted>"
                ),
            })?;
        self.apply_with(source, applier).await
    }

    /// Applies `source` atomically and returns whether the effective values changed.
    ///
    /// The whole snapshot is validated first; any invalid value rejects it without applying
    /// anything. Dynamic keys take the requested values, startup-only keys keep their active
    /// values, and the deferred startup paths are reported in [`RuntimeConfigStatus`]. The state
    /// is updated under one write lock.
    pub async fn apply(&self, source: RuntimeConfigSnapshot) -> Result<bool, CoreError> {
        self.apply_with(source, &NoopRuntimeConfigApplier).await
    }

    pub async fn apply_with(
        &self,
        source: RuntimeConfigSnapshot,
        applier: &dyn RuntimeConfigApplier,
    ) -> Result<bool, CoreError> {
        self.apply_with_expected_revision(source, None, applier)
            .await
    }

    pub async fn apply_with_expected_revision(
        &self,
        source: RuntimeConfigSnapshot,
        expected_revision: Option<u64>,
        applier: &dyn RuntimeConfigApplier,
    ) -> Result<bool, CoreError> {
        let mut state = self.state.write().await;
        if let Some(expected) = expected_revision
            && expected != state.configuration_revision
        {
            return Err(CoreError::AdminRevisionConflict {
                expected,
                actual: state.configuration_revision,
            });
        }
        self.apply_locked(&mut state, source, applier)
    }

    pub async fn rollback_with(
        &self,
        revision: &str,
        applier: &dyn RuntimeConfigApplier,
    ) -> Result<bool, CoreError> {
        self.rollback_with_expected_revision(revision, None, applier)
            .await
    }

    pub async fn rollback_with_expected_revision(
        &self,
        revision: &str,
        expected_revision: Option<u64>,
        applier: &dyn RuntimeConfigApplier,
    ) -> Result<bool, CoreError> {
        let mut state = self.state.write().await;
        if let Some(expected) = expected_revision
            && expected != state.configuration_revision
        {
            return Err(CoreError::AdminRevisionConflict {
                expected,
                actual: state.configuration_revision,
            });
        }
        let snapshot = state
            .revision(revision)
            .ok_or_else(|| CoreError::CommandNotFound {
                identifier: "runtime config revision".into(),
            })?;
        self.apply_locked(&mut state, snapshot, applier)
    }

    fn apply_locked(
        &self,
        state: &mut RuntimeConfigState,
        source: RuntimeConfigSnapshot,
        applier: &dyn RuntimeConfigApplier,
    ) -> Result<bool, CoreError> {
        match ResolvedSnapshot::resolve(source, Some(&state.snapshot.values)) {
            Ok(resolved) => {
                let capacities =
                    self.dependency_capacities
                        .read()
                        .map_err(|_| CoreError::Message {
                            message: "dependency capacity registry is unavailable".into(),
                        })?;
                if Self::validate_dependency_capacities(&resolved.config, &capacities).is_err() {
                    state.reject("INVALID", "dependencies.maxInFlight".into());
                    return Err(CoreError::InvalidCommand {
                        reason: "dependency configuration exceeds the active bindings".into(),
                    });
                }
                drop(capacities);
                if resolved.snapshot.fingerprint == state.snapshot.fingerprint {
                    return state.install(resolved, &self.updates);
                }
                if let Err(_error) = applier.apply_runtime_config(&resolved.config) {
                    state.reject_application(resolved);
                    return Err(CoreError::Message {
                        message: "runtime config apply failed: <redacted>".into(),
                    });
                }
                state.install(resolved, &self.updates)
            }
            Err(failure) => {
                state.reject(failure.code, failure.field);
                Err(failure.error)
            }
        }
    }

    pub fn spawn_reloader(self: &Arc<Self>) -> Option<JoinHandle<()>> {
        self.spawn_reloader_with(Arc::new(NoopRuntimeConfigApplier))
    }

    pub fn spawn_reloader_with(
        self: &Arc<Self>,
        applier: Arc<dyn RuntimeConfigApplier>,
    ) -> Option<JoinHandle<()>> {
        if !self.reload_options.enabled || self.provider.is_none() {
            return None;
        }
        let manager = Arc::clone(self);
        let poll_interval = manager.reload_options.poll_interval;
        let provider = manager.provider.as_ref().map(Arc::clone);
        let context = manager.context.clone();
        Some(spawn(async move {
            if let Some(provider) = provider
                && let Some(mut stream) = provider.watch(context.clone())
            {
                while let Some(snapshot) = stream.next().await {
                    match snapshot {
                        Ok(snapshot) => {
                            if let Err(_error) =
                                manager.apply_with(snapshot, applier.as_ref()).await
                            {
                                tracing::warn!(
                                    event = "runtime_config_apply_failed",
                                    code = "APPLY_FAILED"
                                );
                            }
                        }
                        Err(_error) => {
                            manager
                                .state
                                .write()
                                .await
                                .reject("PROVIDER", String::new());
                        }
                    }
                }
                return;
            }
            let mut ticker = interval(poll_interval.max(Duration::from_millis(1)));
            ticker.tick().await;
            loop {
                ticker.tick().await;
                if let Err(_error) = manager.reload_with(applier.as_ref()).await {
                    tracing::warn!(event = "runtime_config_apply_failed", code = "APPLY_FAILED");
                }
            }
        }))
    }
}

#[cfg(test)]
#[path = "runtime_config_tests.rs"]
mod tests;
