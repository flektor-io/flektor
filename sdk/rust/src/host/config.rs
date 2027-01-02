use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug as FmtDebug;
use std::fmt::Display as FmtDisplay;
use std::fmt::Formatter as FmtFormatter;
use std::fmt::Result as ClippyStdFmtResult;
use std::fmt::{Debug, Formatter, Result as FmtResult};
use std::mem::take;
use std::net::{IpAddr, SocketAddr};
use std::time::Duration;
#[cfg(target_os = "linux")]
use std::{
    fs,
    path::{Component, Path},
};
#[cfg(all(not(target_arch = "wasm32"), feature = "host"))]
use sysinfo::System;

use semver::Version;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer, Serialize, Serializer, de, ser::SerializeMap};
use serde_json::Value;
use thiserror::Error;
use url::Url;

use crate::client::{HostLimitsOptions, HostOptions};
use crate::host::capacity::{
    CapacityCheckOptions, CapacityEnforcement, CapacityFinding, CapacityInvariantChecker,
    CapacityProfile,
};
use crate::host::internal::HostServerOptions;
use crate::host::{
    CapacityFindingSeverity, HostAdapterSections, HostBusinessAuditOptions,
    HostCoordinationOptions, HostEventSourceOptions, HostHttpIngressOptions, HostIdentityOptions,
    HostJobQueueOptions, HostObjectStorageComponent, HostObjectStorageOptions, HostProfile,
    HostProfileSelection, HostSecretsOptions, HostVisibilityOptions,
};
use crate::plugins::api::ConnectorProfile;
use crate::runtime::{RemoteAuxiliaryPort, RuntimeConfig, WorkflowRegistryLimits};
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::{
    state::RetentionPolicy,
    workflow::{DEFAULT_MAX_TIMER_MS, LimitSet, MAX_TIMER_MS},
};
pub use flektor_contracts::ports::AdminRole;
use flektor_contracts::ports::{
    EgressPolicy, OriginRule, ScopeGrant, SecretRef, TenantQuotaLimits,
};
use flektor_contracts::telemetry::MetricViews;
use flektor_host::embedded_host::ResultReservationWindow;
use flektor_host::host::config::{
    AdapterRef, ConnectorBindingConfig, OperationBindingConfig, WorkerBindingConfig,
};
use flektor_host::protocol_impl::ServerTransportLimits;
#[cfg(feature = "postgres")]
use flektor_host::storage_postgres_implementation::{
    PostgresBase, PostgresModuleSet, PostgresStorageError,
};
use flektor_runtime::internal::DEFAULT_MANAGED_RETAINED_PAYLOAD_BYTES;
use flektor_runtime::internal::{EngineRuntimeConfig, RuntimeConfigRegistry};
use flektor_runtime::operational_limits::{ServerLimitsConfig, SessionLimitsConfig};

const RETAINED_PAYLOAD_MEMORY_FRACTION_DENOMINATOR: u64 = 4;

fn managed_retained_payload_default(memory_limit_bytes: u64) -> usize {
    let derived = memory_limit_bytes / RETAINED_PAYLOAD_MEMORY_FRACTION_DENOMINATOR;
    usize::try_from(derived.max(DEFAULT_MANAGED_RETAINED_PAYLOAD_BYTES as u64))
        .unwrap_or(usize::MAX)
}

#[cfg(any(target_os = "linux", test))]
fn parse_cgroup_v2_memory_limit(value: &str) -> Option<u64> {
    value.trim().parse::<u64>().ok().filter(|limit| *limit > 0)
}

#[cfg(target_os = "linux")]
fn linux_cgroup_v2_memory_limit_bytes() -> Option<u64> {
    let mut candidates = Vec::new();
    if let Ok(contents) = fs::read_to_string("/proc/self/cgroup") {
        for line in contents.lines() {
            if let Some(relative) = line.strip_prefix("0::") {
                let mut path = Path::new("/sys/fs/cgroup").to_path_buf();
                for component in Path::new(relative).components() {
                    match component {
                        Component::Normal(part) => path.push(part),
                        Component::RootDir | Component::CurDir => {}
                        Component::ParentDir | Component::Prefix(_) => {
                            return None;
                        }
                    }
                }
                path.push("memory.max");
                candidates.push(path);
                break;
            }
        }
    }
    candidates.push(Path::new("/sys/fs/cgroup/memory.max").to_path_buf());

    candidates
        .into_iter()
        .find_map(|path| parse_cgroup_v2_memory_limit(&fs::read_to_string(path).ok()?))
}

#[cfg(all(not(target_arch = "wasm32"), feature = "host"))]
fn effective_host_memory_limit_bytes() -> u64 {
    #[cfg(target_os = "linux")]
    if let Some(limit) = linux_cgroup_v2_memory_limit_bytes() {
        return limit;
    }

    let Some(mut system) = System::new().ok() else {
        return DEFAULT_MANAGED_RETAINED_PAYLOAD_BYTES as u64;
    };
    system.refresh_memory();
    system
        .total_memory()
        .max(DEFAULT_MANAGED_RETAINED_PAYLOAD_BYTES as u64)
}

#[cfg(any(target_arch = "wasm32", not(feature = "host")))]
fn effective_host_memory_limit_bytes() -> u64 {
    DEFAULT_MANAGED_RETAINED_PAYLOAD_BYTES as u64
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
#[non_exhaustive]
/// Authentication credentials accepted by a Host and their scope grants.
#[allow(missing_docs)]
pub struct SecurityOptions {
    pub credentials: Vec<ScopeCredentialOptions>,
}

impl SecurityOptions {
    /// Validates credential uniqueness and every configured scope grant.
    pub fn validate(&self) -> Result<(), CoreError> {
        let mut tokens = BTreeSet::new();
        let mut identities = BTreeSet::new();
        for credential in &self.credentials {
            credential.validate()?;
            if let Some(token) = credential.token.as_ref()
                && !tokens.insert(token.reference.as_str())
            {
                return Err(CoreError::InvalidCommand {
                    reason: "scope credential references must be unique".into(),
                });
            }
            if let Some(identity) = credential.identity.as_ref()
                && !identities.insert((identity.issuer.as_str(), identity.subject.as_str()))
            {
                return Err(CoreError::InvalidCommand {
                    reason: "scope credential identities must be unique".into(),
                });
            }
        }
        Ok(())
    }
}

/// A Host credential entry. Static bearer values are always loaded through a secret reference.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[non_exhaustive]
#[allow(missing_docs)]
pub struct ScopeCredentialOptions {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<SecretRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub identity: Option<CredentialIdentity>,
    pub grants: Vec<ScopeGrant>,
}

/// OIDC issuer and subject mapped to the same scope grants as a static credential.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[non_exhaustive]
#[allow(missing_docs)]
pub struct CredentialIdentity {
    pub issuer: String,
    pub subject: String,
}

impl ScopeCredentialOptions {
    /// Validates the credential source and its scope grants.
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.token.is_some() == self.identity.is_some() || self.grants.is_empty() {
            return Err(CoreError::InvalidCommand {
                reason:
                    "each credential requires exactly one token or identity and at least one grant"
                        .into(),
            });
        }
        if let Some(token) = self.token.as_ref()
            && (token.r#type != "secret_ref" || token.reference.trim().is_empty())
        {
            return Err(CoreError::InvalidCommand {
                reason: "static credentials require a secret reference".into(),
            });
        }
        if let Some(identity) = self.identity.as_ref()
            && (identity.issuer.trim().is_empty() || identity.subject.trim().is_empty())
        {
            return Err(CoreError::InvalidCommand {
                reason: "credential identity issuer and subject are required".into(),
            });
        }
        for grant in &self.grants {
            grant.validate()?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
#[non_exhaustive]
/// Worker polling, activation, and shutdown resource limits.
#[allow(missing_docs)]
pub struct HostWorkerOptions {
    pub concurrency: Option<usize>,
    pub max_in_flight_activations: Option<usize>,
    pub claim_lease_ms: Option<u64>,
    pub delivery_retry_delay_ms: Option<u64>,
    pub shutdown_grace_ms: Option<u64>,
    pub idle_receive_wait_ms: Option<u64>,
    pub receive_batch_size: Option<usize>,
    pub max_job_wait_ms: Option<u64>,
    pub event_dispatch_limit: Option<usize>,
    pub outbox_sweep_interval_ms: Option<u64>,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
#[non_exhaustive]
/// Timeout and concurrency limits for administrative audit writes.
#[allow(missing_docs)]
pub struct HostAuditOptions {
    pub timeout_ms: Option<u64>,
    pub max_attempts: Option<usize>,
    pub max_in_flight: Option<usize>,
    pub begin: Option<bool>,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
#[non_exhaustive]
/// Queue capacity overrides used when composing a Host.
#[allow(missing_docs)]
pub struct HostQueueOptions {
    pub capacity: Option<usize>,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
#[non_exhaustive]
/// Execution admission limit for a composed Host.
#[allow(missing_docs)]
pub struct HostExecutionOptions {
    pub max_in_flight: Option<usize>,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
#[non_exhaustive]
/// Capacity overrides for bounded workflow compilation caches.
#[allow(missing_docs)]
pub struct CacheCapacityOptions {
    pub workflow_compiler_capacity: Option<usize>,
    pub validated_document_capacity: Option<usize>,
    pub redaction_plan_capacity: Option<usize>,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
#[non_exhaustive]
/// Retry count and delay bounds for compare-and-swap operations.
#[allow(missing_docs)]
pub struct CasRetryOptions {
    pub max_attempts: Option<usize>,
    pub base_delay_ms: Option<u64>,
    pub max_delay_ms: Option<u64>,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
#[non_exhaustive]
/// Sampling options for SDK telemetry spans.
#[allow(missing_docs)]
pub struct TelemetrySpansOptions {
    pub enabled: Option<bool>,
    pub sample_rate_basis_points: Option<u16>,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
#[non_exhaustive]
/// Telemetry export and trace-capture options for a Host.
#[allow(missing_docs)]
pub struct ObservabilityOptions {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metrics: Option<MetricViews>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub otlp: Option<HostOtlpOptions>,
    pub spans: Option<TelemetrySpansOptions>,
    pub capture_failed_attempt_inputs: Option<bool>,
}

/// Signals exported by the managed Host to its OTLP collector.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum OtlpSignalKind {
    /// Export distributed traces.
    Traces,
    /// Export metrics.
    Metrics,
    /// Export logs and structured events.
    Logs,
}

/// Selects which runtime events the managed Host exports to its collector.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum OtlpExportProfile {
    /// Writes every runtime event.
    #[default]
    Full,
    /// Drops node-ready, retry, and wait-detail records after their facts move to completion.
    Lifecycle,
    /// Writes execution boundaries and a terminal summary when runtime summary events are enabled.
    Summary,
}

/// Configures one collector for the managed Host.
#[derive(Clone, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[non_exhaustive]
#[allow(missing_docs)]
pub struct HostOtlpOptions {
    pub endpoint: String,
    #[serde(default)]
    pub headers: BTreeMap<String, SecretRef>,
    pub service_name: Option<String>,
    #[serde(default)]
    pub resource_attributes: BTreeMap<String, String>,
    pub export_timeout_ms: Option<u64>,
    pub signals: Option<Vec<OtlpSignalKind>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub export_profile: Option<OtlpExportProfile>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_event_record_bytes: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gzip: Option<bool>,
}

impl Debug for HostOtlpOptions {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter
            .debug_struct("HostOtlpOptions")
            .finish_non_exhaustive()
    }
}

impl HostOtlpOptions {
    pub(crate) fn validate(&self, exporter_installed: bool) -> Result<(), HostConfigError> {
        const PATH: &str = "hostConfig.observability.otlp";
        if !exporter_installed {
            return Err(HostConfigError::unsupported(PATH));
        }
        let endpoint = Url::parse(&self.endpoint)
            .map_err(|_| HostConfigError::invalid("hostConfig.observability.otlp.endpoint"))?;
        let loopback = endpoint.host_str().is_some_and(|host| {
            host.eq_ignore_ascii_case("localhost")
                || host
                    .trim_start_matches('[')
                    .trim_end_matches(']')
                    .parse::<IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback())
        });
        if endpoint.host().is_none()
            || (endpoint.scheme() != "https" && !(endpoint.scheme() == "http" && loopback))
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
        {
            return Err(HostConfigError::invalid(
                "hostConfig.observability.otlp.endpoint",
            ));
        }
        if self.headers.len() > 32
            || self.headers.iter().any(|(name, secret)| {
                name.is_empty()
                    || name.len() > 128
                    || secret.r#type != "secret_ref"
                    || secret.reference.trim().is_empty()
            })
        {
            return Err(HostConfigError::invalid(
                "hostConfig.observability.otlp.headers",
            ));
        }
        if self.resource_attributes.len() > 61
            || self.resource_attributes.iter().any(|(name, value)| {
                name.is_empty()
                    || name.len() > 128
                    || value.len() > 1024
                    || matches!(
                        name.as_str(),
                        "service.name" | "service.version" | "flektor.contract.version"
                    )
            })
        {
            return Err(HostConfigError::invalid(
                "hostConfig.observability.otlp.resourceAttributes",
            ));
        }
        if self
            .service_name
            .as_ref()
            .is_some_and(|name| name.trim().is_empty() || name.len() > 128)
        {
            return Err(HostConfigError::invalid(
                "hostConfig.observability.otlp.serviceName",
            ));
        }
        if self
            .export_timeout_ms
            .is_some_and(|value| !(1..=60_000).contains(&value))
        {
            return Err(HostConfigError::invalid(
                "hostConfig.observability.otlp.exportTimeoutMs",
            ));
        }
        if self
            .max_event_record_bytes
            .is_some_and(|bytes| !(512..=1_048_576).contains(&bytes))
        {
            return Err(HostConfigError::invalid(
                "hostConfig.observability.otlp.maxEventRecordBytes",
            ));
        }
        if self.signals.as_ref().is_some_and(|signals| {
            signals.is_empty() || signals.iter().collect::<BTreeSet<_>>().len() != signals.len()
        }) {
            return Err(HostConfigError::invalid(
                "hostConfig.observability.otlp.signals",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "backend", rename_all = "lowercase", deny_unknown_fields)]
#[non_exhaustive]
/// Stateless or PostgreSQL-backed Host persistence selection.
#[allow(missing_docs)]
pub enum HostDurabilityOptions {
    #[default]
    Stateless,
    Postgres {
        connection: SecretRef,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        schema: Option<String>,
        /// The group of schema modules that the Host starts from. The default is `standard`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        base: Option<HostStorageBase>,
        /// Schema modules to add to the base. The modules that they require are added too.
        /// [`HostStorageModule::is_connected`] tells which ones add an SDK feature.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        modules: Vec<HostStorageModule>,
        /// Secret with 64 hexadecimal characters that encrypts awakeable tokens. The `promises`
        /// module requires it, and every Host of the database must use the same one.
        #[serde(
            default,
            rename = "promiseEscrowKey",
            skip_serializing_if = "Option::is_none"
        )]
        promise_escrow_key: Option<SecretRef>,
    },
}

/// A group of schema modules that a Host starts from.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum HostStorageBase {
    /// Executions, state, timers, remote workers, durable events, and the workflow registry.
    #[default]
    Standard,
    /// Executions, state, and timers, for one process without remote workers or durable events.
    Minimal,
}

impl HostStorageBase {
    /// Returns the schema modules of this base with `modules` and everything they require.
    #[cfg(feature = "postgres")]
    pub(crate) fn schema_modules(
        self,
        modules: &[HostStorageModule],
    ) -> Result<PostgresModuleSet, PostgresStorageError> {
        let base = match self {
            Self::Standard => PostgresBase::Standard,
            Self::Minimal => PostgresBase::Minimal,
        };
        modules.iter().try_fold(base.modules(), |selected, module| {
            Ok(selected.with(module.name().parse()?))
        })
    }
}

macro_rules! host_storage_modules {
    ($($(#[$documentation:meta])* $variant:ident => $name:literal,)*) => {
        /// A group of PostgreSQL tables that is installed, versioned, and checked together.
        #[derive(
            Clone, Copy, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize,
        )]
        #[non_exhaustive]
        pub enum HostStorageModule {
            $($(#[$documentation])* #[serde(rename = $name)] $variant,)*
        }

        impl HostStorageModule {
            /// Every module that this SDK can select.
            pub const ALL: &'static [Self] = &[$(Self::$variant),*];

            /// Returns the name that configuration, the CLI, and the database use.
            #[must_use]
            pub const fn name(self) -> &'static str {
                match self { $(Self::$variant => $name,)* }
            }
        }
    };
}

host_storage_modules! {
    /// Executions, journal, claims, job outbox, receipts, and schema control. Always installed.
    Core => "core",
    /// Key-value state, also used by flow control and tenant policies.
    State => "state",
    /// Waits and one-time dispatch.
    Timers => "timers",
    /// Engine membership and remote worker activations.
    Cluster => "cluster",
    /// Source bindings, ingress events, and wakes.
    Events => "events",
    /// Workflow versions, tags, and their history.
    Registry => "registry",
    /// Promises, compositions, callbacks, and awakeable tokens.
    Promises => "promises",
    /// Blob references, the object catalog, and S3 records.
    Artifacts => "artifacts",
    /// The search index of executions.
    Visibility => "visibility",
    /// Retention policies, archives, and holds.
    Retention => "retention",
    /// Batch recovery previews and their ledger.
    Batch => "batch",
    /// Worker builds, placement, and rollouts.
    Deployments => "deployments",
    /// Recurring workflows.
    Schedules => "schedules",
    /// Resource locks and their waiters.
    Locks => "locks",
    /// Virtual queues.
    Queues => "queues",
    /// Entities and their command outbox.
    Entities => "entities",
    /// Human tasks.
    HumanTasks => "human-tasks",
    /// Quarantined ingress payloads.
    Quarantine => "quarantine",
    /// Append-only business audit events.
    Audit => "audit",
}

impl HostStorageModule {
    /// Reports whether a Host uses the module when it is selected. The other modules create their
    /// tables but add no SDK feature yet.
    #[must_use]
    pub const fn is_connected(self) -> bool {
        matches!(
            self,
            Self::Core
                | Self::State
                | Self::Timers
                | Self::Cluster
                | Self::Events
                | Self::Registry
                | Self::Promises
                | Self::Schedules
                | Self::Quarantine
                | Self::Locks
                | Self::HumanTasks
                | Self::Visibility
                | Self::Batch
                | Self::Audit
                | Self::Artifacts
                | Self::Retention
        )
    }
}

impl FmtDisplay for HostStorageModule {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter.write_str(self.name())
    }
}

impl HostDurabilityOptions {
    /// Selects PostgreSQL durability with the standard base and no extra modules.
    #[must_use]
    pub fn postgres(connection: SecretRef) -> Self {
        Self::Postgres {
            connection,
            schema: None,
            base: None,
            modules: Vec::new(),
            promise_escrow_key: None,
        }
    }

    /// Sets the PostgreSQL schema when this value selects PostgreSQL.
    ///
    /// Stateless values remain stateless.
    #[must_use]
    pub fn with_schema(mut self, schema: impl Into<String>) -> Self {
        if let Self::Postgres {
            schema: current, ..
        } = &mut self
        {
            *current = Some(schema.into());
        }
        self
    }

    /// Sets the PostgreSQL schema base when this value selects PostgreSQL.
    ///
    /// Stateless values remain stateless.
    #[must_use]
    pub fn with_base(mut self, base: HostStorageBase) -> Self {
        if let Self::Postgres { base: current, .. } = &mut self {
            *current = Some(base);
        }
        self
    }

    /// Sets the additional PostgreSQL modules.
    ///
    /// # Errors
    /// Returns an error when this value is stateless.
    pub fn with_modules(
        mut self,
        modules: Vec<HostStorageModule>,
    ) -> Result<Self, HostConfigError> {
        let Self::Postgres {
            modules: current, ..
        } = &mut self
        else {
            return Err(HostConfigError::invalid("hostConfig.durability.modules"));
        };
        *current = modules;
        Ok(self)
    }

    /// Sets the PostgreSQL promise escrow key reference.
    ///
    /// # Errors
    /// Returns an error when this value is stateless.
    pub fn with_promise_escrow_key(
        mut self,
        promise_escrow_key: SecretRef,
    ) -> Result<Self, HostConfigError> {
        let Self::Postgres {
            promise_escrow_key: current,
            ..
        } = &mut self
        else {
            return Err(HostConfigError::invalid(
                "hostConfig.durability.promiseEscrowKey",
            ));
        };
        *current = Some(promise_escrow_key);
        Ok(self)
    }

    fn validate(&self) -> Result<(), HostConfigError> {
        match self {
            Self::Stateless => Ok(()),
            Self::Postgres {
                connection,
                schema,
                modules,
                promise_escrow_key,
                ..
            } => {
                if connection.r#type != "secret_ref"
                    || connection.reference.trim().is_empty()
                    || schema.as_deref().is_some_and(|value| {
                        value.is_empty()
                            || value.len() > 63
                            || !value
                                .bytes()
                                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
                            || value.as_bytes()[0].is_ascii_digit()
                    })
                {
                    return Err(HostConfigError::invalid("hostConfig.durability"));
                }
                let key_is_valid = promise_escrow_key.as_ref().is_none_or(|key| {
                    key.r#type == "secret_ref" && !key.reference.trim().is_empty()
                });
                if !key_is_valid
                    || modules.contains(&HostStorageModule::Promises)
                        != promise_escrow_key.is_some()
                {
                    return Err(HostConfigError::invalid(
                        "hostConfig.durability.promiseEscrowKey",
                    ));
                }
                Ok(())
            }
        }
    }

    /// Reports whether PostgreSQL durability lists the `visibility` module.
    fn selects_visibility(&self) -> bool {
        matches!(self, Self::Postgres { modules, .. }
            if modules.contains(&HostStorageModule::Visibility))
    }

    /// Reports whether PostgreSQL durability lists the `audit` module.
    fn selects_audit(&self) -> bool {
        matches!(self, Self::Postgres { modules, .. }
            if modules.contains(&HostStorageModule::Audit))
    }

    /// Reports whether PostgreSQL durability lists the `artifacts` module.
    fn selects_artifacts(&self) -> bool {
        matches!(self, Self::Postgres { modules, .. }
            if modules.contains(&HostStorageModule::Artifacts))
    }

    /// Reports whether PostgreSQL durability lists the `quarantine` module.
    fn selects_quarantine(&self) -> bool {
        matches!(self, Self::Postgres { modules, .. }
            if modules.contains(&HostStorageModule::Quarantine))
    }

    /// Returns whether this configuration keeps workflow state in memory only.
    pub fn is_stateless(&self) -> bool {
        matches!(self, Self::Stateless)
    }
}

fn deserialize_nonempty_option<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: DeserializeOwned,
{
    let value = Option::<Value>::deserialize(deserializer)?;
    match value {
        None => Ok(None),
        Some(Value::Object(value)) if value.is_empty() => Ok(None),
        Some(Value::Array(value)) if value.is_empty() => Ok(None),
        Some(value) => T::deserialize(value).map(Some).map_err(de::Error::custom),
    }
}

#[derive(Clone, Debug, Error, PartialEq, Eq)]
#[non_exhaustive]
/// Typed validation errors for Host configuration fields.
#[allow(missing_docs)]
pub enum HostConfigError {
    #[error("unsupported host configuration field: {field}")]
    UnknownField { field: String },
    #[error("invalid host configuration field: {field}")]
    InvalidValue { field: String },
    #[error("unsupported host configuration option: {field}")]
    Unsupported { field: String },
    #[error("host configuration policy rejected: {field}")]
    PolicyRejected { field: String },
}

impl HostConfigError {
    /// Returns the configuration path associated with this error.
    pub fn field(&self) -> &str {
        match self {
            Self::UnknownField { field }
            | Self::InvalidValue { field }
            | Self::Unsupported { field }
            | Self::PolicyRejected { field } => field,
        }
    }

    /// Converts this configuration error to the Host's core error type.
    pub fn to_core_error(&self) -> CoreError {
        match self {
            Self::PolicyRejected { .. } => CoreError::PolicyRejected {
                reason: self.to_string(),
            },
            Self::UnknownField { .. } | Self::InvalidValue { .. } | Self::Unsupported { .. } => {
                CoreError::InvalidCommand {
                    reason: self.to_string(),
                }
            }
        }
    }

    pub(crate) fn invalid(field: impl Into<String>) -> Self {
        Self::InvalidValue {
            field: field.into(),
        }
    }

    fn unsupported(field: impl Into<String>) -> Self {
        Self::Unsupported {
            field: field.into(),
        }
    }

    fn policy_rejected(field: impl Into<String>) -> Self {
        Self::PolicyRejected {
            field: field.into(),
        }
    }

    fn from_serde<T>(error: &serde_path_to_error::Error<T>) -> Self
    where
        T: FmtDisplay,
    {
        let path = error.path().to_string();
        let field = if path.is_empty() {
            "hostConfig".to_owned()
        } else {
            format!("hostConfig.{}", path.trim_start_matches('.'))
        };
        let message = error.inner().to_string();
        if path.contains("durability") && message.contains("unknown variant `sqlite`") {
            return Self::unsupported("hostConfig.durability.backend=sqlite");
        }
        if message.starts_with("unknown field") {
            Self::UnknownField {
                field: Self::unknown_field_path(&field, &message),
            }
        } else {
            Self::invalid(field)
        }
    }

    fn unknown_field_path(parent: &str, message: &str) -> String {
        let Some(start) = message.find("unknown field") else {
            return parent.to_owned();
        };
        let remainder = message[start + "unknown field".len()..].trim_start();
        let Some(delimiter) = remainder.chars().next() else {
            return parent.to_owned();
        };
        if !matches!(delimiter, '`' | '\'' | '"') {
            return parent.to_owned();
        }
        let value = &remainder[delimiter.len_utf8()..];
        let Some(end) = value.find(delimiter) else {
            return parent.to_owned();
        };
        let name = &value[..end];
        if parent.ends_with(&format!(".{name}")) {
            parent.to_owned()
        } else {
            format!("{parent}.{name}")
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Host behavior when a remote adapter call fails.
#[allow(missing_docs)]
pub enum AdapterFailurePolicy {
    #[default]
    FailHost,
    RejectAdmission,
    UseDefault,
}

#[derive(Clone, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[non_exhaustive]
/// Endpoint, credential, timeout, and failure policy for a remote adapter.
#[allow(missing_docs)]
pub struct RemoteAdapterConfig {
    endpoint: String,
    #[serde(default)]
    token: Option<String>,
    #[serde(default)]
    timeout_ms: Option<u64>,
    #[serde(default)]
    failure_policy: AdapterFailurePolicy,
}

impl FmtDebug for RemoteAdapterConfig {
    fn fmt(&self, formatter: &mut FmtFormatter<'_>) -> ClippyStdFmtResult {
        formatter
            .debug_struct("RemoteAdapterConfig")
            .field("endpoint_configured", &true)
            .field("token", &self.token.as_ref().map(|_| "<redacted>"))
            .field("timeout_ms", &self.timeout_ms)
            .field("failure_policy", &self.failure_policy)
            .finish()
    }
}

impl RemoteAdapterConfig {
    /// Creates a remote adapter configuration for the given endpoint.
    pub fn new(endpoint: impl Into<String>) -> Self {
        Self {
            endpoint: endpoint.into(),
            token: None,
            timeout_ms: None,
            failure_policy: AdapterFailurePolicy::FailHost,
        }
    }

    /// Sets the bearer token used to authenticate remote adapter requests.
    pub fn with_token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into());
        self
    }

    /// Sets the request timeout in milliseconds.
    pub fn with_timeout_ms(mut self, timeout_ms: u64) -> Self {
        self.timeout_ms = Some(timeout_ms);
        self
    }

    /// Sets the policy applied when the remote adapter is unavailable.
    pub fn with_failure_policy(mut self, policy: AdapterFailurePolicy) -> Self {
        self.failure_policy = policy;
        self
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
/// Local or remote declaration of a Host adapter.
#[allow(missing_docs)]
pub enum AdapterDeclaration {
    Remote(RemoteAdapterConfig),
    Local,
}

impl Serialize for AdapterDeclaration {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut map = serializer.serialize_map(Some(1))?;
        match self {
            Self::Remote(remote) => map.serialize_entry("remote", remote)?,
            Self::Local => map.serialize_entry("local", &true)?,
        }
        map.end()
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum AdapterDeclarationWire {
    Remote(RemoteAdapterEnvelope),
    Local(LocalAdapterEnvelope),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RemoteAdapterEnvelope {
    remote: RemoteAdapterConfig,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LocalAdapterEnvelope {
    local: bool,
}

impl<'de> Deserialize<'de> for AdapterDeclaration {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        match AdapterDeclarationWire::deserialize(deserializer)? {
            AdapterDeclarationWire::Remote(envelope) => Ok(Self::Remote(envelope.remote)),
            AdapterDeclarationWire::Local(envelope) if envelope.local => Ok(Self::Local),
            AdapterDeclarationWire::Local(_) => Err(de::Error::custom("local must be true")),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[non_exhaustive]
/// Validated major version of an operator schema contract.
#[allow(missing_docs)]
pub struct OperatorVersion(u32);

impl OperatorVersion {
    /// Creates a nonzero operator version from its integer representation.
    pub fn integer(value: u32) -> Result<Self, HostConfigError> {
        if value == 0 {
            return Err(HostConfigError::invalid("hostConfig.operators.version"));
        }
        Ok(Self(value))
    }

    /// Parses a semantic version and uses its major component as the operator version.
    pub fn from_semver(value: &str) -> Result<Self, HostConfigError> {
        let parsed = Version::parse(value)
            .map_err(|_| HostConfigError::invalid("hostConfig.operators.version"))?;
        let major = u32::try_from(parsed.major)
            .ok()
            .filter(|major| *major > 0)
            .ok_or_else(|| HostConfigError::invalid("hostConfig.operators.version"))?;
        Ok(Self(major))
    }

    /// Returns the major integer represented by this operator version.
    pub fn major(&self) -> u32 {
        self.0
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum OperatorVersionWire {
    Integer(u64),
    Semantic(String),
}

impl<'de> Deserialize<'de> for OperatorVersion {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let wire = OperatorVersionWire::deserialize(deserializer)?;
        let parsed = match wire {
            OperatorVersionWire::Integer(value) => u32::try_from(value)
                .ok()
                .filter(|major| *major > 0)
                .map(Self),
            OperatorVersionWire::Semantic(value) => Self::from_semver(&value).ok(),
        };
        parsed.ok_or_else(|| de::Error::custom("version must be a positive integer or full SemVer"))
    }
}

#[derive(Clone, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RemoteOperatorEndpoint {
    endpoint: String,
    #[serde(default)]
    token: Option<String>,
}

impl FmtDebug for RemoteOperatorEndpoint {
    fn fmt(&self, formatter: &mut FmtFormatter<'_>) -> ClippyStdFmtResult {
        formatter
            .debug_struct("RemoteOperatorEndpoint")
            .field("endpoint_configured", &true)
            .field("token", &self.token.as_ref().map(|_| "<redacted>"))
            .finish()
    }
}

#[derive(Clone, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[non_exhaustive]
/// Local or remote operator configuration and version pins.
#[allow(missing_docs)]
pub struct OperatorBinding {
    #[serde(default)]
    endpoint: Option<String>,
    #[serde(default)]
    remote: Option<RemoteOperatorEndpoint>,
    #[serde(default)]
    token: Option<String>,
    #[serde(default)]
    schema_version: Option<OperatorVersion>,
    #[serde(default)]
    version: Option<OperatorVersion>,
}

impl FmtDebug for OperatorBinding {
    fn fmt(&self, formatter: &mut FmtFormatter<'_>) -> ClippyStdFmtResult {
        formatter
            .debug_struct("OperatorBinding")
            .field("endpoint_configured", &self.endpoint.is_some())
            .field("remote_configured", &self.remote.is_some())
            .field("token", &self.token.as_ref().map(|_| "<redacted>"))
            .field("schema_version", &self.schema_version)
            .field("version", &self.version)
            .finish()
    }
}

impl OperatorBinding {
    /// Creates a binding to a locally registered operator endpoint.
    pub fn new(endpoint: impl Into<String>) -> Self {
        Self {
            endpoint: Some(endpoint.into()),
            ..Self::default()
        }
    }

    /// Creates a binding to a remote operator endpoint.
    pub fn remote(endpoint: impl Into<String>) -> Self {
        Self {
            remote: Some(RemoteOperatorEndpoint {
                endpoint: endpoint.into(),
                token: None,
            }),
            ..Self::default()
        }
    }

    /// Sets the token used when invoking the local operator endpoint.
    pub fn with_token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into());
        self
    }

    /// Sets the token used when invoking the remote operator endpoint.
    pub fn with_remote_token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into());
        self
    }

    /// Sets the expected version of the bound operator.
    pub fn with_version(mut self, version: OperatorVersion) -> Self {
        self.version = Some(version);
        self
    }

    /// Sets the expected version of the operator input and output schemas.
    pub fn with_schema_version(mut self, version: OperatorVersion) -> Self {
        self.schema_version = Some(version);
        self
    }

    fn into_operation(self, name: String) -> Result<OperationBindingConfig, HostConfigError> {
        let field = format!("hostConfig.operators.{name}");
        let endpoint = self
            .endpoint
            .or_else(|| self.remote.as_ref().map(|remote| remote.endpoint.clone()))
            .filter(|endpoint| !endpoint.trim().is_empty())
            .ok_or_else(|| HostConfigError::invalid(format!("{field}.endpoint")))?;
        let token = self
            .token
            .or_else(|| self.remote.and_then(|remote| remote.token));
        let schema_version = self.schema_version.map(|version| version.major());
        let version = self.version.map(|version| version.major());
        if schema_version.is_some() && version.is_some() && schema_version != version {
            return Err(HostConfigError::invalid(format!("{field}.version")));
        }
        Ok(OperationBindingConfig {
            name,
            endpoint: Some(endpoint),
            token,
            version: schema_version.or(version).unwrap_or(1),
        })
    }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
/// Wire protocol used by the Host port bridge.
#[allow(missing_docs)]
pub enum PortBridgeProtocol {
    Connect,
    Json,
}

impl PortBridgeProtocol {
    /// Parses a supported port bridge protocol name.
    pub fn parse(value: &str) -> Result<Self, HostConfigError> {
        match value {
            "connect" => Ok(Self::Connect),
            "json" => Ok(Self::Json),
            _ => Err(HostConfigError::invalid("portBridgeProtocol")),
        }
    }
}

#[derive(Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
#[non_exhaustive]
/// Versioned document containing Host profile and adapter configuration.
#[allow(missing_docs)]
pub struct HostConfigEnvelope {
    #[serde(skip)]
    managed_options: bool,
    schema_version: Option<u32>,
    host_profile: Option<HostProfileSelection>,
    #[serde(default)]
    durability: HostDurabilityOptions,
    secrets: Option<HostSecretsOptions>,
    coordination: Option<HostCoordinationOptions>,
    job_queue: Option<HostJobQueueOptions>,
    #[serde(default)]
    event_sources: Vec<HostEventSourceOptions>,
    object_storage: Option<HostObjectStorageOptions>,
    http_ingress: Option<HostHttpIngressOptions>,
    business_audit: Option<HostBusinessAuditOptions>,
    visibility: Option<HostVisibilityOptions>,
    identity: Option<HostIdentityOptions>,
    runtime: Option<RuntimeConfig>,
    workflow_call_poll_interval_ms: Option<u64>,
    worker: Option<HostWorkerOptions>,
    executions: Option<HostExecutionOptions>,
    queue: Option<HostQueueOptions>,
    caches: Option<CacheCapacityOptions>,
    cas_retry: Option<CasRetryOptions>,
    adapters: BTreeMap<String, AdapterDeclaration>,
    #[serde(default)]
    operators: Option<BTreeMap<String, OperatorBinding>>,
    #[serde(default)]
    host_operators: Option<Vec<Value>>,
    #[serde(default)]
    connectors: Option<Vec<ConnectorBindingConfig>>,
    connector_profile: Option<ConnectorProfile>,
    listeners: ListenerLimitsConfig,
    #[serde(default)]
    workers: Option<Vec<WorkerBindingConfig>>,
    listener: HostServerOptions,
    security: Option<SecurityOptions>,
    tenant_quotas: TenantQuotaLimits,
    #[serde(default, deserialize_with = "deserialize_nonempty_option")]
    limits: Option<HostLimitsOptions>,
    #[serde(skip)]
    max_timer_configured: bool,
    #[serde(default, deserialize_with = "deserialize_nonempty_option")]
    retention: Option<RetentionPolicy>,
    observability: Option<ObservabilityOptions>,
    audit: Option<HostAuditOptions>,
    #[serde(default)]
    resources: Option<Vec<AdapterRef>>,
    #[serde(default)]
    server: ServerLimitsConfig,
    #[serde(default)]
    sessions: SessionLimitsConfig,
    admin: Option<HostAdminOptions>,
    capacity: Option<CapacityProfile>,
}

#[derive(Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
struct ListenerLimitsConfig {
    engine: Option<ListenerConnectionLimit>,
    worker: Option<ListenerConnectionLimit>,
    control: Option<ListenerConnectionLimit>,
    admin: Option<ListenerConnectionLimit>,
}

#[derive(Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
struct ListenerConnectionLimit {
    max_connections: Option<u64>,
}

impl FmtDebug for HostConfigEnvelope {
    fn fmt(&self, formatter: &mut FmtFormatter<'_>) -> ClippyStdFmtResult {
        formatter
            .debug_struct("HostConfigEnvelope")
            .field("schema_version", &self.schema_version)
            .field("listener", &self.listener)
            .field("adapter_count", &self.adapters.len())
            .field(
                "operator_count",
                &self.operators.as_ref().map(BTreeMap::len),
            )
            .field(
                "host_operator_count",
                &self.host_operators.as_ref().map(Vec::len),
            )
            .field("admin_configured", &self.admin.is_some())
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Debug, Deserialize, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
#[non_exhaustive]
pub struct HostAdminOptions {
    enabled: bool,
    listen: Option<SocketAddr>,
    credential_lifetime_seconds: Option<u64>,
    policy: Option<HostAdminPolicy>,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[non_exhaustive]
pub struct HostAdminPolicy {
    token: String,
    roles: BTreeMap<String, AdminRole>,
}

impl FmtDebug for HostAdminPolicy {
    fn fmt(&self, formatter: &mut FmtFormatter<'_>) -> ClippyStdFmtResult {
        formatter
            .debug_struct("HostAdminPolicy")
            .field("token", &"<redacted>")
            .field("roles", &self.roles)
            .finish()
    }
}

impl HostAdminOptions {
    fn normalize(self) -> Result<Option<NativeAdminConfig>, HostConfigError> {
        if !self.enabled {
            return Ok(None);
        }
        let policy = self
            .policy
            .ok_or_else(|| HostConfigError::invalid("hostConfig.admin.policy"))?;
        if policy.token.len() < 64
            || policy.roles.is_empty()
            || policy.roles.keys().any(|selector| {
                selector != "host"
                    && selector
                        .strip_prefix("tenant:")
                        .is_none_or(|tenant_id| tenant_id.trim().is_empty())
            })
        {
            return Err(HostConfigError::invalid("hostConfig.admin.policy"));
        }
        let credential_lifetime_seconds = self.credential_lifetime_seconds.unwrap_or(900);
        if !(1..=900).contains(&credential_lifetime_seconds) {
            return Err(HostConfigError::invalid(
                "hostConfig.admin.credentialLifetimeSeconds",
            ));
        }
        Ok(Some(NativeAdminConfig {
            listen: self
                .listen
                .unwrap_or_else(|| SocketAddr::from(([127, 0, 0, 1], 0))),
            credential_lifetime_seconds,
            policy,
        }))
    }
}

#[derive(Clone, Debug)]
#[non_exhaustive]
/// Listener address, credential lifetime, and policy for native admin.
#[allow(missing_docs)]
pub struct NativeAdminConfig {
    pub listen: SocketAddr,
    pub credential_lifetime_seconds: u64,
    pub policy: HostAdminPolicy,
}

impl HostAdminPolicy {
    pub fn token(&self) -> &str {
        &self.token
    }

    pub fn roles(&self) -> &BTreeMap<String, AdminRole> {
        &self.roles
    }
}

impl HostConfigEnvelope {
    /// Parses a Host configuration value and applies unmanaged Host defaults.
    pub fn parse(value: &Value) -> Result<Self, HostConfigError> {
        if !value.is_object() {
            return Err(HostConfigError::invalid("hostConfig"));
        }
        if let Some(runtime) = value.get("runtime") {
            match runtime {
                Value::Null => {}
                Value::Object(runtime) if runtime.is_empty() => {}
                Value::Object(runtime)
                    if !runtime.contains_key("profile") && !runtime.contains_key("host") =>
                {
                    return Err(HostConfigError::invalid("hostConfig.runtime"));
                }
                Value::Object(_) => {}
                _ => return Err(HostConfigError::invalid("hostConfig.runtime")),
            }
        }
        let mut envelope: Self = serde_path_to_error::deserialize(value)
            .map_err(|error| HostConfigError::from_serde(&error))?;
        if let Some(security) = envelope.security.as_ref() {
            security
                .validate()
                .map_err(|_| HostConfigError::invalid("hostConfig.security.credentials"))?;
        }
        envelope.max_timer_configured = value.pointer("/limits/maxTimerMs").is_some()
            || value.pointer("/runtime/host/limits/maxTimerMs").is_some();
        if value.get("runtime").is_none_or(|runtime| {
            runtime.is_null() || runtime.as_object().is_some_and(serde_json::Map::is_empty)
        }) {
            envelope.runtime = None;
        }
        Ok(envelope)
    }

    /// Parses options for a managed in-process Host, which receives managed Host defaults.
    pub fn parse_managed(value: &Value) -> Result<Self, HostConfigError> {
        let mut envelope = Self::parse(value)?;
        envelope.managed_options = true;
        Ok(envelope)
    }

    fn from_options(options: &HostOptions) -> Self {
        Self {
            managed_options: true,
            schema_version: Some(1),
            host_profile: None,
            durability: options.storage.durability.clone(),
            secrets: options.storage.adapter_sections.secrets.clone(),
            coordination: options.storage.adapter_sections.coordination.clone(),
            job_queue: options.storage.adapter_sections.job_queue.clone(),
            event_sources: options.storage.adapter_sections.event_sources.clone(),
            object_storage: options.storage.adapter_sections.object_storage.clone(),
            http_ingress: options.storage.adapter_sections.http_ingress.clone(),
            business_audit: options.storage.adapter_sections.business_audit.clone(),
            visibility: options.storage.adapter_sections.visibility.clone(),
            identity: options.storage.adapter_sections.identity.clone(),
            runtime: Some(options.storage.runtime.clone()),
            workflow_call_poll_interval_ms: options.limits.workflow_call_poll_interval_ms,
            worker: Some(options.storage.worker.clone()),
            executions: Some(options.storage.executions.clone()),
            queue: Some(options.storage.queue.clone()),
            caches: Some(options.cache.caches.clone()),
            cas_retry: Some(options.storage.cas_retry.clone()),
            adapters: options.plugins.adapters.clone(),
            operators: Some(options.plugins.operators.clone()),
            host_operators: None,
            connectors: Some(options.plugins.connectors.clone()),
            connector_profile: options.plugins.connector_profile.clone(),
            listeners: ListenerLimitsConfig::default(),
            workers: Some(options.plugins.workers.clone()),
            listener: options.listener.listener.clone(),
            security: Some(options.security.security.clone()),
            tenant_quotas: options.limits.tenant_quotas.clone(),
            limits: Some(options.limits.limits.clone()),
            max_timer_configured: options.limits.limits.runtime_limits.is_some(),
            retention: options.storage.retention.clone(),
            observability: Some(options.audit.observability.clone()),
            audit: Some(options.audit.audit.clone()),
            resources: Some(options.storage.resources.clone()),
            server: options.limits.server,
            sessions: options.limits.sessions,
            admin: None,
            capacity: options.limits.capacity.clone(),
        }
    }

    fn take_adapter_sections(&mut self) -> HostAdapterSections {
        HostAdapterSections {
            secrets: self.secrets.take(),
            coordination: self.coordination.take(),
            job_queue: self.job_queue.take(),
            event_sources: take(&mut self.event_sources),
            object_storage: self.object_storage.take(),
            http_ingress: self.http_ingress.take(),
            business_audit: self.business_audit.take(),
            visibility: self.visibility.take(),
            identity: self.identity.take(),
        }
    }

    fn apply_overrides(&self, runtime: &mut RuntimeConfig) -> Result<(), HostConfigError> {
        let host = &mut runtime.host;
        if let Some(workers) = self.workers.as_ref().filter(|workers| !workers.is_empty()) {
            host.workers.clone_from(workers);
        }
        if let Some(limits) = &self.limits
            && let Some(runtime_limits) = &limits.runtime_limits
        {
            host.limits = Some(runtime_limits.clone());
        }
        if let Some(retention) = &self.retention {
            let normalized = retention
                .clone()
                .normalize()
                .map_err(|_| HostConfigError::invalid("hostConfig.retention"))?;
            host.retention = Some(normalized);
        }
        if let Some(resources) = self
            .resources
            .as_ref()
            .filter(|resources| !resources.is_empty())
        {
            host.resources.clone_from(resources);
        }
        if let Some(connectors) = self
            .connectors
            .as_ref()
            .filter(|connectors| !connectors.is_empty())
        {
            for (index, connector) in connectors.iter().enumerate() {
                if connector.name.trim().is_empty() || connector.adapter.name.trim().is_empty() {
                    return Err(HostConfigError::invalid(format!(
                        "hostConfig.connectors[{index}]"
                    )));
                }
            }
            host.connector_ports.clone_from(connectors);
        }
        if let Some(operators) = self
            .operators
            .as_ref()
            .filter(|operators| !operators.is_empty())
        {
            let mut operations = Vec::with_capacity(operators.len());
            for (name, descriptor) in operators {
                operations.push(descriptor.clone().into_operation(name.clone())?);
            }
            host.operations = operations;
        }
        Ok(())
    }

    fn validate_sections(&self) -> Result<(), HostConfigError> {
        if self.schema_version.is_some_and(|version| version != 1) {
            return Err(HostConfigError::invalid("hostConfig.schemaVersion"));
        }
        if let Some(profile) = &self.connector_profile {
            profile
                .validate()
                .map_err(|_| HostConfigError::invalid("hostConfig.connectorProfile"))?;
        }
        if let Some(profile) = &self.capacity {
            profile.validate()?;
        }
        if let Some(security) = self.security.as_ref() {
            security
                .validate()
                .map_err(|_| HostConfigError::invalid("hostConfig.security.credentials"))?;
        }
        self.tenant_quotas
            .validate()
            .map_err(|_| HostConfigError::invalid("hostConfig.tenantQuotas"))?;
        if self
            .admin
            .as_ref()
            .is_some_and(|admin| admin.enabled && admin.policy.is_none())
        {
            return Err(HostConfigError::invalid("hostConfig.admin.policy"));
        }
        for (name, adapter) in &self.adapters {
            if name.trim().is_empty() {
                return Err(HostConfigError::invalid("hostConfig.adapters"));
            }
            match adapter {
                AdapterDeclaration::Remote(remote) => {
                    if remote.endpoint.trim().is_empty()
                        || remote.timeout_ms.is_some_and(|timeout| timeout == 0)
                    {
                        return Err(HostConfigError::invalid(format!(
                            "hostConfig.adapters.{name}.remote"
                        )));
                    }
                }
                AdapterDeclaration::Local => {}
            }
        }
        if let Some(operators) = &self.host_operators {
            if operators.len() > 32 {
                return Err(HostConfigError::invalid("hostConfig.hostOperators"));
            }
            let size = serde_json::to_vec(operators)
                .map_err(|_| HostConfigError::invalid("hostConfig.hostOperators"))?
                .len();
            if size > 32 * 1024 || operators.iter().any(|operator| !operator.is_object()) {
                return Err(HostConfigError::invalid("hostConfig.hostOperators"));
            }
        }
        Ok(())
    }
}

impl TryFrom<&Value> for HostConfigEnvelope {
    type Error = HostConfigError;

    fn try_from(value: &Value) -> Result<Self, Self::Error> {
        Self::parse(value)
    }
}

#[derive(Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
#[non_exhaustive]
/// External input values used by the Host configuration normalizer.
#[allow(missing_docs)]
pub struct HostConfigInputs {
    pub egress_origins: Vec<String>,
    pub allow_private_networks: bool,
    pub port_bridge_endpoint: Option<String>,
    pub port_bridge_token: Option<String>,
    pub port_bridge_protocol: Option<PortBridgeProtocol>,
    pub worker_concurrency_environment: Option<usize>,
    pub result_reservation_ms: Option<u64>,
    #[serde(skip)]
    pub managed_otlp: bool,
    #[serde(skip)]
    pub redis_tls_egress: bool,
}

impl FmtDebug for HostConfigInputs {
    fn fmt(&self, formatter: &mut FmtFormatter<'_>) -> ClippyStdFmtResult {
        formatter
            .debug_struct("HostConfigInputs")
            .field("egress_origins", &self.egress_origins)
            .field("allow_private_networks", &self.allow_private_networks)
            .field(
                "port_bridge_endpoint_configured",
                &self.port_bridge_endpoint.is_some(),
            )
            .field(
                "port_bridge_token",
                &self.port_bridge_token.as_ref().map(|_| "<redacted>"),
            )
            .field("port_bridge_protocol", &self.port_bridge_protocol)
            .field(
                "worker_concurrency_environment",
                &self.worker_concurrency_environment,
            )
            .field("result_reservation_ms", &self.result_reservation_ms)
            .field("managed_otlp", &self.managed_otlp)
            .field("redis_tls_egress", &self.redis_tls_egress)
            .finish()
    }
}

struct HostRuntimeOverlay {
    config: EngineRuntimeConfig,
    worker_concurrency_host_option: Option<usize>,
    worker_concurrency_environment: Option<usize>,
    host_options_paths: Vec<&'static str>,
    default_derived_config_paths: Vec<&'static str>,
    transport_limits: ServerTransportLimits,
    capacity_findings: Vec<CapacityFinding>,
}

impl HostRuntimeOverlay {
    fn apply(
        envelope: &HostConfigEnvelope,
        inputs: &HostConfigInputs,
        configured_limits: Option<&LimitSet>,
        durable: bool,
    ) -> Result<Self, HostConfigError> {
        let defaults = EngineRuntimeConfig::host_default();
        let mut config = defaults.clone();
        config.server = envelope.server;
        config.sessions = envelope.sessions;
        let mut host_options_paths = Vec::new();
        if let Some(value) = envelope.workflow_call_poll_interval_ms {
            config.workflow_call_poll_interval_ms = value;
            Self::record_path(&mut host_options_paths, "workflowCallPollIntervalMs");
        }
        for (limit, field, host_path) in [
            (
                envelope
                    .listeners
                    .engine
                    .as_ref()
                    .and_then(|listener| listener.max_connections),
                &mut config.server.max_engine_connections,
                "listeners.engine.maxConnections",
            ),
            (
                envelope
                    .listeners
                    .control
                    .as_ref()
                    .and_then(|listener| listener.max_connections),
                &mut config.server.max_control_connections,
                "listeners.control.maxConnections",
            ),
            (
                envelope
                    .listeners
                    .worker
                    .as_ref()
                    .and_then(|listener| listener.max_connections),
                &mut config.server.max_worker_connections,
                "listeners.worker.maxConnections",
            ),
            (
                envelope
                    .listeners
                    .admin
                    .as_ref()
                    .and_then(|listener| listener.max_connections),
                &mut config.server.max_admin_connections,
                "listeners.admin.maxConnections",
            ),
        ] {
            if let Some(value) = limit {
                *field = value;
                Self::record_path(&mut host_options_paths, host_path);
            }
        }
        config.server.max_engine_connections = config
            .server
            .max_engine_connections
            .min(config.server.max_worker_connections);
        if let Some(value) = envelope.queue.as_ref().and_then(|options| options.capacity) {
            config.queue.capacity = value;
            Self::record_path(&mut host_options_paths, "queue.capacity");
        }
        if let Some(value) = envelope
            .executions
            .as_ref()
            .and_then(|options| options.max_in_flight)
        {
            config.executions.max_in_flight = Some(value);
            Self::record_path(&mut host_options_paths, "executions.maxInFlight");
        }
        let worker = envelope.worker.as_ref();
        let worker_concurrency_host_option = worker.and_then(|options| options.concurrency);
        let worker_concurrency_environment = match inputs.worker_concurrency_environment {
            Some(value) if worker_concurrency_host_option.is_none() => Some(value),
            Some(_) => None,
            None => None,
        };
        if let Some(worker) = worker {
            if let Some(value) = worker.concurrency {
                config.worker.concurrency = value;
                Self::record_path(&mut host_options_paths, "worker.concurrency");
            } else if let Some(value) = worker_concurrency_environment {
                config.worker.concurrency = value;
            }
            if let Some(value) = worker.max_in_flight_activations {
                config.worker.max_in_flight_activations = Some(value);
                Self::record_path(&mut host_options_paths, "worker.maxInFlightActivations");
            }
            if let Some(value) = worker.claim_lease_ms {
                config.worker.claim_lease_ms = value;
                Self::record_path(&mut host_options_paths, "worker.claimLeaseMs");
            }
            if let Some(value) = worker.delivery_retry_delay_ms {
                config.worker.delivery_retry_delay_ms = value;
                Self::record_path(&mut host_options_paths, "worker.deliveryRetryDelayMs");
            }
            if let Some(value) = worker.shutdown_grace_ms {
                config.worker.shutdown_grace_ms = value;
                Self::record_path(&mut host_options_paths, "worker.shutdownGraceMs");
            }
            if let Some(value) = worker.idle_receive_wait_ms {
                config.worker.idle_receive_wait_ms = value;
                Self::record_path(&mut host_options_paths, "worker.idleReceiveWaitMs");
            }
            if let Some(value) = worker.receive_batch_size {
                config.worker.receive_batch_size = value;
                Self::record_path(&mut host_options_paths, "worker.receiveBatchSize");
            }
            if let Some(value) = worker.max_job_wait_ms {
                config.worker.max_job_wait_ms = value;
                Self::record_path(&mut host_options_paths, "worker.maxJobWaitMs");
            }
            if let Some(value) = worker.event_dispatch_limit {
                config.worker.event_dispatch_limit = value;
                Self::record_path(&mut host_options_paths, "worker.eventDispatchLimit");
            }
            if let Some(value) = worker.outbox_sweep_interval_ms {
                config.worker.outbox_sweep_interval_ms = value;
                Self::record_path(&mut host_options_paths, "worker.outboxSweepIntervalMs");
            }
        } else if let Some(value) = worker_concurrency_environment {
            config.worker.concurrency = value;
        }
        if let Some(caches) = &envelope.caches {
            if let Some(value) = caches.workflow_compiler_capacity {
                config.workflow_compiler_capacity = value;
                Self::record_path(&mut host_options_paths, "caches.workflowCompilerCapacity");
            }
            if let Some(value) = caches.validated_document_capacity {
                config.validated_document_capacity = value;
                Self::record_path(&mut host_options_paths, "caches.validatedDocumentCapacity");
            }
            if let Some(value) = caches.redaction_plan_capacity {
                config.redaction_plan_capacity = value;
                Self::record_path(&mut host_options_paths, "caches.redactionPlanCapacity");
            }
        }
        if let Some(retry) = &envelope.cas_retry {
            if let Some(value) = retry.max_attempts {
                config.cas_retry_policy.max_attempts = value;
                Self::record_path(&mut host_options_paths, "casRetry.maxAttempts");
            }
            if let Some(value) = retry.base_delay_ms {
                config.cas_retry_policy.base_delay_ms = value;
                Self::record_path(&mut host_options_paths, "casRetry.baseDelayMs");
            }
            if let Some(value) = retry.max_delay_ms {
                config.cas_retry_policy.max_delay_ms = value;
                Self::record_path(&mut host_options_paths, "casRetry.maxDelayMs");
            }
        }
        if let Some(spans) = envelope
            .observability
            .as_ref()
            .and_then(|observability| observability.spans.as_ref())
        {
            if let Some(value) = spans.enabled {
                config.telemetry.spans.enabled = value;
                Self::record_path(&mut host_options_paths, "observability.spans.enabled");
            }
            if let Some(value) = spans.sample_rate_basis_points {
                config.telemetry.spans.sample_rate_basis_points = value;
                Self::record_path(
                    &mut host_options_paths,
                    "observability.spans.sampleRateBasisPoints",
                );
            }
        }
        if let Some(metrics) = envelope
            .observability
            .as_ref()
            .and_then(|value| value.metrics.as_ref())
        {
            config.observability.metrics = metrics.clone();
            Self::record_path(&mut host_options_paths, "observability.metrics");
        }
        if let Some(audit) = &envelope.audit {
            if let Some(value) = audit.timeout_ms {
                config.audit.timeout_ms = value;
                Self::record_path(&mut host_options_paths, "audit.timeoutMs");
            }
            if let Some(value) = audit.max_attempts {
                config.audit.max_attempts = value;
                Self::record_path(&mut host_options_paths, "audit.maxAttempts");
            }
            if let Some(value) = audit.max_in_flight {
                config.audit.max_in_flight = value;
                Self::record_path(&mut host_options_paths, "audit.maxInFlight");
            }
            if let Some(value) = audit.begin {
                config.audit.begin = value;
                Self::record_path(&mut host_options_paths, "audit.begin");
            }
        }
        if envelope.server != defaults.server {
            for key in RuntimeConfigRegistry::keys().iter().filter(|key| {
                key.path.starts_with("server.")
                    && key.host_options_path.unwrap_or(key.path) == key.path
            }) {
                if config.integer_at(key.path) != defaults.integer_at(key.path) {
                    Self::record_path(&mut host_options_paths, key.path);
                }
            }
        }
        if let Some(limits) = configured_limits {
            config.limits = limits.clone();
            if config.limits.retained_payload_bytes.is_some() {
                Self::record_path(&mut host_options_paths, "limits.retainedPayloadBytes");
            }
        }
        if durable && !envelope.max_timer_configured {
            config.limits.max_timer_ms = MAX_TIMER_MS;
        }
        let mut default_derived_config_paths = Vec::new();
        if envelope.managed_options && config.limits.retained_payload_bytes.is_none() {
            config.limits.retained_payload_bytes = Some(managed_retained_payload_default(
                effective_host_memory_limit_bytes(),
            ));
            default_derived_config_paths.push("limits.retainedPayloadBytes");
        }
        let host_timer_ceiling = if durable {
            MAX_TIMER_MS
        } else {
            DEFAULT_MAX_TIMER_MS
        };
        if config.limits.max_timer_ms > host_timer_ceiling {
            return Err(HostConfigError::invalid("hostConfig.limits.maxTimerMs"));
        }
        config.promises.max_ttl_ms = config.limits.max_timer_ms;
        config.validate().map_err(|error| {
            let path = error.field().unwrap_or("runtime");
            let host_path = RuntimeConfigRegistry::get(path)
                .map(|key| key.host_options_path.unwrap_or(key.path))
                .unwrap_or(path);
            HostConfigError::invalid(format!("hostConfig.{host_path}"))
        })?;
        let result_reservation_ms =
            ResultReservationWindow::from_optional_millis(inputs.result_reservation_ms)
                .map_err(|_| HostConfigError::invalid("hostConfig.resultReservationMs"))?
                .as_millis();
        let capacity_findings = CapacityInvariantChecker::check(
            &config,
            envelope.capacity.as_ref(),
            CapacityCheckOptions {
                result_reservation_ms,
            },
        );
        let enforcement = envelope
            .capacity
            .as_ref()
            .map_or(CapacityEnforcement::Warn, CapacityProfile::enforcement);
        if let Some(finding) = capacity_findings
            .iter()
            .find(|finding| finding.blocks_startup(enforcement))
        {
            return Err(HostConfigError::invalid(format!(
                "hostConfig.capacity.{} ({})",
                finding.rule,
                finding.keys.join(", ")
            )));
        }
        for finding in &capacity_findings {
            if finding.severity == CapacityFindingSeverity::Warning {
                tracing::warn!(
                    capacity_rule = %finding.rule,
                    capacity_keys = ?finding.keys,
                    "declared capacity profile does not fit effective host configuration"
                );
            }
        }
        let transport_limits = Self::transport_limits(config.server)?;
        Ok(Self {
            config,
            worker_concurrency_host_option,
            worker_concurrency_environment,
            host_options_paths,
            default_derived_config_paths,
            transport_limits,
            capacity_findings,
        })
    }

    fn record_path(paths: &mut Vec<&'static str>, host_path: &'static str) {
        let path =
            RuntimeConfigRegistry::get_host_options(host_path).map_or(host_path, |key| key.path);
        if !paths.contains(&path) {
            paths.push(path);
        }
    }

    fn transport_limits(
        server: ServerLimitsConfig,
    ) -> Result<ServerTransportLimits, HostConfigError> {
        let defaults = ServerTransportLimits::default();
        let limits = ServerTransportLimits {
            max_engine_connections: usize::try_from(server.max_engine_connections)
                .unwrap_or(usize::MAX),
            max_control_connections: usize::try_from(server.max_control_connections)
                .unwrap_or(usize::MAX),
            max_admin_connections: usize::try_from(server.max_admin_connections)
                .unwrap_or(usize::MAX),
            concurrency_per_connection: usize::try_from(server.concurrency_per_connection)
                .unwrap_or(usize::MAX),
            http2_max_concurrent_streams: u32::try_from(server.http2_max_concurrent_streams)
                .unwrap_or(u32::MAX),
            max_stream_chunk_bytes: usize::try_from(server.max_stream_chunk_bytes)
                .unwrap_or(usize::MAX),
            http2_keepalive_interval: Duration::from_secs(server.http2_keepalive_s),
            http2_keepalive_timeout: Duration::from_secs(server.http2_keepalive_timeout_s),
            tcp_keepalive: Duration::from_secs(server.tcp_keepalive_s),
            header_read_timeout: Duration::from_millis(server.header_read_timeout_ms),
            body_read_timeout: Duration::from_millis(server.body_read_timeout_ms),
            ..defaults
        };
        limits
            .normalize(&LimitSet::default())
            .map_err(|_| HostConfigError::invalid("hostConfig.server"))
    }
}

#[derive(Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct PortBridgeEndpoint {
    pub endpoint: String,
    pub token: Option<String>,
    pub protocol: PortBridgeProtocol,
}

impl FmtDebug for PortBridgeEndpoint {
    fn fmt(&self, formatter: &mut FmtFormatter<'_>) -> ClippyStdFmtResult {
        formatter
            .debug_struct("PortBridgeEndpoint")
            .field("endpoint_configured", &!self.endpoint.is_empty())
            .field("token", &self.token.as_ref().map(|_| "<redacted>"))
            .field("protocol", &self.protocol)
            .finish()
    }
}

#[derive(Clone)]
#[non_exhaustive]
/// Validated runtime and transport configuration ready for Host composition.
#[allow(missing_docs)]
pub struct NormalizedHostConfig {
    pub host_profile: Option<HostProfileSelection>,
    pub durability: HostDurabilityOptions,
    pub sections: HostAdapterSections,
    pub runtime: RuntimeConfig,
    pub engine_runtime: EngineRuntimeConfig,
    pub workflow_registry_limits: WorkflowRegistryLimits,
    pub worker_concurrency_host_option: Option<usize>,
    pub worker_concurrency_environment: Option<usize>,
    pub host_options_paths: Vec<&'static str>,
    pub default_derived_config_paths: Vec<&'static str>,
    pub transport_limits: ServerTransportLimits,
    pub listener: HostServerOptions,
    pub security: SecurityOptions,
    pub tenant_quota_defaults: TenantQuotaLimits,
    pub port_bridge: Option<PortBridgeEndpoint>,
    pub host_operators: Option<Vec<Value>>,
    pub egress: EgressPolicy,
    pub connector_profile: Option<ConnectorProfile>,
    pub otlp: Option<HostOtlpOptions>,
    pub engine_membership_adapter_configured: bool,
    pub server: ServerLimitsConfig,
    pub sessions: SessionLimitsConfig,
    pub admin: Option<NativeAdminConfig>,
    pub capacity_findings: Vec<CapacityFinding>,
}

impl FmtDebug for NormalizedHostConfig {
    fn fmt(&self, formatter: &mut FmtFormatter<'_>) -> ClippyStdFmtResult {
        formatter
            .debug_struct("NormalizedHostConfig")
            .field("listener", &self.listener)
            .field("port_bridge", &self.port_bridge)
            .field(
                "host_operator_count",
                &self.host_operators.as_ref().map(Vec::len),
            )
            .field("host_option_path_count", &self.host_options_paths.len())
            .finish_non_exhaustive()
    }
}

#[non_exhaustive]
/// Converts public Host options into validated engine and transport configuration.
pub struct HostConfigNormalizer;

impl HostConfigNormalizer {
    /// An identity section needs callers, and no subject can have grants in two places.
    fn validate_identity(
        identity: &HostIdentityOptions,
        security: &SecurityOptions,
    ) -> Result<(), HostConfigError> {
        let invalid = || HostConfigError::invalid("hostConfig.identity");
        identity.validate().map_err(|_| invalid())?;
        let mut mapped = security
            .credentials
            .iter()
            .filter_map(|credential| credential.identity.as_ref())
            .peekable();
        if identity.callers.is_empty() && mapped.peek().is_none() {
            return Err(invalid());
        }
        if mapped.any(|credential| {
            credential.issuer == identity.issuer
                && identity
                    .callers
                    .iter()
                    .any(|caller| caller.subject == credential.subject)
        }) {
            return Err(invalid());
        }
        Ok(())
    }

    /// Normalizes Host settings while preserving package-scoped connector provider settings.
    pub fn normalize(
        mut envelope: HostConfigEnvelope,
        inputs: HostConfigInputs,
    ) -> Result<NormalizedHostConfig, HostConfigError> {
        envelope.validate_sections()?;
        let workflow_registry_limits = envelope
            .limits
            .as_ref()
            .and_then(|limits| limits.workflow_registry_limits)
            .unwrap_or_default()
            .validate()
            .map_err(|_| HostConfigError::invalid("hostConfig.limits"))?;
        if let Some(otlp) = envelope
            .observability
            .as_ref()
            .and_then(|value| value.otlp.as_ref())
        {
            otlp.validate(inputs.managed_otlp)?;
        }
        if let Some(metrics) = envelope
            .observability
            .as_ref()
            .and_then(|value| value.metrics.as_ref())
        {
            metrics
                .validate()
                .map_err(|_| HostConfigError::invalid("hostConfig.observability.metrics"))?;
        }
        envelope.durability.validate()?;
        let durable_production = envelope
            .host_profile
            .is_some_and(|selection| selection.id == HostProfile::DurableProduction);
        let sections = envelope.take_adapter_sections();
        if let Some(secrets) = &sections.secrets {
            secrets.validate()?;
        }
        if let Some(coordination) = &sections.coordination {
            coordination.validate(durable_production)?;
        }
        if let Some(job_queue) = &sections.job_queue {
            job_queue.validate(durable_production)?;
        }
        if let Some(business_audit) = &sections.business_audit {
            business_audit.validate()?;
            if !envelope.durability.selects_audit() {
                return Err(HostConfigError::invalid("hostConfig.businessAudit"));
            }
        }
        if let Some(object_storage) = &sections.object_storage {
            object_storage.validate()?;
            if object_storage.uses(HostObjectStorageComponent::Artifacts)
                && !envelope.durability.selects_artifacts()
            {
                return Err(HostConfigError::invalid("hostConfig.objectStorage"));
            }
        }
        if let Some(http_ingress) = &sections.http_ingress {
            http_ingress.validate()?;
        }
        let mut event_source_names = BTreeSet::new();
        let mut event_source_bindings = BTreeSet::new();
        for (index, source) in sections.event_sources.iter().enumerate() {
            source.validate(durable_production)?;
            if !event_source_names.insert(source.name()) {
                return Err(HostConfigError::invalid(format!(
                    "hostConfig.eventSources[{index}].name"
                )));
            }
            if !event_source_bindings.insert(source.binding_key()) {
                return Err(HostConfigError::invalid(format!(
                    "hostConfig.eventSources[{index}].bindingId"
                )));
            }
            if sections
                .job_queue
                .as_ref()
                .is_some_and(|job_queue| source.topic() == job_queue.topic())
            {
                return Err(HostConfigError::invalid(format!(
                    "hostConfig.eventSources[{index}].topic"
                )));
            }
        }
        if !sections.event_sources.is_empty() && !envelope.durability.selects_quarantine() {
            return Err(HostConfigError::invalid("hostConfig.eventSources"));
        }
        if envelope.durability.is_stateless()
            && let Some(section) = sections.first_section_that_needs_storage()
        {
            return Err(HostConfigError::invalid(format!("hostConfig.{section}")));
        }
        if let Some(visibility) = &sections.visibility {
            visibility.validate()?;
            if !envelope.durability.selects_visibility() {
                return Err(HostConfigError::invalid("hostConfig.visibility"));
            }
        }
        if envelope.listener.probe_endpoints == Some(true)
            && !envelope.listener.http_bind.ip().is_loopback()
            && !envelope.listener.allow_non_loopback
        {
            return Err(HostConfigError::invalid(
                "hostConfig.listener.probeEndpoints",
            ));
        }
        if envelope.listener.probe_endpoints.is_none() {
            envelope.listener.probe_endpoints =
                Some(envelope.listener.http_bind.ip().is_loopback());
        }
        let mut runtime = envelope
            .runtime
            .take()
            .unwrap_or_else(RuntimeConfig::development);
        envelope.apply_overrides(&mut runtime)?;
        let configured_limits = runtime.host.limits.as_ref();
        let host_runtime = HostRuntimeOverlay::apply(
            &envelope,
            &inputs,
            configured_limits,
            !envelope.durability.is_stateless(),
        )?;
        runtime.host.limits = Some(host_runtime.config.limits.clone());
        let egress = Self::egress_policy(&envelope, &inputs)?;
        let port_bridge = Self::port_bridge(&envelope, inputs)?;
        let host_operators = envelope.host_operators.take();
        if !envelope.durability.is_stateless()
            && port_bridge.is_some()
            && !Self::keeps_host_durability(&envelope, host_operators.as_deref())
        {
            return Err(HostConfigError::policy_rejected("hostConfig.durability"));
        }
        if host_operators
            .as_ref()
            .is_some_and(|operators| !operators.is_empty())
            && port_bridge.is_none()
        {
            return Err(HostConfigError::invalid("hostConfig.hostOperators"));
        }
        let admin = envelope
            .admin
            .take()
            .map(HostAdminOptions::normalize)
            .transpose()?
            .flatten();
        let host_profile = envelope.host_profile;
        let security = envelope.security.unwrap_or_default();
        if let Some(identity) = &sections.identity {
            Self::validate_identity(identity, &security)?;
        }
        let tenant_quota_defaults = envelope.tenant_quotas.clone();
        let engine_membership_adapter_configured =
            envelope.adapters.contains_key("engineMembership");
        let mut engine_runtime = host_runtime.config;
        if sections.visibility.is_some() {
            engine_runtime.visibility.enabled = true;
        }
        Ok(NormalizedHostConfig {
            host_profile,
            durability: envelope.durability,
            sections,
            runtime,
            engine_runtime,
            workflow_registry_limits,
            worker_concurrency_host_option: host_runtime.worker_concurrency_host_option,
            worker_concurrency_environment: host_runtime.worker_concurrency_environment,
            host_options_paths: host_runtime.host_options_paths,
            default_derived_config_paths: host_runtime.default_derived_config_paths,
            transport_limits: host_runtime.transport_limits,
            listener: envelope.listener,
            security,
            tenant_quota_defaults,
            port_bridge,
            host_operators,
            egress,
            connector_profile: envelope.connector_profile,
            otlp: envelope.observability.and_then(|value| value.otlp),
            engine_membership_adapter_configured,
            capacity_findings: host_runtime.capacity_findings,
            server: envelope.server,
            sessions: envelope.sessions,
            admin,
        })
    }

    /// Normalizes SDK options and reports invalid or conflicting settings.
    pub fn normalize_options(
        options: &HostOptions,
    ) -> Result<NormalizedHostConfig, HostConfigError> {
        Self::normalize_options_with_environment(options, None)
    }

    pub(crate) fn normalize_options_with_environment(
        options: &HostOptions,
        worker_concurrency_environment: Option<usize>,
    ) -> Result<NormalizedHostConfig, HostConfigError> {
        let envelope = HostConfigEnvelope::from_options(options);
        let inputs = HostConfigInputs {
            egress_origins: options.security.egress_origins.clone(),
            allow_private_networks: options.security.allow_private_networks,
            port_bridge_endpoint: options.listener.port_bridge_endpoint.clone(),
            port_bridge_token: options.listener.port_bridge_token.clone(),
            port_bridge_protocol: options.listener.port_bridge_protocol,
            worker_concurrency_environment,
            result_reservation_ms: options.limits.result_reservation_ms,
            ..HostConfigInputs::default()
        };
        Self::normalize(envelope, inputs)
    }

    fn egress_policy(
        envelope: &HostConfigEnvelope,
        inputs: &HostConfigInputs,
    ) -> Result<EgressPolicy, HostConfigError> {
        let mut policy = EgressPolicy {
            allow_private_networks: inputs.allow_private_networks,
            ..EgressPolicy::default()
        };
        if policy.allow_private_networks && inputs.egress_origins.is_empty() {
            return Err(HostConfigError::invalid("allowPrivateNetworks"));
        }
        if envelope
            .connector_profile
            .as_ref()
            .is_some_and(|profile| profile.allow_egress)
            && inputs.egress_origins.is_empty()
        {
            return Err(HostConfigError::policy_rejected("egressOrigins"));
        }
        for (index, origin) in inputs.egress_origins.iter().enumerate() {
            let parsed = Url::parse(origin)
                .map_err(|_| HostConfigError::invalid(format!("egressOrigins[{index}]")))?;
            let allowed_scheme = matches!(parsed.scheme(), "http" | "https")
                || (inputs.redis_tls_egress && parsed.scheme() == "rediss");
            if !allowed_scheme
                || parsed.host_str().is_none_or(str::is_empty)
                || parsed.username() != ""
                || parsed.password().is_some()
                || !matches!(parsed.path(), "" | "/")
                || origin.ends_with('/')
                || parsed.query().is_some()
                || parsed.fragment().is_some()
            {
                return Err(HostConfigError::invalid(format!("egressOrigins[{index}]")));
            }
            let host = parsed
                .host_str()
                .ok_or_else(|| HostConfigError::invalid(format!("egressOrigins[{index}]")))?;
            policy
                .allowed_origins
                .insert(OriginRule::new(parsed.scheme(), host, parsed.port()));
        }
        Ok(policy)
    }

    /// Whether the bridge only adds operators or auxiliary ports to the persistence of the Host.
    fn keeps_host_durability(
        envelope: &HostConfigEnvelope,
        host_operators: Option<&[Value]>,
    ) -> bool {
        if envelope.adapters.is_empty() {
            return host_operators.is_some_and(|operators| !operators.is_empty());
        }
        RemoteAuxiliaryPort::from_wire_names(envelope.adapters.keys().map(String::as_str)).is_some()
    }

    fn port_bridge(
        envelope: &HostConfigEnvelope,
        inputs: HostConfigInputs,
    ) -> Result<Option<PortBridgeEndpoint>, HostConfigError> {
        if inputs
            .port_bridge_token
            .as_deref()
            .is_some_and(|token| !token.is_empty() && token.len() < 64)
        {
            return Err(HostConfigError::invalid("portBridgeToken"));
        }
        let explicit_endpoint = inputs
            .port_bridge_endpoint
            .as_deref()
            .filter(|endpoint| !endpoint.trim().is_empty());
        let protocol = inputs
            .port_bridge_protocol
            .unwrap_or(PortBridgeProtocol::Connect);
        let mut remote_bridge: Option<(&str, Option<&str>)> = None;
        let mut contains_local = false;
        for (name, adapter) in &envelope.adapters {
            match adapter {
                AdapterDeclaration::Local => contains_local = true,
                AdapterDeclaration::Remote(remote) => {
                    if remote_bridge.is_none() {
                        remote_bridge = Some((&remote.endpoint, remote.token.as_deref()));
                    } else if explicit_endpoint.is_none()
                        && remote_bridge.is_some_and(|(endpoint, token)| {
                            endpoint != remote.endpoint || token != remote.token.as_deref()
                        })
                    {
                        return Err(HostConfigError::invalid(format!(
                            "hostConfig.adapters.{name}.remote"
                        )));
                    }
                }
            }
        }
        if contains_local && explicit_endpoint.is_none() {
            return Err(HostConfigError::invalid("portBridgeEndpoint"));
        }
        if contains_local
            && inputs
                .port_bridge_token
                .as_deref()
                .is_none_or(|token| token.trim().is_empty())
        {
            return Err(HostConfigError::invalid("portBridgeToken"));
        }
        let endpoint = explicit_endpoint.or_else(|| remote_bridge.map(|(endpoint, _)| endpoint));
        let Some(endpoint) = endpoint else {
            if inputs
                .port_bridge_token
                .as_deref()
                .is_some_and(|token| !token.trim().is_empty())
            {
                return Err(HostConfigError::invalid("portBridgeToken"));
            }
            return Ok(None);
        };
        let token = if explicit_endpoint.is_some() {
            inputs.port_bridge_token
        } else {
            remote_bridge.and_then(|(_, token)| token.map(str::to_owned))
        };
        Ok(Some(PortBridgeEndpoint {
            endpoint: endpoint.to_owned(),
            token,
            protocol,
        }))
    }
}

impl From<&HostOptions> for HostConfigEnvelope {
    fn from(options: &HostOptions) -> Self {
        Self::from_options(options)
    }
}

impl HostOptions {
    pub(crate) fn normalized(&self) -> Result<NormalizedHostConfig, HostConfigError> {
        HostConfigNormalizer::normalize_options(self)
    }

    #[cfg(feature = "runtime")]
    pub(crate) fn normalized_with_environment(
        &self,
        worker_concurrency_environment: Option<usize>,
    ) -> Result<NormalizedHostConfig, HostConfigError> {
        HostConfigNormalizer::normalize_options_with_environment(
            self,
            worker_concurrency_environment,
        )
    }
}

#[cfg(test)]
#[path = "config_tests.rs"]
mod tests;
